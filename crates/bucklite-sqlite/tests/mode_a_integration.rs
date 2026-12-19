use bucklite_core::{BucketFormat, ErrorCode, HydrationMode};
use bucklite_sqlite::{CompactOptions, SqlValue, SqliteDb, SqliteDbConfig};
use bucklite_storage::{DiskCacheStore, MemoryStore, MetricsStore, ObjectStore};
use std::sync::Arc;

fn pseudo_random_bytes(seed: u64, len_bytes: usize) -> Vec<u8> {
    let mut state = seed;
    let mut out = Vec::with_capacity(len_bytes);
    for _ in 0..len_bytes {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.push((z ^ (z >> 31)) as u8);
    }
    out
}

fn db_config(hydration: HydrationMode, writer_id: &str, read_only: bool) -> SqliteDbConfig {
    SqliteDbConfig {
        format: BucketFormat::default(),
        hydration,
        durability: Default::default(),
        max_cache_bytes: 64 * 1024 * 1024,
        read_only,
        writer_id: writer_id.to_string(),
        disk_cache: None,
        vfs_conflict_policy: Default::default(),
    }
}

/// M1 Acceptance Criterion:
/// Node A inserts 50,000 rows (with incompressible payloads) and syncs.
/// Node B opens in `on_demand` mode and runs an indexed SELECT downloading < 2% of total DB bytes.
/// Node C opens in `background` mode, hydrates to 100%, and runs a full scan with 0 remote bytes.
#[tokio::test]
async fn m1_50k_rows_on_demand_under_2_percent_and_background_hydration() {
    let raw_store = Arc::new(MemoryStore::new());

    // Node A populates 50,000 rows with incompressible payloads and syncs.
    let node_a = SqliteDb::open(
        raw_store.clone(),
        db_config(HydrationMode::OnDemand, "node-a", false),
    )
    .await
    .unwrap();

    node_a
        .with_transaction(|tx| {
            tx.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, payload BLOB NOT NULL);")
                .map_err(|e| bucklite_core::BuckliteError::sqlite(e.to_string()))?;
            let mut stmt = tx
                .prepare("INSERT INTO items (id, payload) VALUES (?1, ?2)")
                .map_err(|e| bucklite_core::BuckliteError::sqlite(e.to_string()))?;
            for i in 1..=50_000i64 {
                // 256 incompressible random bytes per row -> ~13+ MiB SQLite DB.
                let payload = pseudo_random_bytes(i as u64 * 0x9e37_79b9, 256);
                stmt.execute(rusqlite::params![i, payload])
                    .map_err(|e| bucklite_core::BuckliteError::sqlite(e.to_string()))?;
            }
            Ok(())
        })
        .await
        .unwrap();

    let sync_res = node_a.sync().await.unwrap();
    assert_eq!(sync_res.pushed_tx_count, 1);
    assert_eq!(sync_res.current_txid, 1);

    let ltx_objects = raw_store.list("db/ltx/").await.unwrap();
    assert_eq!(ltx_objects.len(), 1);
    let total_ltx_bytes = ltx_objects[0].size;
    assert!(
        total_ltx_bytes > 5 * 1024 * 1024,
        "expected >5 MiB incompressible DB, got {total_ltx_bytes}"
    );

    // Node B opens in OnDemand mode wrapped in MetricsStore.
    let metrics_b = Arc::new(MetricsStore::new(raw_store.clone()));
    let node_b = SqliteDb::open(
        metrics_b.clone(),
        db_config(HydrationMode::OnDemand, "node-b", true),
    )
    .await
    .unwrap();

    let expected_payload = pseudo_random_bytes(25_000u64 * 0x9e37_79b9, 256);
    let row = node_b
        .query_one(
            "SELECT payload FROM items WHERE id = ?1",
            vec![SqlValue::Integer(25_000)],
        )
        .await
        .unwrap()
        .expect("row 25000 must exist");
    assert_eq!(row.values[0].as_bytes(), Some(expected_payload.as_slice()));

    let snap_b = metrics_b.snapshot();
    let ratio = snap_b.bytes_downloaded as f64 / total_ltx_bytes as f64;
    assert!(
        ratio < 0.02,
        "on-demand indexed SELECT downloaded {} / {} bytes ({:.2}% >= 2.0%)",
        snap_b.bytes_downloaded,
        total_ltx_bytes,
        ratio * 100.0
    );
    node_b.close();

    // Node C opens in Background mode, waits for hydration, then full-scans with 0 bytes downloaded.
    let metrics_c = Arc::new(MetricsStore::new(raw_store.clone()));
    let node_c = SqliteDb::open(
        metrics_c.clone(),
        db_config(HydrationMode::Background, "node-c", true),
    )
    .await
    .unwrap();

    node_c.wait_for_hydration().await;
    assert!(node_c.hydration_status().is_complete);
    metrics_c.reset();

    let count_row = node_c
        .query_one("SELECT COUNT(*) FROM items", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count_row.values[0].as_i64(), Some(50_000));
    assert_eq!(
        metrics_c.snapshot().bytes_downloaded,
        0,
        "hydrated DB full scan must not hit remote object store"
    );

    node_c.close();
    node_a.close();
}

#[tokio::test]
async fn m1_fencing_compaction_and_incremental_pull() {
    let raw_store = Arc::new(MemoryStore::new());

    // Writer A creates initial DB and syncs txid 1.
    let writer_a = SqliteDb::open(
        raw_store.clone(),
        db_config(HydrationMode::OnDemand, "writer-a", false),
    )
    .await
    .unwrap();
    writer_a
        .execute_batch("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);")
        .await
        .unwrap();
    writer_a
        .execute(
            "INSERT INTO kv (k, v) VALUES (?1, ?2)",
            vec![SqlValue::from("k1"), SqlValue::from("v1")],
        )
        .await
        .unwrap();
    assert_eq!(writer_a.sync().await.unwrap().current_txid, 1);

    // Writer B opens at txid 1 and Reader opens at txid 1.
    let writer_b = SqliteDb::open(
        raw_store.clone(),
        db_config(HydrationMode::OnDemand, "writer-b", false),
    )
    .await
    .unwrap();
    let reader = SqliteDb::open(
        raw_store.clone(),
        db_config(HydrationMode::OnDemand, "reader", true),
    )
    .await
    .unwrap();

    // Writer A commits txid 2 and txid 3.
    writer_a
        .execute(
            "INSERT INTO kv (k, v) VALUES (?1, ?2)",
            vec![SqlValue::from("k2"), SqlValue::from("v2")],
        )
        .await
        .unwrap();
    assert_eq!(writer_a.sync().await.unwrap().current_txid, 2);

    writer_a
        .execute(
            "INSERT INTO kv (k, v) VALUES (?1, ?2)",
            vec![SqlValue::from("k3"), SqlValue::from("v3")],
        )
        .await
        .unwrap();
    assert_eq!(writer_a.sync().await.unwrap().current_txid, 3);

    // Writer B tries to push stale txid 2 -> MUST be fenced!
    writer_b
        .execute(
            "INSERT INTO kv (k, v) VALUES (?1, ?2)",
            vec![SqlValue::from("conflict"), SqlValue::from("nope")],
        )
        .await
        .unwrap();
    let err = writer_b.sync().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Fenced);

    // Reader pulls incrementally and sees all 3 rows.
    let pull_res = reader.sync().await.unwrap();
    assert_eq!(pull_res.pulled_tx_count, 2);
    assert_eq!(pull_res.current_txid, 3);
    let rows = reader
        .query("SELECT k, v FROM kv ORDER BY k ASC", vec![])
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].values[0].as_str(), Some("k3"));

    // Backdate existing LTX segments so compaction sweeps them immediately when retention_window_ms = 0.
    for obj in raw_store.list("db/ltx/").await.unwrap() {
        raw_store.set_last_modified_ms(&obj.key, 1);
    }

    let compact_res = writer_a
        .compact(CompactOptions {
            threshold: 3,
            force: false,
            retention_window_ms: 0,
        })
        .await
        .unwrap();
    assert!(compact_res.compacted);
    assert_eq!(compact_res.snapshot_txid, Some(3));
    assert_eq!(compact_res.deleted_segments, 3);
    assert!(raw_store.list("db/ltx/").await.unwrap().is_empty());
    assert_eq!(raw_store.list("db/snapshots/").await.unwrap().len(), 1);

    // Fresh reader opens from compacted snapshot and verifies all rows.
    let fresh = SqliteDb::open(
        raw_store.clone(),
        db_config(HydrationMode::Eager, "fresh", true),
    )
    .await
    .unwrap();
    let fresh_rows = fresh
        .query("SELECT k, v FROM kv ORDER BY k ASC", vec![])
        .await
        .unwrap();
    assert_eq!(fresh_rows.len(), 3);
    assert_eq!(fresh_rows[0].values[1].as_str(), Some("v1"));
    assert_eq!(fresh_rows[1].values[1].as_str(), Some("v2"));
    assert_eq!(fresh_rows[2].values[1].as_str(), Some("v3"));

    fresh.close();
    reader.close();
    writer_b.close();
    writer_a.close();
}

#[tokio::test]
async fn m1_disk_cache_persists_pages_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let raw_store = Arc::new(MemoryStore::new());
    let writer = SqliteDb::open(
        raw_store.clone(),
        db_config(HydrationMode::OnDemand, "w", false),
    )
    .await
    .unwrap();
    writer
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT);")
        .await
        .unwrap();
    writer
        .execute("INSERT INTO t (id, val) VALUES (1, 'cached')", vec![])
        .await
        .unwrap();
    writer.sync().await.unwrap();

    // First reader populates disk cache.
    {
        let disk = Arc::new(DiskCacheStore::open(dir.path(), 16 * 1024 * 1024).unwrap());
        let r1 = SqliteDb::open(
            raw_store.clone(),
            SqliteDbConfig {
                disk_cache: Some(disk),
                ..db_config(HydrationMode::Eager, "r1", true)
            },
        )
        .await
        .unwrap();
        let row = r1
            .query_one("SELECT val FROM t WHERE id = 1", vec![])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.values[0].as_str(), Some("cached"));
        r1.close();
    }

    // Second reader reuses disk cache and downloads 0 block range bytes after directory bootstrap.
    let metrics = Arc::new(MetricsStore::new(raw_store.clone()));
    let disk = Arc::new(DiskCacheStore::open(dir.path(), 16 * 1024 * 1024).unwrap());
    let r2 = SqliteDb::open(
        metrics.clone(),
        SqliteDbConfig {
            disk_cache: Some(disk),
            ..db_config(HydrationMode::OnDemand, "r2", true)
        },
    )
    .await
    .unwrap();
    metrics.reset();

    let row = r2
        .query_one("SELECT val FROM t WHERE id = 1", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.values[0].as_str(), Some("cached"));
    assert_eq!(metrics.snapshot().bytes_downloaded, 0);
    r2.close();
    writer.close();
}
