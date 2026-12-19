use bucklite::{
    DurabilityMode, EncryptionAlgorithm, EncryptionKey, HydrationMode, LocalDirStore, MemoryStore,
    MetricsStore, ObjectStore, RestoreTarget, SqlValue, SyncMode, VaultConfig, WriteOptions,
    open_vault,
};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[tokio::test]
async fn local_dir_store_end_to_end_and_file_uri() {
    let dir = tempfile::tempdir().unwrap();
    let v1 = open_vault(
        VaultConfig::local_dir(dir.path())
            .node_id("local-w1")
            .hydration(HydrationMode::OnDemand),
    )
    .await
    .unwrap();

    v1.db()
        .execute_batch("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
        .await
        .unwrap();
    v1.db()
        .execute(
            "INSERT INTO notes (id, body) VALUES (1, 'hello local dir')",
            vec![],
        )
        .await
        .unwrap();
    v1.fs()
        .write_file(
            "/docs/readme.txt",
            b"self-hosted vault",
            WriteOptions::default(),
        )
        .await
        .unwrap();
    v1.sync().await.unwrap();

    let uri = format!("file://{}", dir.path().display());
    let v2 = open_vault(
        VaultConfig::from_uri(&uri)
            .unwrap()
            .node_id("local-r1")
            .read_only(true),
    )
    .await
    .unwrap();

    let row = v2
        .db()
        .query_one("SELECT body FROM notes WHERE id = 1", vec![])
        .await
        .unwrap()
        .expect("note row missing");
    assert_eq!(row.values[0].as_str(), Some("hello local dir"));
    assert_eq!(
        v2.fs().read_file("/docs/readme.txt").await.unwrap(),
        b"self-hosted vault"
    );

    // Direct LocalDirStore should contain plaintext format.json and db/vfs objects.
    let raw = LocalDirStore::open(dir.path()).unwrap();
    assert!(raw.get("format.json").await.is_ok());

    v2.close();
    v1.close();
}

#[tokio::test]
async fn encryption_at_rest_range_reads_disk_cache_and_key_checks() {
    let raw = Arc::new(MemoryStore::new());
    let key = EncryptionKey::generate().unwrap();
    let wrong_key = EncryptionKey::generate().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();

    let secret_marker = b"SUPER_SECRET_MARKER_VALUE_987654321";
    let mut big_payload = vec![0x42u8; 200 * 1024];
    big_payload[100..100 + secret_marker.len()].copy_from_slice(secret_marker);

    let writer = open_vault(
        VaultConfig::with_store(raw.clone())
            .encryption_key(key.clone())
            .encryption_key_id("test-key-v1")
            .local_cache_dir(cache_dir.path())
            .node_id("enc-w1"),
    )
    .await
    .unwrap();

    assert_eq!(
        writer
            .format()
            .encryption
            .as_ref()
            .map(|e| (e.algorithm, e.key_id.as_deref())),
        Some((EncryptionAlgorithm::Aes256GcmBke1, Some("test-key-v1")))
    );

    writer
        .db()
        .execute_batch("CREATE TABLE secrets (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
        .await
        .unwrap();
    writer
        .db()
        .execute(
            "INSERT INTO secrets (id, val) VALUES (1, ?1)",
            vec![SqlValue::from(std::str::from_utf8(secret_marker).unwrap())],
        )
        .await
        .unwrap();
    writer
        .fs()
        .write_file("/secret.bin", &big_payload, WriteOptions::default())
        .await
        .unwrap();
    writer.sync().await.unwrap();
    writer.close();

    // Raw objects (other than plaintext format.json) must carry BKE1 magic and never leak plaintext.
    let objs = raw.list("").await.unwrap();
    assert!(!objs.is_empty());
    let mut saw_encrypted = false;
    for meta in objs {
        let out = raw.get(&meta.key).await.unwrap();
        if meta.key == "format.json" {
            let txt = std::str::from_utf8(&out.data).unwrap();
            assert!(txt.contains("aes256_gcm_bke1"));
            assert!(txt.contains("test-key-v1"));
            continue;
        }
        saw_encrypted = true;
        assert!(
            out.data.starts_with(b"BKE1"),
            "object {} is not BKE1-encrypted",
            meta.key
        );
        assert!(
            !out.data
                .windows(secret_marker.len())
                .any(|w| w == secret_marker),
            "plaintext leaked in encrypted object {}",
            meta.key
        );
    }
    assert!(saw_encrypted);

    // Local disk cache files must also not contain plaintext secret bytes.
    fn check_dir_no_secret(dir: &std::path::Path, secret: &[u8]) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                check_dir_no_secret(&path, secret);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                assert!(
                    !bytes.windows(secret.len()).any(|w| w == secret),
                    "plaintext leaked in disk cache file {}",
                    path.display()
                );
            }
        }
    }
    check_dir_no_secret(cache_dir.path(), secret_marker);

    // Opening without key must fail clearly.
    let err_missing = open_vault(VaultConfig::with_store(raw.clone()).read_only(true))
        .await
        .unwrap_err();
    assert!(
        err_missing.to_string().contains("encryption"),
        "unexpected error: {err_missing}"
    );

    // Opening with wrong key must fail.
    let err_wrong = open_vault(
        VaultConfig::with_store(raw.clone())
            .encryption_key(wrong_key)
            .read_only(true),
    )
    .await
    .unwrap_err();
    assert!(
        err_wrong.to_string().to_lowercase().contains("decrypt")
            || err_wrong.to_string().to_lowercase().contains("auth")
            || err_wrong.to_string().to_lowercase().contains("bke1"),
        "unexpected wrong-key error: {err_wrong}"
    );

    // Opening with right key + MetricsStore verifies range reads work and are smaller than full object.
    let metrics = Arc::new(MetricsStore::new(raw.clone()));
    let reader = open_vault(
        VaultConfig::with_store(metrics.clone())
            .encryption_key(key.clone())
            .hydration(HydrationMode::OnDemand)
            .read_only(true),
    )
    .await
    .unwrap();

    let row = reader
        .db()
        .query_one("SELECT val FROM secrets WHERE id = 1", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.values[0].as_str(),
        Some(std::str::from_utf8(secret_marker).unwrap())
    );

    metrics.reset();
    let slice = reader
        .fs()
        .read_range("/secret.bin", 100, secret_marker.len() as u64)
        .await
        .unwrap();
    assert_eq!(&slice[..], secret_marker);
    assert!(
        metrics.snapshot().bytes_downloaded < big_payload.len() as u64,
        "encrypted range read downloaded {} >= {} bytes",
        metrics.snapshot().bytes_downloaded,
        big_payload.len()
    );
    reader.close();

    // Unencrypted vault must reject passing an encryption key.
    let plain = Arc::new(MemoryStore::new());
    let p1 = open_vault(VaultConfig::with_store(plain.clone()))
        .await
        .unwrap();
    p1.close();
    let err_unexpected_key = open_vault(
        VaultConfig::with_store(plain)
            .encryption_key(key)
            .read_only(true),
    )
    .await
    .unwrap_err();
    assert!(
        err_unexpected_key.to_string().contains("not encrypted"),
        "unexpected error: {err_unexpected_key}"
    );
}

#[tokio::test]
async fn durability_manual_vs_sync_on_commit() {
    // Manual mode (default): writes stay local until sync().
    let store_manual = Arc::new(MemoryStore::new());
    let w_manual = open_vault(VaultConfig::with_store(store_manual.clone()).node_id("wm"))
        .await
        .unwrap();
    assert_eq!(w_manual.durability(), DurabilityMode::Manual);
    w_manual
        .db()
        .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);")
        .await
        .unwrap();
    w_manual.sync().await.unwrap();

    w_manual
        .db()
        .execute(
            "INSERT INTO items (id, name) VALUES (1, 'unflushed')",
            vec![],
        )
        .await
        .unwrap();

    let r_manual = open_vault(VaultConfig::with_store(store_manual.clone()).read_only(true))
        .await
        .unwrap();
    let cnt_before = r_manual
        .db()
        .query_one("SELECT COUNT(*) FROM items", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt_before.values[0].as_i64(), Some(0));

    w_manual.sync().await.unwrap();
    r_manual.sync().await.unwrap();
    let cnt_after = r_manual
        .db()
        .query_one("SELECT COUNT(*) FROM items", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt_after.values[0].as_i64(), Some(1));
    r_manual.close();
    w_manual.close();

    // SyncOnCommit mode: every write is immediately durable in object storage.
    let store_soc = Arc::new(MemoryStore::new());
    let w_soc = open_vault(
        VaultConfig::with_store(store_soc.clone())
            .durability(DurabilityMode::SyncOnCommit)
            .node_id("ws"),
    )
    .await
    .unwrap();
    assert_eq!(w_soc.durability(), DurabilityMode::SyncOnCommit);

    w_soc
        .db()
        .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);")
        .await
        .unwrap();
    w_soc
        .db()
        .execute("INSERT INTO items (id, name) VALUES (1, 'durable')", vec![])
        .await
        .unwrap();
    w_soc
        .db()
        .with_transaction(|tx| {
            tx.execute("INSERT INTO items (id, name) VALUES (2, 'tx-durable')", [])
                .map_err(|e| bucklite::BuckliteError::sqlite(e.to_string()))?;
            Ok(())
        })
        .await
        .unwrap();

    let r_soc = open_vault(VaultConfig::with_store(store_soc.clone()).read_only(true))
        .await
        .unwrap();
    let cnt_soc = r_soc
        .db()
        .query_one("SELECT COUNT(*) FROM items", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt_soc.values[0].as_i64(), Some(2));

    // Mid-transaction writes under BEGIN IMMEDIATE must NOT sync until COMMIT.
    w_soc.db().execute_batch("BEGIN IMMEDIATE;").await.unwrap();
    w_soc
        .db()
        .execute(
            "INSERT INTO items (id, name) VALUES (3, 'in-flight')",
            vec![],
        )
        .await
        .unwrap();
    r_soc.sync().await.unwrap();
    let cnt_mid = r_soc
        .db()
        .query_one("SELECT COUNT(*) FROM items", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt_mid.values[0].as_i64(), Some(2));

    w_soc.db().execute_batch("COMMIT;").await.unwrap();
    r_soc.sync().await.unwrap();
    let cnt_after_commit = r_soc
        .db()
        .query_one("SELECT COUNT(*) FROM items", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt_after_commit.values[0].as_i64(), Some(3));

    r_soc.close();
    w_soc.close();
}

#[tokio::test]
async fn point_in_time_restore_restores_sql_and_vfs_forward() {
    let raw = Arc::new(MemoryStore::new());
    let v = open_vault(
        VaultConfig::with_store(raw.clone())
            .sync_mode(SyncMode::SingleWriter)
            .node_id("pitr-w"),
    )
    .await
    .unwrap();

    v.db()
        .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT);")
        .await
        .unwrap();
    v.db()
        .execute("INSERT INTO docs (id, title) VALUES (1, 'v1')", vec![])
        .await
        .unwrap();
    v.fs()
        .write_file("/a.txt", b"alpha-v1", WriteOptions::default())
        .await
        .unwrap();
    let s1 = v.sync().await.unwrap();
    let t1_after = now_ms();
    tokio::time::sleep(Duration::from_millis(15)).await;

    v.db()
        .execute("INSERT INTO docs (id, title) VALUES (2, 'v2')", vec![])
        .await
        .unwrap();
    v.fs()
        .write_file("/a.txt", b"alpha-v2", WriteOptions::default())
        .await
        .unwrap();
    v.fs()
        .write_file("/b.txt", b"beta-v2", WriteOptions::default())
        .await
        .unwrap();
    let s2 = v.sync().await.unwrap();
    let t2_after = now_ms();
    tokio::time::sleep(Duration::from_millis(15)).await;

    v.db()
        .execute("DELETE FROM docs WHERE id = 1", vec![])
        .await
        .unwrap();
    v.fs().unlink("/a.txt").await.unwrap();
    let s3 = v.sync().await.unwrap();
    assert!(s3.current_txid > s2.current_txid && s2.current_txid > s1.current_txid);

    let points = v.list_restore_points().await.unwrap();
    assert!(
        points.len() >= 3,
        "expected >=3 restore points, got {points:?}"
    );
    assert!(points.windows(2).all(|w| w[0].txid < w[1].txid));

    // Restore to s1 by txid.
    let res1 = v
        .restore(RestoreTarget::TxId(s1.current_txid))
        .await
        .unwrap();
    assert_eq!(res1.restored_from_txid, s1.current_txid);
    assert!(res1.new_txid > s3.current_txid);

    let rows1 = v
        .db()
        .query("SELECT id, title FROM docs ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0].values[1].as_str(), Some("v1"));
    assert_eq!(v.fs().read_file("/a.txt").await.unwrap(), b"alpha-v1");
    assert!(v.fs().stat("/b.txt").await.unwrap().is_none());

    // Fresh reader sees the forward-restored state.
    let reader = open_vault(VaultConfig::with_store(raw).read_only(true))
        .await
        .unwrap();
    let r_rows = reader
        .db()
        .query("SELECT id, title FROM docs ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(r_rows.len(), 1);
    assert_eq!(reader.fs().read_file("/a.txt").await.unwrap(), b"alpha-v1");
    reader.close();

    // Now restore to s2 by timestamp!
    let _ = t1_after;
    let res2 = v
        .restore(RestoreTarget::TimestampMs(t2_after))
        .await
        .unwrap();
    assert_eq!(res2.restored_from_txid, s2.current_txid);
    assert!(res2.new_txid > res1.new_txid);

    let rows2 = v
        .db()
        .query("SELECT id, title FROM docs ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows2.len(), 2);
    assert_eq!(v.fs().read_file("/a.txt").await.unwrap(), b"alpha-v2");
    assert_eq!(v.fs().read_file("/b.txt").await.unwrap(), b"beta-v2");

    v.close();
}
