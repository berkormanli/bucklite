use bucklite::{
    ErrorCode, GcOptions, HydrationMode, MemoryStore, MetricsStore, ObjectStore, SqlValue,
    VaultConfig, WriteOptions, open_vault,
};
use futures::StreamExt;
use std::sync::Arc;

fn incompressible_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed;
    let mut out = vec![0u8; len];
    for chunk in out.chunks_mut(8) {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let word = (z ^ (z >> 31)).to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&word[..n]);
    }
    out
}

/// M2 Acceptance Criterion:
/// - Upload a 50 MiB file (25 x 2 MiB chunks).
/// - Read a 4 KiB middle byte range on a second node (fetching EXACTLY 1 chunk).
/// - Atomically rename across directories with ZERO S3/R2 requests.
/// - Sync to second node and verify metadata, range read, and streaming read.
/// - Unlink + GC with 24h grace period retains chunks; after backdating, GC sweeps all orphaned chunks.
#[tokio::test]
async fn m2_50mib_full_flow() {
    let raw_store = Arc::new(MemoryStore::new());
    let metrics_a = Arc::new(MetricsStore::new(raw_store.clone()));

    let vault_a = open_vault(
        VaultConfig::with_store(metrics_a.clone())
            .hydration(HydrationMode::OnDemand)
            .node_id("node-a"),
    )
    .await
    .unwrap();

    // 50 MiB incompressible file (25 x 2 MiB chunks).
    let file_size = 50 * 1024 * 1024;
    let payload = incompressible_bytes(file_size, 0xfeed_face_cafe_babe);
    let stat = vault_a
        .fs()
        .write_file(
            "/reports/2026/q4.bin",
            &payload,
            WriteOptions {
                mime_type: Some("application/octet-stream".to_string()),
                meta: Some(serde_json::json!({ "quarter": "Q4" })),
                create_parents: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(stat.size, file_size as u64);
    assert_eq!(raw_store.list("chunks/fs/").await.unwrap().len(), 25);

    // Also keep a small live file so GC leaves its chunk untouched.
    vault_a
        .fs()
        .write_file("/keep.txt", b"do not delete me", WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(raw_store.list("chunks/fs/").await.unwrap().len(), 26);

    // Create /archive before renaming, then assert rename does ZERO S3/R2 requests.
    vault_a.fs().mkdir("/archive", false).await.unwrap();
    metrics_a.reset();
    vault_a
        .fs()
        .rename("/reports/2026/q4.bin", "/archive/q4-final.bin")
        .await
        .unwrap();
    assert_eq!(
        metrics_a.snapshot().total_requests(),
        0,
        "VFS rename must perform zero object store requests"
    );

    // Relational table coexists in the same SQLite DB.
    vault_a
        .db()
        .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, path TEXT NOT NULL);")
        .await
        .unwrap();
    vault_a
        .db()
        .execute(
            "INSERT INTO docs (id, path) VALUES (1, ?1)",
            vec![SqlValue::from("/archive/q4-final.bin")],
        )
        .await
        .unwrap();

    vault_a.sync().await.unwrap();

    // Node B opens in OnDemand mode wrapped in MetricsStore.
    let metrics_b = Arc::new(MetricsStore::new(raw_store.clone()));
    let vault_b = open_vault(
        VaultConfig::with_store(metrics_b.clone())
            .hydration(HydrationMode::OnDemand)
            .read_only(true)
            .node_id("node-b"),
    )
    .await
    .unwrap();

    // Read a 4 KiB range squarely in the middle of chunk 12 (offset = 25 MiB + 1234).
    let range_offset = 12 * 2 * 1024 * 1024 + 1234;
    let range_len = 4096usize;
    metrics_b.reset();
    let slice = vault_b
        .fs()
        .read_range("/archive/q4-final.bin", range_offset, range_len as u64)
        .await
        .unwrap();
    assert_eq!(
        slice.as_slice(),
        &payload[range_offset as usize..range_offset as usize + range_len]
    );
    let snap_b = metrics_b.snapshot();
    assert_eq!(
        snap_b.get_count, 1,
        "middle 4 KiB range read must fetch EXACTLY 1 chunk object, got {}",
        snap_b.get_count
    );

    // Read-only enforcement.
    let ro_err = vault_b
        .fs()
        .write_file("/nope.txt", b"x", WriteOptions::default())
        .await
        .unwrap_err();
    assert_eq!(ro_err.code(), ErrorCode::ReadOnly);

    // Verify metadata and SQLite row on Node B.
    let entries = vault_b.fs().readdir("/archive").await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "q4-final.bin");
    let doc_row = vault_b
        .db()
        .query_one("SELECT path FROM docs WHERE id = 1", vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(doc_row.values[0].as_str(), Some("/archive/q4-final.bin"));

    // Verify streaming read on /keep.txt.
    let mut stream = vault_b.fs().open_read_stream("/keep.txt").await.unwrap();
    let mut streamed = Vec::new();
    while let Some(chunk) = stream.next().await {
        streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(streamed, b"do not delete me");

    // Unlink 50 MiB file on Node A and sync before compaction/GC.
    vault_a.fs().unlink("/archive/q4-final.bin").await.unwrap();
    assert!(
        vault_a
            .fs()
            .stat("/archive/q4-final.bin")
            .await
            .unwrap()
            .is_none()
    );
    vault_a.sync().await.unwrap();

    // GC with default 24h grace period retains all orphaned chunks.
    let gc_retained = vault_a.compact_and_gc(GcOptions::default()).await.unwrap();
    assert_eq!(gc_retained.scanned_chunks, 26);
    assert_eq!(gc_retained.live_chunks, 1);
    assert_eq!(gc_retained.deleted_chunks, 0);

    // Backdate all chunk objects past grace period, then run GC -> sweeps all 25 orphaned chunks.
    for obj in raw_store.list("chunks/fs/").await.unwrap() {
        raw_store.set_last_modified_ms(&obj.key, 1);
    }
    let gc_swept = vault_a
        .compact_and_gc(GcOptions {
            force_compaction: true,
            retention_window_ms: 0,
            grace_period_ms: 86_400_000,
            write_audit_log: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(gc_swept.deleted_chunks, 25);
    assert_eq!(gc_swept.live_chunks, 1);
    assert_eq!(raw_store.list("chunks/fs/").await.unwrap().len(), 1);
    assert_eq!(raw_store.list("gc/").await.unwrap().len(), 1);
    assert_eq!(
        vault_a.fs().read_file("/keep.txt").await.unwrap(),
        b"do not delete me"
    );

    vault_b.close();
    vault_a.close();
}

#[tokio::test]
async fn m2_streaming_write_dedup_and_recursive_rmdir() {
    let raw_store = Arc::new(MemoryStore::new());
    let vault = open_vault(
        VaultConfig::with_store(raw_store.clone())
            .fs_chunk_size(64 * 1024)
            .hydration(HydrationMode::OnDemand),
    )
    .await
    .unwrap();

    // Write via streaming writer across multiple chunk boundaries.
    let mut writer = vault
        .fs()
        .open_write_stream("/stream/data.bin", WriteOptions::default())
        .unwrap();
    let expected = incompressible_bytes(200_000, 0xabcd_ef01);
    for slice in expected.chunks(30_000) {
        writer.write(slice).await.unwrap();
    }
    let st = writer.finish().await.unwrap();
    assert_eq!(st.size, expected.len() as u64);
    assert_eq!(
        vault.fs().read_file("/stream/data.bin").await.unwrap(),
        expected
    );

    // Dedup: identical content written to a second path uploads 0 additional chunks.
    let before = raw_store.list("chunks/fs/").await.unwrap().len();
    vault
        .fs()
        .write_file("/stream/dup.bin", &expected, WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(raw_store.list("chunks/fs/").await.unwrap().len(), before);

    // Non-recursive rmdir fails on non-empty directory.
    assert!(vault.fs().rmdir("/stream", false).await.is_err());

    // Recursive rmdir soft-deletes subtree.
    vault.fs().rmdir("/stream", true).await.unwrap();
    assert!(vault.fs().stat("/stream").await.unwrap().is_none());
    assert!(vault.fs().stat("/stream/data.bin").await.unwrap().is_none());

    vault.close();
}
