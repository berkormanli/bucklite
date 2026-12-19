use async_trait::async_trait;
use bucklite::{
    BuckliteError, ErrorCode, GcOptions, HydrationMode, MemoryStore, ObjectStore, Result, S3Config,
    S3Credentials, S3Store, SqlValue, SyncMode, VaultConfig, WriteOptions, open_vault,
};
use bucklite_storage::{ConditionalGet, GetOutput, ObjectMeta};
use bytes::Bytes;
use futures::StreamExt;
use futures::future::join_all;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Wrapper `ObjectStore` that injects transient storage failures when armed.
#[derive(Debug)]
struct FaultyStore {
    inner: Arc<MemoryStore>,
    fail_puts: AtomicBool,
    fail_gets: AtomicBool,
    fail_count: AtomicUsize,
}

impl FaultyStore {
    fn new(inner: Arc<MemoryStore>) -> Self {
        Self {
            inner,
            fail_puts: AtomicBool::new(false),
            fail_gets: AtomicBool::new(false),
            fail_count: AtomicUsize::new(0),
        }
    }

    fn check_put(&self) -> Result<()> {
        if self.fail_puts.load(Ordering::Relaxed) {
            self.fail_count.fetch_add(1, Ordering::Relaxed);
            return Err(BuckliteError::storage("injected transient PUT 500"));
        }
        Ok(())
    }

    fn check_get(&self) -> Result<()> {
        if self.fail_gets.load(Ordering::Relaxed) {
            self.fail_count.fetch_add(1, Ordering::Relaxed);
            return Err(BuckliteError::storage("injected transient GET 429"));
        }
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for FaultyStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        self.check_get()?;
        self.inner.get(key).await
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        self.check_get()?;
        self.inner.get_if_none_match(key, etag).await
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        self.check_get()?;
        self.inner.get_range(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.check_get()?;
        self.inner.head(key).await
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        self.check_put()?;
        self.inner.put(key, data).await
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        self.check_put()?;
        self.inner.put_if_not_exists(key, data).await
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        self.check_put()?;
        self.inner.put_if_match(key, data, etag).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.check_put()?;
        self.inner.delete(key).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.check_get()?;
        self.inner.list(prefix).await
    }
}

#[tokio::test]
async fn e2e_corrupt_chunk_and_ltx_detected() {
    let store = Arc::new(MemoryStore::new());
    let writer = open_vault(
        VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .fs_chunk_size(65_536)
            .node_id("corrupt-writer"),
    )
    .await
    .unwrap();
    writer
        .fs()
        .write_file(
            "/secret.txt",
            b"integrity-protected payload",
            WriteOptions::default(),
        )
        .await
        .unwrap();
    writer
        .db()
        .execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'ok');",
        )
        .await
        .unwrap();
    writer.sync().await.unwrap();
    writer.close();

    // Flip a byte in the stored .chk object.
    let chk_keys: Vec<_> = store
        .list("chunks/fs/")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .collect();
    assert_eq!(chk_keys.len(), 1);
    let mut chk_bytes = store.get(&chk_keys[0]).await.unwrap().data.to_vec();
    let last = chk_bytes.len() - 1;
    chk_bytes[last] ^= 0xff;
    store
        .put(&chk_keys[0], Bytes::from(chk_bytes))
        .await
        .unwrap();

    let reader = open_vault(
        VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .read_only(true)
            .hydration(HydrationMode::OnDemand),
    )
    .await
    .unwrap();
    let err = reader.fs().read_file("/secret.txt").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::CorruptChunk);
    reader.close();

    // Flip a byte in the stored .ltx directory/trailer area and assert cold open catches it.
    let ltx_keys: Vec<_> = store
        .list("db/ltx/")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .collect();
    assert!(!ltx_keys.is_empty());
    let mut ltx_bytes = store.get(&ltx_keys[0]).await.unwrap().data.to_vec();
    let idx = ltx_bytes.len() - 5;
    ltx_bytes[idx] ^= 0xaa;
    store
        .put(&ltx_keys[0], Bytes::from(ltx_bytes))
        .await
        .unwrap();

    let err = open_vault(
        VaultConfig::with_store(store as Arc<dyn ObjectStore>)
            .read_only(true)
            .hydration(HydrationMode::OnDemand),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::CorruptChunk);
}

#[tokio::test]
async fn e2e_unsupported_spec_version_rejected() {
    let store = Arc::new(MemoryStore::new());
    let bad_format = serde_json::json!({
        "spec_version": 99,
        "hash_algo": "blake3",
        "fs_chunk_size": 2_097_152,
        "db_page_size": 4096,
        "db_block_pages": 16,
        "compression": "zstd",
        "sync_mode": "single_writer"
    });
    store
        .put("format.json", Bytes::from(bad_format.to_string()))
        .await
        .unwrap();

    let err = open_vault(VaultConfig::with_store(store as Arc<dyn ObjectStore>))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::UnsupportedVersion);
}

#[tokio::test]
async fn fault_injection_transient_storage_errors_and_recovery() {
    let mem = Arc::new(MemoryStore::new());
    let faulty = Arc::new(FaultyStore::new(Arc::clone(&mem)));
    let vault = open_vault(
        VaultConfig::with_store(Arc::clone(&faulty) as Arc<dyn ObjectStore>).node_id("fault-node"),
    )
    .await
    .unwrap();

    vault
        .db()
        .execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT); INSERT INTO log VALUES (1, 'first');")
        .await
        .unwrap();
    vault.sync().await.unwrap();

    // Inject transient PUT failure during sync & file write.
    faulty.fail_puts.store(true, Ordering::Relaxed);
    vault
        .db()
        .execute("INSERT INTO log VALUES (2, 'retry-me')", vec![])
        .await
        .unwrap();
    let sync_err = vault.sync().await.unwrap_err();
    assert_eq!(sync_err.code(), ErrorCode::Storage);

    let write_err = vault
        .fs()
        .write_file("/fail.txt", b"payload", WriteOptions::default())
        .await
        .unwrap_err();
    assert_eq!(write_err.code(), ErrorCode::Storage);

    // Clear fault and verify retry succeeds with intact state.
    faulty.fail_puts.store(false, Ordering::Relaxed);
    assert!(faulty.fail_count.load(Ordering::Relaxed) >= 2);
    vault
        .fs()
        .write_file("/ok.txt", b"recovered", WriteOptions::default())
        .await
        .unwrap();
    vault.sync().await.unwrap();
    vault.close();

    // Verify cold reader sees all data intact (and transient GET fault surfaces as ERR_STORAGE).
    faulty.fail_gets.store(true, Ordering::Relaxed);
    let get_err = open_vault(
        VaultConfig::with_store(Arc::clone(&faulty) as Arc<dyn ObjectStore>).read_only(true),
    )
    .await
    .unwrap_err();
    assert_eq!(get_err.code(), ErrorCode::Storage);

    faulty.fail_gets.store(false, Ordering::Relaxed);
    let reader = open_vault(
        VaultConfig::with_store(mem as Arc<dyn ObjectStore>)
            .read_only(true)
            .hydration(HydrationMode::OnDemand),
    )
    .await
    .unwrap();
    assert_eq!(
        reader.fs().read_file("/ok.txt").await.unwrap(),
        b"recovered"
    );
    let rows = reader
        .db()
        .query("SELECT id FROM log ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    reader.close();
}

#[tokio::test]
async fn crash_consistency_orphan_chunk_and_grace_period_boundary() {
    let store = Arc::new(MemoryStore::new());
    let vault = open_vault(
        VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .fs_chunk_size(65_536)
            .node_id("gc-boundary"),
    )
    .await
    .unwrap();

    // Simulate a process crash after uploading a chunk but before committing SQLite metadata.
    let (orphan_hash, orphan_bytes) =
        bucklite_core::encode_chunk(b"orphaned-crash-chunk", bucklite::Compression::Zstd).unwrap();
    let orphan_key = bucklite_core::keys::fs_chunk_key("", &orphan_hash).unwrap();
    store
        .put(&orphan_key, Bytes::from(orphan_bytes))
        .await
        .unwrap();

    // Live file chunk must never be swept.
    vault
        .fs()
        .write_file("/live.txt", b"live-data", WriteOptions::default())
        .await
        .unwrap();
    vault.sync().await.unwrap();

    // When age < grace_period_ms, orphan is kept.
    let kept = vault
        .compact_and_gc(GcOptions {
            force_compaction: false,
            retention_window_ms: 86_400_000,
            grace_period_ms: 60_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(kept.deleted_chunks, 0);
    assert!(store.head(&orphan_key).await.is_ok());

    // Backdate orphan past grace period; now it is deleted while live chunk remains.
    let old_ts = bucklite_storage::now_unix_ms().saturating_sub(120_000);
    assert!(store.set_last_modified_ms(&orphan_key, old_ts));
    let swept = vault
        .compact_and_gc(GcOptions {
            force_compaction: false,
            retention_window_ms: 86_400_000,
            grace_period_ms: 60_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(swept.deleted_chunks, 1);
    assert!(store.head(&orphan_key).await.is_err());
    assert_eq!(
        vault.fs().read_file("/live.txt").await.unwrap(),
        b"live-data"
    );
    vault.close();
}

#[tokio::test]
async fn threshold_triggered_compaction_without_force() {
    let store = Arc::new(MemoryStore::new());
    let vault = open_vault(
        VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .compaction_threshold(4)
            .node_id("threshold-node"),
    )
    .await
    .unwrap();
    vault
        .db()
        .execute_batch("CREATE TABLE seq (id INTEGER PRIMARY KEY);")
        .await
        .unwrap();
    vault.sync().await.unwrap(); // seg 1

    for i in 1..=2 {
        vault
            .db()
            .execute("INSERT INTO seq VALUES (?)", vec![SqlValue::from(i as i64)])
            .await
            .unwrap();
        vault.sync().await.unwrap(); // seg 2, 3
    }

    let early = vault
        .compact_and_gc(GcOptions {
            force_compaction: false,
            retention_window_ms: 0,
            grace_period_ms: 86_400_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        !early.compacted,
        "expected no compaction at 3 <= threshold 4"
    );

    for i in 3..=4 {
        vault
            .db()
            .execute("INSERT INTO seq VALUES (?)", vec![SqlValue::from(i as i64)])
            .await
            .unwrap();
        vault.sync().await.unwrap(); // seg 4, 5 (> 4)
    }

    let compacted = vault
        .compact_and_gc(GcOptions {
            force_compaction: false,
            retention_window_ms: 0,
            grace_period_ms: 86_400_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        compacted.compacted,
        "expected compaction at 5 > threshold 4"
    );
    assert!(compacted.deleted_segments >= 5);
    vault.close();
}

#[tokio::test]
async fn concurrent_single_vault_and_mode_a_cas_race() {
    let store = Arc::new(MemoryStore::new());
    let vault = Arc::new(
        open_vault(
            VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
                .node_id("concurrent-node"),
        )
        .await
        .unwrap(),
    );
    vault
        .db()
        .execute_batch("CREATE TABLE c (id INTEGER PRIMARY KEY, val TEXT);")
        .await
        .unwrap();

    // 8 concurrent tasks sharing one Arc<Vault>.
    let tasks = (0..8).map(|i| {
        let v = Arc::clone(&vault);
        tokio::spawn(async move {
            let path = format!("/conc/file-{i}.txt");
            let data = format!("payload-{i}-data");
            v.fs()
                .write_file(&path, data.as_bytes(), WriteOptions::default())
                .await
                .unwrap();
            let got = v.fs().read_range(&path, 0, 7).await.unwrap();
            assert_eq!(got, b"payload");
            assert!(v.fs().stat(&path).await.unwrap().is_some());
            v.db()
                .execute(
                    "INSERT INTO c (id, val) VALUES (?, ?)",
                    vec![SqlValue::from(i as i64), SqlValue::from(data)],
                )
                .await
                .unwrap();
            let rows = v
                .db()
                .query("SELECT COUNT(*) AS n FROM c", vec![])
                .await
                .unwrap();
            assert!(rows[0].values[0].as_i64().unwrap() >= 1);
        })
    });
    for res in join_all(tasks).await {
        res.unwrap();
    }
    vault.sync().await.unwrap();
    vault.close();

    // 6 Mode A writers race If-Match simultaneously: exactly 1 wins, 5 receive ERR_FENCED.
    let mut writers = Vec::new();
    for i in 0..6 {
        let w = open_vault(
            VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
                .node_id(format!("racer-{i}")),
        )
        .await
        .unwrap();
        w.db()
            .execute(
                "INSERT INTO c (id, val) VALUES (?, ?)",
                vec![
                    SqlValue::from(100 + i as i64),
                    SqlValue::from(format!("r-{i}")),
                ],
            )
            .await
            .unwrap();
        writers.push(w);
    }

    let outcomes = join_all(writers.iter().map(|w| w.sync())).await;
    let winners = outcomes.iter().filter(|r| r.is_ok()).count();
    let fenced = outcomes
        .iter()
        .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Fenced))
        .count();
    assert_eq!(
        winners, 1,
        "expected exactly 1 CAS winner, got {outcomes:?}"
    );
    assert_eq!(fenced, 5, "expected 5 fenced writers, got {outcomes:?}");

    for w in writers {
        w.close();
    }
}

#[tokio::test]
async fn vfs_edge_cases_empty_unicode_and_rename_errors() {
    let store = Arc::new(MemoryStore::new());
    let vault =
        open_vault(VaultConfig::with_store(store as Arc<dyn ObjectStore>).node_id("edge-node"))
            .await
            .unwrap();

    // 0-byte file round-trip + range + stream.
    let stat = vault
        .fs()
        .write_file("/empty.bin", b"", WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(stat.size, 0);
    assert_eq!(vault.fs().read_file("/empty.bin").await.unwrap(), b"");
    assert_eq!(
        vault.fs().read_range("/empty.bin", 0, 100).await.unwrap(),
        b""
    );
    let mut rs = vault.fs().open_read_stream("/empty.bin").await.unwrap();
    assert!(rs.next().await.is_none());

    // Deep unicode path.
    let uni_path = "/日本語/émoji 🚀/nested/dir/notes.txt";
    vault
        .fs()
        .write_file(uni_path, b"unicode-ok", WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(vault.fs().read_file(uni_path).await.unwrap(), b"unicode-ok");

    // Duplicate mkdir -> ERR_ALREADY_EXISTS.
    vault.fs().mkdir("/dup", false).await.unwrap();
    let err = vault.fs().mkdir("/dup", false).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AlreadyExists);

    // Rename overwrite file succeeds.
    vault
        .fs()
        .write_file("/a.txt", b"new-content", WriteOptions::default())
        .await
        .unwrap();
    vault
        .fs()
        .write_file("/b.txt", b"old-content", WriteOptions::default())
        .await
        .unwrap();
    vault.fs().rename("/a.txt", "/b.txt").await.unwrap();
    assert_eq!(
        vault.fs().read_file("/b.txt").await.unwrap(),
        b"new-content"
    );
    assert!(vault.fs().stat("/a.txt").await.unwrap().is_none());

    // Rename missing source -> ERR_NOT_FOUND.
    let err = vault
        .fs()
        .rename("/missing.txt", "/dest.txt")
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    // Rename file onto existing directory -> ERR_ALREADY_EXISTS.
    let err = vault.fs().rename("/b.txt", "/dup").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AlreadyExists);

    // Rename directory into its own subtree -> ERR_INVALID_INPUT.
    vault.fs().mkdir("/parent/child", true).await.unwrap();
    let err = vault
        .fs()
        .rename("/parent", "/parent/child/moved")
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    vault.close();
}

#[tokio::test]
async fn auto_sync_interval_ms_pushes_and_stops_on_close() {
    let store = Arc::new(MemoryStore::new());
    let vault = open_vault(
        VaultConfig::with_store(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .sync_mode(SyncMode::SingleWriter)
            .auto_sync_interval_ms(50)
            .node_id("auto-sync-node"),
    )
    .await
    .unwrap();

    vault
        .fs()
        .write_file(
            "/auto.txt",
            b"synced-automatically",
            WriteOptions::default(),
        )
        .await
        .unwrap();
    vault
        .db()
        .execute_batch(
            "CREATE TABLE auto_t (id INTEGER PRIMARY KEY); INSERT INTO auto_t VALUES (42);",
        )
        .await
        .unwrap();

    // Wait for background auto-sync to push without calling vault.sync() manually.
    let mut synced = false;
    for _ in 0..30 {
        if store.head("manifests/head.json").await.is_ok() {
            synced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(synced, "expected auto-sync to publish manifests/head.json");
    vault.close();

    let reader = open_vault(
        VaultConfig::with_store(store as Arc<dyn ObjectStore>)
            .read_only(true)
            .hydration(HydrationMode::OnDemand),
    )
    .await
    .unwrap();
    assert_eq!(
        reader.fs().read_file("/auto.txt").await.unwrap(),
        b"synced-automatically"
    );
    let rows = reader
        .db()
        .query("SELECT id FROM auto_t", vec![])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[0].as_i64(), Some(42));
    reader.close();
}

#[tokio::test]
async fn s3_store_list_pagination_over_1000_keys_and_http_faults() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fail_next = Arc::new(AtomicBool::new(false));
    let fail_flag = Arc::clone(&fail_next);

    let server = tokio::spawn(async move {
        let total = 1250usize;
        let page_size = 500usize;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let Ok(n) = sock.read(&mut buf).await else {
                continue;
            };
            if n == 0 {
                continue;
            }
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or("");
            let path_and_query = first_line.split_whitespace().nth(1).unwrap_or("/");

            if fail_flag.load(Ordering::Relaxed) {
                let body = "<Error><Code>AccessDenied</Code></Error>";
                let resp = format!(
                    "HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                continue;
            }

            let start = path_and_query
                .split('&')
                .find_map(|kv| {
                    kv.split('?')
                        .next_back()
                        .and_then(|s| s.strip_prefix("continuation-token="))
                })
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            let end = (start + page_size).min(total);
            let truncated = end < total;

            let mut xml = String::from(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>pg</Name><IsTruncated>"#,
            );
            xml.push_str(if truncated { "true" } else { "false" });
            xml.push_str("</IsTruncated>");
            if truncated {
                xml.push_str(&format!(
                    "<NextContinuationToken>{end}</NextContinuationToken>"
                ));
            }
            for i in start..end {
                xml.push_str(&format!(
                    "<Contents><Key>obj-{i:04}.bin</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>\"e{i}\"</ETag><Size>1</Size></Contents>"
                ));
            }
            xml.push_str("</ListBucketResult>");

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                xml.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let store = S3Store::new(&S3Config {
        bucket: "pg".to_string(),
        prefix: String::new(),
        endpoint: Some(format!("http://{addr}")),
        region: Some("us-east-1".to_string()),
        credentials: Some(S3Credentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        }),
        virtual_hosted_style: false,
    })
    .unwrap();

    let listed = store.list("").await.unwrap();
    assert_eq!(listed.len(), 1250);
    assert_eq!(listed[0].key, "obj-0000.bin");
    assert_eq!(listed[1249].key, "obj-1249.bin");

    // Verify HTTP 500 surfaces as ErrorCode::Storage.
    fail_next.store(true, Ordering::Relaxed);
    let err = store.head("missing.bin").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Storage);

    server.abort();
}
