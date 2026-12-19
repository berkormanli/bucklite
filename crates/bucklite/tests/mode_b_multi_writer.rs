use async_trait::async_trait;
use bucklite::{
    BuckliteError, GcOptions, MemoryStore, ObjectStore, Result, SqlValue, SyncMode, Vault,
    VaultConfig, VfsConflictPolicy, WriteOptions, open_vault,
};
use bucklite_storage::{ConditionalGet, GetOutput, ObjectMeta};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Wraps `MemoryStore` with a toggleable offline switch to simulate truly disconnected nodes.
#[derive(Debug)]
struct ToggleOfflineStore {
    inner: Arc<MemoryStore>,
    offline: AtomicBool,
}

impl ToggleOfflineStore {
    fn new(inner: Arc<MemoryStore>) -> Self {
        Self {
            inner,
            offline: AtomicBool::new(false),
        }
    }

    fn set_offline(&self, offline: bool) {
        self.offline.store(offline, Ordering::Release);
    }

    fn check_online(&self) -> Result<()> {
        if self.offline.load(Ordering::Acquire) {
            return Err(BuckliteError::storage("simulated network disconnect"));
        }
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for ToggleOfflineStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        self.check_online()?;
        self.inner.get(key).await
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        self.check_online()?;
        self.inner.get_if_none_match(key, etag).await
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        self.check_online()?;
        self.inner.get_range(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.check_online()?;
        self.inner.head(key).await
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        self.check_online()?;
        self.inner.put(key, data).await
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        self.check_online()?;
        self.inner.put_if_not_exists(key, data).await
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        self.check_online()?;
        self.inner.put_if_match(key, data, etag).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.check_online()?;
        self.inner.delete(key).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.check_online()?;
        self.inner.list(prefix).await
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LogicalSnapshot {
    tasks: Vec<(String, String, String, Vec<u8>)>,
    files: BTreeMap<String, Vec<u8>>,
    dirs: Vec<String>,
}

async fn snapshot_vault(vault: &Vault) -> LogicalSnapshot {
    let task_rows = vault
        .db()
        .query(
            "SELECT id, title, status, COALESCE(payload, X'') FROM tasks ORDER BY id ASC",
            vec![],
        )
        .await
        .unwrap();
    let tasks = task_rows
        .into_iter()
        .map(|r| {
            (
                r.values[0].as_str().unwrap().to_string(),
                r.values[1].as_str().unwrap().to_string(),
                r.values[2].as_str().unwrap().to_string(),
                r.values[3].as_bytes().unwrap_or(&[]).to_vec(),
            )
        })
        .collect();

    let mut files = BTreeMap::new();
    let mut dirs = Vec::new();
    let mut stack = vec!["/".to_string()];
    while let Some(dir) = stack.pop() {
        dirs.push(dir.clone());
        for entry in vault.fs().readdir(&dir).await.unwrap() {
            if entry.kind == bucklite::FileKind::Dir {
                stack.push(entry.path);
            } else {
                let bytes = vault.fs().read_file(&entry.path).await.unwrap();
                files.insert(entry.path, bytes);
            }
        }
    }
    dirs.sort();
    LogicalSnapshot { tasks, files, dirs }
}

async fn run_lww_scenario(a_syncs_first: bool) -> LogicalSnapshot {
    let raw = Arc::new(MemoryStore::new());
    let store_a = Arc::new(ToggleOfflineStore::new(raw.clone()));
    let store_b = Arc::new(ToggleOfflineStore::new(raw.clone()));

    let ddl = "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL, payload BLOB);";

    let a = open_vault(
        VaultConfig::with_store(store_a.clone())
            .sync_mode(SyncMode::MultiWriter)
            .vfs_conflict_policy(VfsConflictPolicy::Lww)
            .node_id("node-a"),
    )
    .await
    .unwrap();
    let b = open_vault(
        VaultConfig::with_store(store_b.clone())
            .sync_mode(SyncMode::MultiWriter)
            .vfs_conflict_policy(VfsConflictPolicy::Lww)
            .node_id("node-b"),
    )
    .await
    .unwrap();

    a.db().execute_batch(ddl).await.unwrap();
    b.db().execute_batch(ddl).await.unwrap();
    a.db().enable_multi_writer_table("tasks").await.unwrap();
    b.db().enable_multi_writer_table("tasks").await.unwrap();

    // Seed shared baseline rows while online.
    a.db()
        .execute(
            "INSERT INTO tasks (id, title, status, payload) VALUES (?1, ?2, ?3, ?4)",
            vec![
                SqlValue::from("t-disjoint"),
                SqlValue::from("Base Title"),
                SqlValue::from("todo"),
                SqlValue::from(vec![1u8, 2, 3]),
            ],
        )
        .await
        .unwrap();
    a.db()
        .execute(
            "INSERT INTO tasks (id, title, status, payload) VALUES (?1, ?2, ?3, ?4)",
            vec![
                SqlValue::from("t-overlap"),
                SqlValue::from("Overlap"),
                SqlValue::from("open"),
                SqlValue::from(vec![0u8]),
            ],
        )
        .await
        .unwrap();
    a.db()
        .execute(
            "INSERT INTO tasks (id, title, status, payload) VALUES (?1, ?2, ?3, ?4)",
            vec![
                SqlValue::from("t-del-vs-upd"),
                SqlValue::from("Doomed"),
                SqlValue::from("open"),
                SqlValue::from(vec![]),
            ],
        )
        .await
        .unwrap();
    a.sync().await.unwrap();
    b.sync().await.unwrap();

    // Disconnect BOTH nodes from S3/R2!
    store_a.set_offline(true);
    store_b.set_offline(true);

    // Offline edits on Node A.
    a.db()
        .execute(
            "UPDATE tasks SET title = ?1 WHERE id = 't-disjoint'",
            vec![SqlValue::from("Title from A")],
        )
        .await
        .unwrap();
    a.db()
        .execute(
            "UPDATE tasks SET status = ?1, payload = ?2 WHERE id = 't-overlap'",
            vec![SqlValue::from("status-A"), SqlValue::from(vec![0xAAu8, 1])],
        )
        .await
        .unwrap();
    a.db()
        .execute("DELETE FROM tasks WHERE id = 't-del-vs-upd'", vec![])
        .await
        .unwrap();
    a.db()
        .execute(
            "INSERT INTO tasks (id, title, status, payload) VALUES ('only-a', 'From A', 'new', X'0A')",
            vec![],
        )
        .await
        .unwrap();
    a.fs()
        .write_file("/team/docs/a.txt", b"alpha file", WriteOptions::default())
        .await
        .unwrap();
    a.fs()
        .write_file(
            "/team/docs/spec.txt",
            b"spec from A",
            WriteOptions::default(),
        )
        .await
        .unwrap();

    // Wait briefly so B's overlapping edits deterministically carry higher wall_ms / HLC.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    // Offline edits on Node B.
    b.db()
        .execute(
            "UPDATE tasks SET status = ?1 WHERE id = 't-disjoint'",
            vec![SqlValue::from("done")],
        )
        .await
        .unwrap();
    b.db()
        .execute(
            "UPDATE tasks SET status = ?1, payload = ?2 WHERE id = 't-overlap'",
            vec![SqlValue::from("status-B"), SqlValue::from(vec![0xBBu8, 2])],
        )
        .await
        .unwrap();
    b.db()
        .execute(
            "UPDATE tasks SET title = 'Updated after delete' WHERE id = 't-del-vs-upd'",
            vec![],
        )
        .await
        .unwrap();
    b.db()
        .execute(
            "INSERT INTO tasks (id, title, status, payload) VALUES ('only-b', 'From B', 'new', X'0B')",
            vec![],
        )
        .await
        .unwrap();
    b.fs()
        .write_file("/team/docs/b.txt", b"beta file", WriteOptions::default())
        .await
        .unwrap();
    b.fs()
        .write_file(
            "/team/docs/spec.txt",
            b"spec from B",
            WriteOptions::default(),
        )
        .await
        .unwrap();

    // Reconnect both nodes!
    store_a.set_offline(false);
    store_b.set_offline(false);

    if a_syncs_first {
        a.sync().await.unwrap();
        let rb = b.sync().await.unwrap();
        assert!(rb.merged_peer_nodes.contains(&"node-a".to_string()));
        let ra = a.sync().await.unwrap();
        assert!(ra.merged_peer_nodes.contains(&"node-b".to_string()));
    } else {
        b.sync().await.unwrap();
        let ra = a.sync().await.unwrap();
        assert!(ra.merged_peer_nodes.contains(&"node-b".to_string()));
        let rb = b.sync().await.unwrap();
        assert!(rb.merged_peer_nodes.contains(&"node-a".to_string()));
    }

    let snap_a = snapshot_vault(&a).await;
    let snap_b = snapshot_vault(&b).await;
    assert_eq!(
        snap_a, snap_b,
        "nodes must converge to identical logical state"
    );

    // Verify specific CRDT outcomes.
    assert!(snap_a.files.contains_key("/team/docs/a.txt"));
    assert!(snap_a.files.contains_key("/team/docs/b.txt"));
    assert_eq!(snap_a.files["/team/docs/spec.txt"], b"spec from B");

    let disjoint = snap_a.tasks.iter().find(|r| r.0 == "t-disjoint").unwrap();
    assert_eq!(disjoint.1, "Title from A");
    assert_eq!(disjoint.2, "done");

    let overlap = snap_a.tasks.iter().find(|r| r.0 == "t-overlap").unwrap();
    assert_eq!(overlap.2, "status-B");
    assert_eq!(overlap.3, vec![0xBBu8, 2]);

    // Delete tombstone prevents zombie resurrection from concurrent update.
    assert!(snap_a.tasks.iter().all(|r| r.0 != "t-del-vs-upd"));

    a.close();
    b.close();
    snap_a
}

#[tokio::test]
async fn m4_offline_concurrent_edits_converge_identically_in_any_order() {
    let order_ab = run_lww_scenario(true).await;
    let order_ba = run_lww_scenario(false).await;
    assert_eq!(
        order_ab, order_ba,
        "final converged state must be independent of sync order (A->B vs B->A)"
    );
}

#[tokio::test]
async fn m4_vfs_conflict_copy_policy_converges_in_any_order() {
    async fn run(a_first: bool) -> BTreeMap<String, Vec<u8>> {
        let raw = Arc::new(MemoryStore::new());
        let a = open_vault(
            VaultConfig::with_store(raw.clone())
                .sync_mode(SyncMode::MultiWriter)
                .vfs_conflict_policy(VfsConflictPolicy::ConflictCopy)
                .node_id("node-a"),
        )
        .await
        .unwrap();
        let b = open_vault(
            VaultConfig::with_store(raw.clone())
                .sync_mode(SyncMode::MultiWriter)
                .vfs_conflict_policy(VfsConflictPolicy::ConflictCopy)
                .node_id("node-b"),
        )
        .await
        .unwrap();

        a.fs()
            .write_file("/notes/plan.md", b"from A", WriteOptions::default())
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        b.fs()
            .write_file("/notes/plan.md", b"from B", WriteOptions::default())
            .await
            .unwrap();

        if a_first {
            a.sync().await.unwrap();
            b.sync().await.unwrap();
            a.sync().await.unwrap();
        } else {
            b.sync().await.unwrap();
            a.sync().await.unwrap();
            b.sync().await.unwrap();
        }

        let entries_a = a.fs().readdir("/notes").await.unwrap();
        let entries_b = b.fs().readdir("/notes").await.unwrap();
        assert_eq!(entries_a.len(), 2);
        assert_eq!(
            entries_a.iter().map(|e| &e.name).collect::<Vec<_>>(),
            entries_b.iter().map(|e| &e.name).collect::<Vec<_>>()
        );

        let mut map_a = BTreeMap::new();
        let mut map_b = BTreeMap::new();
        for e in entries_a {
            map_a.insert(e.path.clone(), a.fs().read_file(&e.path).await.unwrap());
            map_b.insert(e.path.clone(), b.fs().read_file(&e.path).await.unwrap());
        }
        assert_eq!(map_a, map_b);
        assert_eq!(map_a["/notes/plan.md"], b"from B");
        let conflict_entry = map_a
            .iter()
            .find(|(k, _)| k.contains(".conflict-"))
            .unwrap();
        assert!(conflict_entry.0.ends_with(".md"));
        assert_eq!(conflict_entry.1, b"from A");

        a.close();
        b.close();
        map_a
    }

    let ab = run(true).await;
    let ba = run(false).await;
    assert_eq!(ab, ba);
}

#[tokio::test]
async fn m4_composite_pk_deferred_table_and_gc() {
    let raw = Arc::new(MemoryStore::new());
    let a = open_vault(
        VaultConfig::with_store(raw.clone())
            .sync_mode(SyncMode::MultiWriter)
            .fs_chunk_size(64 * 1024)
            .node_id("node-alpha"),
    )
    .await
    .unwrap();
    let b = open_vault(
        VaultConfig::with_store(raw.clone())
            .sync_mode(SyncMode::MultiWriter)
            .fs_chunk_size(64 * 1024)
            .node_id("node-beta"),
    )
    .await
    .unwrap();

    let ddl = "CREATE TABLE scores (tenant TEXT NOT NULL, user_id INTEGER NOT NULL, pts INTEGER NOT NULL, PRIMARY KEY (tenant, user_id));";
    a.db().execute_batch(ddl).await.unwrap();
    a.db().enable_multi_writer_table("scores").await.unwrap();
    a.db()
        .execute(
            "INSERT INTO scores (tenant, user_id, pts) VALUES ('acme', 7, 100)",
            vec![],
        )
        .await
        .unwrap();

    // Multi-chunk file write + overwrite so older chunks become orphaned.
    let old_data = vec![0x11u8; 150_000];
    let new_data = vec![0x22u8; 10_000];
    a.fs()
        .write_file("/big.bin", &old_data, WriteOptions::default())
        .await
        .unwrap();
    a.fs()
        .write_file("/big.bin", &new_data, WriteOptions::default())
        .await
        .unwrap();
    a.sync().await.unwrap();

    // Verify canonical Mode B wire format keys exist.
    let chg_objs = raw.list("db/changes/node-alpha/").await.unwrap();
    assert_eq!(chg_objs.len(), 1);
    assert!(chg_objs[0].key.ends_with(".chg"));
    let manifest_objs = raw.list("manifests/nodes/").await.unwrap();
    assert_eq!(manifest_objs.len(), 1);
    assert_eq!(manifest_objs[0].key, "manifests/nodes/node-alpha.json");

    // Node B pulls BEFORE enabling `scores` -> ops buffer in `_bucklite_pending_ops`.
    b.sync().await.unwrap();
    assert_eq!(b.fs().read_file("/big.bin").await.unwrap(), new_data);

    b.db().execute_batch(ddl).await.unwrap();
    b.db().enable_multi_writer_table("scores").await.unwrap();
    let row = b
        .db()
        .query_one(
            "SELECT pts FROM scores WHERE tenant = 'acme' AND user_id = 7",
            vec![],
        )
        .await
        .unwrap()
        .expect("deferred composite-PK row must materialize when table is enabled");
    assert_eq!(row.values[0].as_i64(), Some(100));

    // GC in Mode B sweeps old orphaned chunks after grace period.
    for obj in raw.list("chunks/fs/").await.unwrap() {
        raw.set_last_modified_ms(&obj.key, 1);
    }
    let gc = a
        .compact_and_gc(GcOptions {
            grace_period_ms: 86_400_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!gc.compacted);
    assert_eq!(gc.live_chunks, 1);
    assert!(gc.deleted_chunks >= 1);
    assert_eq!(raw.list("chunks/fs/").await.unwrap().len(), 1);

    a.close();
    b.close();
}
