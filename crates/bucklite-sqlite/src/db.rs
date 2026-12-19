use crate::mode_b::{
    ModeBState, enable_multi_writer_table as mode_b_enable_table, fetch_remote_batches,
    finalize_local_push, init_mode_b_schema, merge_pulled_batches, mode_b_sync_result, push_mode_b,
    read_local_oplog, read_peer_watermarks, register_hlc_function,
};
use crate::pager::PagerState;
use crate::types::{
    CompactOptions, CompactResult, ExecuteResult, HydrationStatus, RestorePoint, RestoreResult,
    RestoreTarget, SqlRow, SqlValue, SyncResult,
};
use crate::vfs::{VFS_NAME, register_instance, unregister_instance};
use bucklite_core::{
    BucketFormat, BuckliteError, DurabilityMode, HydrationMode, Result, SyncMode, VfsConflictPolicy,
};
use bucklite_storage::{DiskCacheStore, ObjectStore};
use rusqlite::{Connection, OpenFlags, params_from_iter};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

type DbTask = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

enum WorkerMsg {
    Run(DbTask),
    Reopen { reply: oneshot::Sender<Result<()>> },
    Shutdown,
}

/// Configuration for opening a `SqliteDb`.
#[derive(Debug, Clone)]
pub struct SqliteDbConfig {
    pub format: BucketFormat,
    pub hydration: HydrationMode,
    pub durability: DurabilityMode,
    pub max_cache_bytes: usize,
    pub read_only: bool,
    pub writer_id: String,
    pub disk_cache: Option<Arc<DiskCacheStore>>,
    pub vfs_conflict_policy: VfsConflictPolicy,
}

/// High-level async SQLite handle backed by the custom `"bucklite"` `sqlite3_vfs`
/// and Mode A LTX hybrid pager (or experimental Mode B CRDT/HLC logical change-set sync).
pub struct SqliteDb {
    db_name: String,
    store: Arc<dyn ObjectStore>,
    pager: Arc<PagerState>,
    mode_b: Option<ModeBState>,
    durability: DurabilityMode,
    tx: mpsc::Sender<WorkerMsg>,
    worker: Option<JoinHandle<()>>,
    closed: AtomicBool,
}

impl std::fmt::Debug for SqliteDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteDb")
            .field("db_name", &self.db_name)
            .field("txid", &self.current_txid())
            .finish()
    }
}

fn next_db_name() -> String {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    format!("/bucklite/{id}.db")
}

fn open_connection(
    db_name: &str,
    page_size: u32,
    read_only: bool,
    is_fresh: bool,
) -> Result<Connection> {
    let flags = if read_only {
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
    };
    let conn = Connection::open_with_flags_and_vfs(db_name, flags, VFS_NAME)
        .map_err(|e| BuckliteError::sqlite(format!("failed to open SQLite DB: {e}")))?;
    if !read_only {
        if is_fresh {
            conn.execute_batch(&format!("PRAGMA page_size = {page_size};"))
                .map_err(|e| BuckliteError::sqlite(format!("failed to set page_size: {e}")))?;
        }
        conn.execute_batch("PRAGMA journal_mode = DELETE;\nPRAGMA foreign_keys = ON;\n")
            .map_err(|e| BuckliteError::sqlite(format!("failed to configure PRAGMAs: {e}")))?;
    }
    Ok(conn)
}

impl SqliteDb {
    /// Opens a Bucklite SQLite database over the provided `ObjectStore`.
    pub async fn open(store: Arc<dyn ObjectStore>, config: SqliteDbConfig) -> Result<Self> {
        let rt_handle = Handle::current();
        let is_multi_writer = config.format.sync_mode == SyncMode::MultiWriter;
        let mode_b = if is_multi_writer {
            Some(ModeBState::new(
                config.writer_id.clone(),
                config.vfs_conflict_policy,
            ))
        } else {
            None
        };

        let pager = Arc::new(PagerState::new(
            Arc::clone(&store),
            config.format.clone(),
            config.read_only,
            config.writer_id,
            config.max_cache_bytes,
            config.disk_cache,
            rt_handle,
        ));

        if !is_multi_writer {
            pager.bootstrap_from_remote().await?;
            match config.hydration {
                HydrationMode::Eager => pager.hydrate_eager().await?,
                HydrationMode::Background => pager.spawn_background_hydrator(),
                HydrationMode::OnDemand => {}
            }
        }

        let db_name = next_db_name();
        register_instance(&db_name, Arc::clone(&pager));

        let is_fresh = pager.db_file_size() == 0;
        let page_size = config.format.db_page_size;
        let read_only = config.read_only;
        let db_name_worker = db_name.clone();
        let mode_b_worker = mode_b.clone();
        let (init_tx, init_rx) = oneshot::channel();
        let (tx, rx) = mpsc::channel::<WorkerMsg>();

        let worker = std::thread::Builder::new()
            .name(format!("bucklite-sqlite-{}", db_name))
            .spawn(move || {
                let mut conn =
                    match open_connection(&db_name_worker, page_size, read_only, is_fresh) {
                        Ok(c) => {
                            if let Some(ref mb) = mode_b_worker
                                && let Err(e) = register_hlc_function(&c, mb)
                                    .and_then(|()| init_mode_b_schema(&c, mb))
                            {
                                let _ = init_tx.send(Err(e));
                                return;
                            }
                            let _ = init_tx.send(Ok(()));
                            Some(c)
                        }
                        Err(e) => {
                            let _ = init_tx.send(Err(e));
                            return;
                        }
                    };

                while let Ok(msg) = rx.recv() {
                    match msg {
                        WorkerMsg::Run(task) => {
                            if let Some(c) = conn.as_mut() {
                                task(c);
                            }
                        }
                        WorkerMsg::Reopen { reply } => {
                            conn.take();
                            let res = open_connection(&db_name_worker, page_size, read_only, false)
                                .and_then(|c| {
                                    if let Some(ref mb) = mode_b_worker {
                                        register_hlc_function(&c, mb)?;
                                    }
                                    Ok(c)
                                });
                            match res {
                                Ok(new_conn) => {
                                    conn = Some(new_conn);
                                    let _ = reply.send(Ok(()));
                                }
                                Err(e) => {
                                    let _ = reply.send(Err(e));
                                    break;
                                }
                            }
                        }
                        WorkerMsg::Shutdown => break,
                    }
                }
                drop(conn);
            })
            .map_err(|e| BuckliteError::internal(format!("failed to spawn SQLite thread: {e}")))?;

        match init_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                let _ = worker.join();
                unregister_instance(&db_name);
                return Err(e);
            }
            Err(_) => {
                let _ = worker.join();
                unregister_instance(&db_name);
                return Err(BuckliteError::internal("SQLite worker exited during open"));
            }
        }

        Ok(Self {
            db_name,
            store,
            pager,
            mode_b,
            durability: config.durability,
            tx,
            worker: Some(worker),
            closed: AtomicBool::new(false),
        })
    }

    pub fn format(&self) -> &BucketFormat {
        self.pager.format()
    }

    pub fn durability(&self) -> DurabilityMode {
        self.durability
    }

    pub fn read_only(&self) -> bool {
        self.pager.read_only()
    }

    pub fn current_txid(&self) -> u64 {
        self.pager.current_txid()
    }

    pub fn hydration_status(&self) -> HydrationStatus {
        self.pager.hydration_status()
    }

    pub async fn wait_for_hydration(&self) {
        self.pager.wait_for_hydration().await;
    }

    /// Runs a synchronous closure with exclusive access to the underlying `rusqlite::Connection`.
    pub async fn with_connection<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        if self.closed.load(Ordering::Acquire) {
            return Err(BuckliteError::internal("SQLite database is closed"));
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        let msg = WorkerMsg::Run(Box::new(move |conn| {
            let _ = reply_tx.send(f(conn));
        }));
        self.tx
            .send(msg)
            .map_err(|_| BuckliteError::internal("SQLite worker thread terminated"))?;
        reply_rx
            .await
            .map_err(|_| BuckliteError::internal("SQLite worker dropped response"))?
    }

    /// Runs a closure inside an atomic SQLite transaction (rolls back on `Err`).
    pub async fn with_transaction<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&rusqlite::Transaction<'_>) -> Result<T> + Send + 'static,
    {
        if self.read_only() {
            return Err(BuckliteError::read_only(
                "cannot run write transaction on read-only vault",
            ));
        }
        let val = self
            .with_connection(move |conn| {
                let tx = conn
                    .transaction()
                    .map_err(|e| BuckliteError::sqlite(format!("BEGIN failed: {e}")))?;
                let val = f(&tx)?;
                tx.commit()
                    .map_err(|e| BuckliteError::sqlite(format!("COMMIT failed: {e}")))?;
                Ok(val)
            })
            .await?;
        self.maybe_sync_on_commit().await?;
        Ok(val)
    }

    /// Executes a DDL/DML SQL statement with positional parameters.
    pub async fn execute(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
    ) -> Result<ExecuteResult> {
        let sql = sql.into();
        let read_only = self.read_only();
        let res = self
            .with_connection(move |conn| {
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| BuckliteError::sqlite(format!("prepare failed: {e}")))?;
                if read_only && !stmt.readonly() {
                    return Err(BuckliteError::read_only(
                        "cannot execute write SQL on read-only vault",
                    ));
                }
                let rows_affected = stmt
                    .execute(params_from_iter(params.iter()))
                    .map_err(|e| BuckliteError::sqlite(format!("execute failed: {e}")))?
                    as u64;
                let last_insert_rowid = conn.last_insert_rowid();
                Ok(ExecuteResult {
                    rows_affected,
                    last_insert_rowid,
                })
            })
            .await?;
        self.maybe_sync_on_commit().await?;
        Ok(res)
    }

    /// Executes a SQL batch script (e.g., `CREATE TABLE ...; CREATE INDEX ...;`).
    pub async fn execute_batch(&self, sql: impl Into<String>) -> Result<()> {
        if self.read_only() {
            return Err(BuckliteError::read_only(
                "cannot execute DDL batch on read-only vault",
            ));
        }
        let sql = sql.into();
        self.with_connection(move |conn| {
            conn.execute_batch(&sql)
                .map_err(|e| BuckliteError::sqlite(format!("execute_batch failed: {e}")))
        })
        .await?;
        self.maybe_sync_on_commit().await
    }

    async fn maybe_sync_on_commit(&self) -> Result<()> {
        if self.durability != DurabilityMode::SyncOnCommit || self.read_only() {
            return Ok(());
        }
        let in_autocommit = self
            .with_connection(|conn| Ok(conn.is_autocommit()))
            .await?;
        if !in_autocommit {
            return Ok(());
        }
        if self.mode_b.is_some() {
            let has_pending = self
                .with_connection(|conn| read_local_oplog(conn).map(|b| b.is_some()))
                .await?;
            if has_pending {
                self.sync().await?;
            }
        } else if self.pager.has_dirty_pages() {
            self.sync().await?;
        }
        Ok(())
    }

    /// Executes a `SELECT` query and returns all rows.
    pub async fn query(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
    ) -> Result<Vec<SqlRow>> {
        let sql = sql.into();
        self.with_connection(move |conn| {
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|e| BuckliteError::sqlite(format!("prepare failed: {e}")))?;
            let columns: Vec<String> = stmt.column_names().map(str::to_string).collect();
            let col_count = columns.len();
            let mut rows = stmt
                .query(params_from_iter(params.iter()))
                .map_err(|e| BuckliteError::sqlite(format!("query failed: {e}")))?;
            let mut out = Vec::new();
            while let Some(row) = rows
                .next()
                .map_err(|e| BuckliteError::sqlite(format!("row fetch failed: {e}")))?
            {
                let mut values = Vec::with_capacity(col_count);
                for i in 0..col_count {
                    let val_ref = row.get_ref(i).map_err(|e| {
                        BuckliteError::sqlite(format!("column {i} read failed: {e}"))
                    })?;
                    values.push(SqlValue::from(val_ref));
                }
                out.push(SqlRow {
                    columns: columns.clone(),
                    values,
                });
            }
            Ok(out)
        })
        .await
    }

    /// Executes a `SELECT` query and returns the first row, or `None`.
    pub async fn query_one(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
    ) -> Result<Option<SqlRow>> {
        let mut rows = self.query(sql, params).await?;
        Ok(if rows.is_empty() {
            None
        } else {
            Some(rows.swap_remove(0))
        })
    }

    /// Installs Mode B HLC change-tracking triggers on a user table.
    pub async fn enable_multi_writer_table(&self, table_name: &str) -> Result<()> {
        let Some(mb) = self.mode_b.clone() else {
            return Err(BuckliteError::invalid_input(
                "enable_multi_writer_table requires sync_mode = multi_writer",
            ));
        };
        if self.read_only() {
            return Err(BuckliteError::read_only(
                "cannot enable multi-writer table on read-only vault",
            ));
        }
        let table = table_name.to_string();
        self.with_connection(move |conn| mode_b_enable_table(conn, &mb, &table))
            .await
    }

    /// Synchronizes local changes with object storage (Mode A LTX or Mode B CRDT/HLC).
    pub async fn sync(&self) -> Result<SyncResult> {
        if let Some(mb) = self.mode_b.clone() {
            return self.sync_mode_b(mb).await;
        }
        let res = self.pager.sync_mode_a().await?;
        if res.pulled_tx_count > 0 {
            self.reopen_connection().await?;
        }
        Ok(res)
    }

    async fn sync_mode_b(&self, mb: ModeBState) -> Result<SyncResult> {
        let mut pushed = 0u64;
        let mut current_seq = 0u64;

        // 1. Push local oplog batch (if writable and non-empty).
        if !self.read_only() {
            let pending = self.with_connection(|conn| read_local_oplog(conn)).await?;
            let compression = self.pager.format().compression;
            if let Some((ids, new_seq, etag)) =
                push_mode_b(&self.store, compression, &mb, pending).await?
            {
                let mb_fin = mb.clone();
                let etag_fin = etag.clone();
                self.with_connection(move |conn| {
                    finalize_local_push(conn, &mb_fin, &ids, new_seq, &etag_fin)
                })
                .await?;
                pushed = 1;
                current_seq = new_seq as u64;
            }
        }

        // 2. Pull unseen peer change batches and merge deterministically.
        let watermarks = self
            .with_connection(|conn| read_peer_watermarks(conn))
            .await?;
        let batches = fetch_remote_batches(&self.store, &mb.node_id, &watermarks).await?;
        let mb_merge = mb.clone();
        let (pulled, merged_peers) = self
            .with_connection(move |conn| merge_pulled_batches(conn, &mb_merge, batches))
            .await?;

        if current_seq == 0 {
            current_seq = self
                .with_connection(|conn| {
                    conn.query_row(
                        "SELECT value FROM _bucklite_sync_state WHERE key = 'local_seq'",
                        [],
                        |r| r.get::<_, String>(0),
                    )
                    .map(|s| s.parse::<u64>().unwrap_or(0))
                    .map_err(|e| BuckliteError::sqlite(format!("local_seq read failed: {e}")))
                })
                .await
                .unwrap_or(0);
        }

        Ok(mode_b_sync_result(
            pushed,
            pulled,
            current_seq,
            merged_peers,
        ))
    }

    /// Compacts Mode A `snapshot + segments[]` into a single `.snap` and sweeps expired segments.
    /// In Mode B (`multi_writer`), this is currently a no-op returning `compacted = false`.
    pub async fn compact(&self, opts: CompactOptions) -> Result<CompactResult> {
        if self.mode_b.is_some() {
            return Ok(CompactResult {
                compacted: false,
                snapshot_txid: None,
                deleted_segments: 0,
            });
        }
        self.pager.compact(opts).await
    }

    /// Lists all reconstructable Mode A point-in-time restore points in the bucket.
    pub async fn list_restore_points(&self) -> Result<Vec<RestorePoint>> {
        if self.mode_b.is_some() {
            return Err(BuckliteError::invalid_input(
                "list_restore_points is supported only in single_writer mode",
            ));
        }
        self.pager.list_restore_points().await
    }

    /// Restores the Mode A database to a historical `txid` or timestamp (ms) by writing
    /// a new forward snapshot and CAS-updating `manifests/head.json`, then reopening SQLite.
    pub async fn restore(&self, target: RestoreTarget) -> Result<RestoreResult> {
        if self.mode_b.is_some() {
            return Err(BuckliteError::invalid_input(
                "restore is supported only in single_writer mode",
            ));
        }
        let res = self.pager.restore(target).await?;
        self.reopen_connection().await?;
        Ok(res)
    }

    async fn reopen_connection(&self) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WorkerMsg::Reopen { reply: reply_tx })
            .map_err(|_| BuckliteError::internal("SQLite worker thread terminated"))?;
        reply_rx
            .await
            .map_err(|_| BuckliteError::internal("SQLite worker dropped reopen response"))?
    }

    /// Stops background hydration, closes the SQLite connection, and unregisters the VFS instance.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.pager.cancel_hydration();
        let _ = self.tx.send(WorkerMsg::Shutdown);
    }
}

impl Drop for SqliteDb {
    fn drop(&mut self) {
        self.close();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        unregister_instance(&self.db_name);
    }
}
