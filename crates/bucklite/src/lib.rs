//! Bucklite: S3/R2-backed App-Level VFS and chunked SQLite sync engine.

#![forbid(unsafe_code)]

pub use bucklite_core::{
    BucketFormat, BuckliteError, Compression, DEFAULT_DB_BLOCK_PAGES, DEFAULT_DB_PAGE_SIZE,
    DEFAULT_FS_CHUNK_SIZE, DurabilityMode, EncryptionAlgorithm, EncryptionConfig, EncryptionKey,
    ErrorCode, HydrationMode, ROOT_NODE_ID, Result, SPEC_VERSION, SyncMode, VfsConflictPolicy,
};
pub use bucklite_fs::{
    ChunkGcOptions, ChunkGcResult, FileKind, FileStat, Vfs, VfsReadStream, VfsWriteStream,
    WriteOptions,
};
pub use bucklite_sqlite::{
    CompactOptions, CompactResult, ExecuteResult, HydrationStatus, RestorePoint, RestoreResult,
    RestoreTarget, SqlRow, SqlValue, SqliteDb, SyncResult,
};
pub use bucklite_storage::{
    DiskCacheStore, EncryptedStore, LocalDirStore, MemoryStore, MetricsSnapshot, MetricsStore,
    ObjectStore, PrefixedStore, S3Config, S3Credentials, S3Store, parse_file_uri,
};

use bucklite_core::keys::format_key;
use bucklite_core::new_uuid_v7;
use bucklite_sqlite::SqliteDbConfig;
use bytes::Bytes;
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle;

/// Default local cache budget (512 MiB).
pub const DEFAULT_MAX_CACHE_BYTES: usize = 512 * 1024 * 1024;

enum BucketTarget {
    S3Uri(String),
    LocalDir(PathBuf),
    Store {
        store: Arc<dyn ObjectStore>,
        prefix: String,
    },
}

/// Configuration builder for opening a Bucklite [`Vault`].
pub struct VaultConfig {
    target: BucketTarget,
    endpoint: Option<String>,
    region: Option<String>,
    credentials: Option<S3Credentials>,
    sync_mode: SyncMode,
    hydration: HydrationMode,
    durability: DurabilityMode,
    encryption_key: Option<EncryptionKey>,
    encryption_key_id: Option<String>,
    local_cache_dir: Option<PathBuf>,
    max_cache_bytes: usize,
    read_only: bool,
    node_id: Option<String>,
    fs_chunk_size: u32,
    db_page_size: u32,
    db_block_pages: u32,
    compression: Compression,
    compaction_threshold: usize,
    vfs_conflict_policy: VfsConflictPolicy,
    auto_sync_interval_ms: Option<u64>,
}

impl VaultConfig {
    /// Creates a configuration targeting an `s3://bucket[/prefix]` URI.
    pub fn s3(uri: impl Into<String>) -> Self {
        Self::new(BucketTarget::S3Uri(uri.into()))
    }

    /// Creates a configuration targeting a plain local directory for self-hosting without S3.
    pub fn local_dir(path: impl Into<PathBuf>) -> Self {
        Self::new(BucketTarget::LocalDir(path.into()))
    }

    /// Creates a configuration from an `s3://bucket[/prefix]` or `file:///path` URI.
    pub fn from_uri(uri: impl Into<String>) -> Result<Self> {
        let uri = uri.into();
        if uri.starts_with("file://") {
            let path = parse_file_uri(&uri)?;
            Ok(Self::local_dir(path))
        } else if uri.starts_with("s3://") {
            Ok(Self::s3(uri))
        } else {
            Err(BuckliteError::invalid_input(format!(
                "unsupported vault URI scheme (expected s3:// or file://): {uri}"
            )))
        }
    }

    /// Creates a configuration backed by a custom [`ObjectStore`] (e.g., `MemoryStore`).
    pub fn with_store(store: Arc<dyn ObjectStore>) -> Self {
        Self::new(BucketTarget::Store {
            store,
            prefix: String::new(),
        })
    }

    /// Creates a configuration backed by a custom [`ObjectStore`] scoped to `prefix`.
    pub fn with_store_prefix(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> Self {
        Self::new(BucketTarget::Store {
            store,
            prefix: prefix.into(),
        })
    }

    fn new(target: BucketTarget) -> Self {
        let def = BucketFormat::default();
        Self {
            target,
            endpoint: None,
            region: Some("auto".to_string()),
            credentials: None,
            sync_mode: def.sync_mode,
            hydration: HydrationMode::Background,
            durability: DurabilityMode::default(),
            encryption_key: None,
            encryption_key_id: None,
            local_cache_dir: None,
            max_cache_bytes: DEFAULT_MAX_CACHE_BYTES,
            read_only: false,
            node_id: None,
            fs_chunk_size: def.fs_chunk_size,
            db_page_size: def.db_page_size,
            db_block_pages: def.db_block_pages,
            compression: def.compression,
            compaction_threshold: 32,
            vfs_conflict_policy: VfsConflictPolicy::default(),
            auto_sync_interval_ms: None,
        }
    }

    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    pub fn credentials(mut self, creds: S3Credentials) -> Self {
        self.credentials = Some(creds);
        self
    }

    pub fn sync_mode(mut self, mode: SyncMode) -> Self {
        self.sync_mode = mode;
        self
    }

    pub fn hydration(mut self, hydration: HydrationMode) -> Self {
        self.hydration = hydration;
        self
    }

    /// Sets write durability mode (`manual` by default, or `sync_on_commit`).
    pub fn durability(mut self, durability: DurabilityMode) -> Self {
        self.durability = durability;
        self
    }

    /// Enables client-side `BKE1` AES-256-GCM encryption at rest using the given 32-byte key.
    pub fn encryption_key(mut self, key: EncryptionKey) -> Self {
        self.encryption_key = Some(key);
        self
    }

    /// Optional non-secret key identifier recorded in plaintext `format.json`.
    pub fn encryption_key_id(mut self, id: impl Into<String>) -> Self {
        self.encryption_key_id = Some(id.into());
        self
    }

    pub fn local_cache_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.local_cache_dir = Some(dir.into());
        self
    }

    pub fn max_cache_bytes(mut self, bytes: usize) -> Self {
        self.max_cache_bytes = bytes;
        self
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn node_id(mut self, id: impl Into<String>) -> Self {
        self.node_id = Some(id.into());
        self
    }

    pub fn fs_chunk_size(mut self, bytes: u32) -> Self {
        self.fs_chunk_size = bytes;
        self
    }

    pub fn db_page_size(mut self, bytes: u32) -> Self {
        self.db_page_size = bytes;
        self
    }

    pub fn db_block_pages(mut self, pages: u32) -> Self {
        self.db_block_pages = pages;
        self
    }

    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    pub fn compaction_threshold(mut self, threshold: usize) -> Self {
        self.compaction_threshold = threshold;
        self
    }

    pub fn vfs_conflict_policy(mut self, policy: VfsConflictPolicy) -> Self {
        self.vfs_conflict_policy = policy;
        self
    }

    /// Enables periodic background synchronization at the given interval in milliseconds.
    pub fn auto_sync_interval_ms(mut self, ms: u64) -> Self {
        self.auto_sync_interval_ms = Some(ms);
        self
    }
}

/// Combined options for [`Vault::compact_and_gc`].
#[derive(Debug, Clone, Copy)]
pub struct GcOptions {
    pub compaction_threshold: Option<usize>,
    pub force_compaction: bool,
    pub retention_window_ms: u64,
    pub grace_period_ms: u64,
    pub write_audit_log: bool,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            compaction_threshold: None,
            force_compaction: false,
            retention_window_ms: 86_400_000,
            grace_period_ms: 86_400_000,
            write_audit_log: false,
        }
    }
}

/// Combined result of [`Vault::compact_and_gc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcResult {
    pub compacted: bool,
    pub snapshot_txid: Option<u64>,
    pub deleted_segments: u64,
    pub scanned_chunks: u64,
    pub live_chunks: u64,
    pub deleted_chunks: u64,
    pub reclaimed_bytes: u64,
}

/// Unified Bucklite handle combining the App-Level VFS (`fs()`) and synced SQLite DB (`db()`).
#[derive(Debug)]
pub struct Vault {
    format: BucketFormat,
    db: Arc<SqliteDb>,
    fs: Arc<Vfs>,
    compaction_threshold: usize,
    auto_sync_stop: Arc<AtomicBool>,
    auto_sync_task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Vault {
    fn drop(&mut self) {
        self.stop_auto_sync();
    }
}

impl Vault {
    pub fn fs(&self) -> &Vfs {
        &self.fs
    }

    pub fn db(&self) -> &SqliteDb {
        &self.db
    }

    pub fn format(&self) -> &BucketFormat {
        &self.format
    }

    pub fn durability(&self) -> DurabilityMode {
        self.db.durability()
    }

    /// Lists all reconstructable Mode A point-in-time restore points in the bucket.
    pub async fn list_restore_points(&self) -> Result<Vec<RestorePoint>> {
        self.db.list_restore_points().await
    }

    /// Restores the Mode A database (and its VFS metadata tables) to a historical
    /// `txid` or timestamp (ms) by writing a new forward snapshot and CAS-updating
    /// `manifests/head.json`.
    pub async fn restore(&self, target: RestoreTarget) -> Result<RestoreResult> {
        self.db.restore(target).await
    }

    pub fn hydration_status(&self) -> HydrationStatus {
        self.db.hydration_status()
    }

    pub async fn wait_for_hydration(&self) {
        self.db.wait_for_hydration().await;
    }

    pub async fn sync(&self) -> Result<SyncResult> {
        if self.format.sync_mode == SyncMode::MultiWriter {
            // Upload-before-commit invariant: flush any chunks queued offline before pushing .chg.
            self.fs.flush_pending_chunks().await?;
        }
        self.db.sync().await
    }

    /// Runs Mode A LTX compaction followed by mark-and-sweep VFS chunk GC.
    pub async fn compact_and_gc(&self, opts: GcOptions) -> Result<GcResult> {
        let compact = self
            .db
            .compact(CompactOptions {
                threshold: opts
                    .compaction_threshold
                    .unwrap_or(self.compaction_threshold)
                    .max(1),
                force: opts.force_compaction,
                retention_window_ms: opts.retention_window_ms,
            })
            .await?;

        let chunk_gc = self
            .fs
            .gc_chunks(ChunkGcOptions {
                grace_period_ms: opts.grace_period_ms,
                write_audit_log: opts.write_audit_log,
            })
            .await?;

        Ok(GcResult {
            compacted: compact.compacted,
            snapshot_txid: compact.snapshot_txid,
            deleted_segments: compact.deleted_segments,
            scanned_chunks: chunk_gc.scanned_chunks,
            live_chunks: chunk_gc.live_chunks,
            deleted_chunks: chunk_gc.deleted_chunks,
            reclaimed_bytes: chunk_gc.reclaimed_bytes,
        })
    }

    fn stop_auto_sync(&self) {
        self.auto_sync_stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.auto_sync_task.lock().take() {
            handle.abort();
        }
    }

    pub fn close(&self) {
        self.stop_auto_sync();
        self.db.close();
    }
}

/// Opens (or initializes if empty) a Bucklite vault.
pub async fn open_vault(config: VaultConfig) -> Result<Vault> {
    let raw_store: Arc<dyn ObjectStore> = match config.target {
        BucketTarget::S3Uri(uri) if uri.starts_with("file://") => {
            let path = parse_file_uri(&uri)?;
            Arc::new(LocalDirStore::open(path)?)
        }
        BucketTarget::S3Uri(uri) => {
            let mut s3_cfg = S3Config::from_uri(&uri)?;
            if let Some(ep) = config.endpoint {
                s3_cfg.endpoint = Some(ep);
            }
            if let Some(reg) = config.region {
                s3_cfg.region = Some(reg);
            }
            s3_cfg.credentials = config.credentials;
            let raw: Arc<dyn ObjectStore> = Arc::new(S3Store::new(&s3_cfg)?);
            if s3_cfg.prefix.is_empty() {
                raw
            } else {
                Arc::new(PrefixedStore::new(raw, &s3_cfg.prefix))
            }
        }
        BucketTarget::LocalDir(path) => Arc::new(LocalDirStore::open(path)?),
        BucketTarget::Store { store, prefix } => {
            if prefix.is_empty() {
                store
            } else {
                Arc::new(PrefixedStore::new(store, &prefix))
            }
        }
    };

    let encryption = config.encryption_key.as_ref().map(|_| EncryptionConfig {
        algorithm: EncryptionAlgorithm::Aes256GcmBke1,
        key_id: config.encryption_key_id.clone(),
    });

    let desired_format = BucketFormat {
        spec_version: SPEC_VERSION,
        hash_algo: bucklite_core::HASH_ALGO_BLAKE3.to_string(),
        fs_chunk_size: config.fs_chunk_size,
        db_page_size: config.db_page_size,
        db_block_pages: config.db_block_pages,
        compression: config.compression,
        sync_mode: config.sync_mode,
        encryption,
    };
    desired_format.validate()?;

    // Read/write plaintext format.json on the raw store BEFORE wrapping with EncryptedStore
    // so clients can detect encryption settings and fail clearly on missing/mismatched keys.
    let format = ensure_or_validate_format(&raw_store, &desired_format, config.read_only).await?;

    let store: Arc<dyn ObjectStore> = match (&format.encryption, &config.encryption_key) {
        (Some(enc), Some(key)) => {
            if enc.algorithm != EncryptionAlgorithm::Aes256GcmBke1 {
                return Err(BuckliteError::unsupported_version(format!(
                    "unsupported encryption algorithm {:?}",
                    enc.algorithm
                )));
            }
            Arc::new(EncryptedStore::new(raw_store, key.clone()))
        }
        (Some(_), None) => {
            return Err(BuckliteError::invalid_input(
                "bucket is encrypted (AES-256-GCM BKE1); an encryption key is required",
            ));
        }
        (None, Some(_)) => {
            return Err(BuckliteError::invalid_input(
                "bucket is not encrypted; omit encryption_key when opening it",
            ));
        }
        (None, None) => raw_store,
    };

    let disk_cache = match config.local_cache_dir {
        Some(dir) => {
            let cache = match &config.encryption_key {
                Some(key) => {
                    DiskCacheStore::open_encrypted(dir, config.max_cache_bytes, key.clone())?
                }
                None => DiskCacheStore::open(dir, config.max_cache_bytes)?,
            };
            Some(Arc::new(cache))
        }
        None => None,
    };

    let writer_id = config.node_id.unwrap_or_else(new_uuid_v7);
    let db = Arc::new(
        SqliteDb::open(
            Arc::clone(&store),
            SqliteDbConfig {
                format: format.clone(),
                hydration: config.hydration,
                durability: config.durability,
                max_cache_bytes: config.max_cache_bytes / 2,
                read_only: config.read_only,
                writer_id,
                disk_cache: disk_cache.clone(),
                vfs_conflict_policy: config.vfs_conflict_policy,
            },
        )
        .await?,
    );

    let fs = Arc::new(Vfs::new(
        Arc::clone(&db),
        Arc::clone(&store),
        format.clone(),
        disk_cache,
        config.max_cache_bytes / 2,
    ));

    if !config.read_only {
        fs.init_schema().await?;
    }

    let auto_sync_stop = Arc::new(AtomicBool::new(false));
    let auto_sync_handle = match config.auto_sync_interval_ms {
        Some(ms) if ms > 0 && !config.read_only => {
            let stop = Arc::clone(&auto_sync_stop);
            let db_clone = Arc::clone(&db);
            let fs_clone = Arc::clone(&fs);
            let is_multi_writer = format.sync_mode == SyncMode::MultiWriter;
            let interval = Duration::from_millis(ms);
            Some(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if is_multi_writer && let Err(e) = fs_clone.flush_pending_chunks().await {
                        tracing::warn!("auto-sync flush_pending_chunks failed: {e}");
                        continue;
                    }
                    if let Err(e) = db_clone.sync().await {
                        tracing::warn!("auto-sync failed: {e}");
                    }
                }
            }))
        }
        _ => None,
    };

    Ok(Vault {
        format,
        db,
        fs,
        compaction_threshold: config.compaction_threshold,
        auto_sync_stop,
        auto_sync_task: Mutex::new(auto_sync_handle),
    })
}

async fn ensure_or_validate_format(
    store: &Arc<dyn ObjectStore>,
    desired: &BucketFormat,
    read_only: bool,
) -> Result<BucketFormat> {
    let key = format_key("");
    match store.get(&key).await {
        Ok(out) => {
            let existing: BucketFormat = serde_json::from_slice(&out.data)
                .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid format.json: {e}")))?;
            existing.validate()?;
            if existing.sync_mode != desired.sync_mode {
                return Err(BuckliteError::invalid_input(format!(
                    "bucket sync_mode {:?} does not match requested {:?}",
                    existing.sync_mode, desired.sync_mode
                )));
            }
            Ok(existing)
        }
        Err(BuckliteError::NotFound { .. }) => {
            if read_only {
                return Err(BuckliteError::not_found(
                    "bucket is not initialized (missing format.json) and vault is read-only",
                ));
            }
            let payload = serde_json::to_vec_pretty(desired)
                .map_err(|e| BuckliteError::internal(format!("format serialize failed: {e}")))?;
            match store.put_if_not_exists(&key, Bytes::from(payload)).await {
                Ok(_) => Ok(desired.clone()),
                Err(BuckliteError::AlreadyExists { .. }) => {
                    // Concurrent initializer won the race: re-read and validate.
                    let out = store.get(&key).await?;
                    let existing: BucketFormat =
                        serde_json::from_slice(&out.data).map_err(|e| {
                            BuckliteError::corrupt_chunk(format!("invalid format.json: {e}"))
                        })?;
                    existing.validate()?;
                    Ok(existing)
                }
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e),
    }
}
