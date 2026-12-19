use bucklite::{
    BuckliteError, Compression, DurabilityMode, EncryptionAlgorithm, EncryptionKey, ErrorCode,
    GcOptions, HydrationMode, MemoryStore, ObjectStore, RestoreTarget, S3Credentials, SqlValue,
    SyncMode, Vault, VaultConfig, VfsConflictPolicy, VfsReadStream, VfsWriteStream, WriteOptions,
    open_vault,
};
use futures::StreamExt;
use napi::bindgen_prelude::{Buffer, Error as NapiError, Result, Status};
use napi_derive::napi;
use parking_lot::Mutex;
use serde_json::{Map, Value as JsonValue};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

const BLOB_TAG: &str = "$bucklite_blob_b64";

fn memory_registry() -> &'static Mutex<HashMap<String, Arc<MemoryStore>>> {
    static REG: OnceLock<Mutex<HashMap<String, Arc<MemoryStore>>>> = OnceLock::new();
    REG.get_or_init(|| Mutex::new(HashMap::new()))
}

fn get_or_create_memory_store(name: &str) -> Arc<MemoryStore> {
    let mut reg = memory_registry().lock();
    Arc::clone(
        reg.entry(name.to_string())
            .or_insert_with(|| Arc::new(MemoryStore::new())),
    )
}

fn to_napi_err(err: BuckliteError) -> NapiError {
    NapiError::new(
        Status::GenericFailure,
        format!("[{}] {}", err.code().as_str(), err),
    )
}

fn invalid_arg(msg: impl Into<String>) -> NapiError {
    NapiError::new(
        Status::InvalidArg,
        format!("[{}] {}", ErrorCode::InvalidInput.as_str(), msg.into()),
    )
}

fn parse_sync_mode(s: Option<&str>) -> Result<SyncMode> {
    match s.unwrap_or("single_writer") {
        "single_writer" => Ok(SyncMode::SingleWriter),
        "multi_writer" => Ok(SyncMode::MultiWriter),
        other => Err(invalid_arg(format!("invalid syncMode: {other:?}"))),
    }
}

fn parse_durability(s: Option<&str>) -> Result<DurabilityMode> {
    match s.unwrap_or("manual") {
        "manual" => Ok(DurabilityMode::Manual),
        "sync_on_commit" => Ok(DurabilityMode::SyncOnCommit),
        other => Err(invalid_arg(format!(
            "invalid durability: {other:?} (expected 'manual' or 'sync_on_commit')"
        ))),
    }
}

fn parse_hydration(s: Option<&str>) -> Result<HydrationMode> {
    match s.unwrap_or("background") {
        "eager" => Ok(HydrationMode::Eager),
        "background" => Ok(HydrationMode::Background),
        "on_demand" => Ok(HydrationMode::OnDemand),
        other => Err(invalid_arg(format!("invalid hydration mode: {other:?}"))),
    }
}

fn parse_vfs_conflict_policy(s: Option<&str>) -> Result<VfsConflictPolicy> {
    match s.unwrap_or("lww") {
        "lww" => Ok(VfsConflictPolicy::Lww),
        "conflict_copy" => Ok(VfsConflictPolicy::ConflictCopy),
        other => Err(invalid_arg(format!(
            "invalid vfsConflictPolicy: {other:?}"
        ))),
    }
}

fn parse_compression(s: Option<&str>) -> Result<Compression> {
    match s.unwrap_or("zstd") {
        "zstd" => Ok(Compression::Zstd),
        "none" => Ok(Compression::None),
        other => Err(invalid_arg(format!("invalid compression: {other:?}"))),
    }
}

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn b64_val(b: u8) -> Option<u32> {
    match b {
        b'A'..=b'Z' => Some((b - b'A') as u32),
        b'a'..=b'z' => Some((b - b'a' + 26) as u32),
        b'0'..=b'9' => Some((b - b'0' + 52) as u32),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn b64_decode(input: &str) -> Result<Vec<u8>> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err(invalid_arg("invalid base64 length"));
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let v0 = b64_val(chunk[0]).ok_or_else(|| invalid_arg("invalid base64 char"))?;
        let v1 = b64_val(chunk[1]).ok_or_else(|| invalid_arg("invalid base64 char"))?;
        let v2 = if chunk[2] == b'=' {
            None
        } else {
            Some(b64_val(chunk[2]).ok_or_else(|| invalid_arg("invalid base64 char"))?)
        };
        let v3 = if chunk[3] == b'=' {
            None
        } else {
            Some(b64_val(chunk[3]).ok_or_else(|| invalid_arg("invalid base64 char"))?)
        };
        let n = (v0 << 18) | (v1 << 12) | (v2.unwrap_or(0) << 6) | v3.unwrap_or(0);
        out.push(((n >> 16) & 0xff) as u8);
        if v2.is_some() {
            out.push(((n >> 8) & 0xff) as u8);
        }
        if v3.is_some() {
            out.push((n & 0xff) as u8);
        }
    }
    Ok(out)
}

fn json_to_sql_value(val: JsonValue) -> Result<SqlValue> {
    match val {
        JsonValue::Null => Ok(SqlValue::Null),
        JsonValue::Bool(b) => Ok(SqlValue::Integer(if b { 1 } else { 0 })),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(SqlValue::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Ok(SqlValue::Real(f))
            } else {
                Err(invalid_arg(format!("unsupported SQL number: {n}")))
            }
        }
        JsonValue::String(s) => Ok(SqlValue::Text(s)),
        JsonValue::Object(map) => {
            if map.len() == 1
                && let Some(JsonValue::String(b64)) = map.get(BLOB_TAG)
            {
                return Ok(SqlValue::Blob(b64_decode(b64)?));
            }
            Ok(SqlValue::Text(
                serde_json::to_string(&map).map_err(|e| invalid_arg(e.to_string()))?,
            ))
        }
        JsonValue::Array(arr) => Ok(SqlValue::Text(
            serde_json::to_string(&arr).map_err(|e| invalid_arg(e.to_string()))?,
        )),
    }
}

fn sql_value_to_json(val: SqlValue) -> JsonValue {
    match val {
        SqlValue::Null => JsonValue::Null,
        SqlValue::Integer(i) => JsonValue::from(i),
        SqlValue::Real(r) => JsonValue::from(r),
        SqlValue::Text(s) => JsonValue::String(s),
        SqlValue::Blob(b) => {
            let mut map = Map::new();
            map.insert(BLOB_TAG.to_string(), JsonValue::String(b64_encode(&b)));
            JsonValue::Object(map)
        }
    }
}

fn parse_params_json(params_json: Option<String>) -> Result<Vec<SqlValue>> {
    let Some(raw) = params_json else {
        return Ok(Vec::new());
    };
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let parsed: Vec<JsonValue> =
        serde_json::from_str(&raw).map_err(|e| invalid_arg(format!("invalid params JSON: {e}")))?;
    parsed.into_iter().map(json_to_sql_value).collect()
}

fn row_to_json(row: bucklite::SqlRow) -> JsonValue {
    let mut map = Map::with_capacity(row.columns.len());
    for (col, val) in row.columns.into_iter().zip(row.values.into_iter()) {
        map.insert(col, sql_value_to_json(val));
    }
    JsonValue::Object(map)
}

#[napi(object)]
pub struct NativeCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

#[napi(object)]
pub struct NativeVaultConfig {
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub credentials: Option<NativeCredentials>,
    pub sync_mode: Option<String>,
    pub hydration: Option<String>,
    pub durability: Option<String>,
    pub encryption_key: Option<String>,
    pub encryption_key_id: Option<String>,
    pub local_cache_dir: Option<String>,
    pub max_cache_bytes: Option<f64>,
    pub read_only: Option<bool>,
    pub node_id: Option<String>,
    pub fs_chunk_size: Option<u32>,
    pub db_page_size: Option<u32>,
    pub db_block_pages: Option<u32>,
    pub compression: Option<String>,
    pub compaction_threshold: Option<u32>,
    pub vfs_conflict_policy: Option<String>,
    pub auto_sync_interval_ms: Option<f64>,
}

#[napi(object)]
pub struct NativeWriteOptions {
    pub mime_type: Option<String>,
    pub meta_json: Option<String>,
    pub create_parents: Option<bool>,
}

impl NativeWriteOptions {
    fn into_core(self) -> Result<WriteOptions> {
        let meta = match self.meta_json {
            Some(s) if !s.is_empty() => Some(
                serde_json::from_str(&s)
                    .map_err(|e| invalid_arg(format!("invalid meta JSON: {e}")))?,
            ),
            _ => None,
        };
        Ok(WriteOptions {
            mime_type: self.mime_type,
            meta,
            create_parents: self.create_parents.unwrap_or(true),
        })
    }
}

#[napi(object)]
pub struct NativeFileStat {
    pub id: String,
    pub path: String,
    pub name: String,
    pub kind: String,
    pub size: f64,
    pub mime_type: Option<String>,
    pub meta_json: Option<String>,
    pub created_at: f64,
    pub updated_at: f64,
}

impl From<bucklite::FileStat> for NativeFileStat {
    fn from(s: bucklite::FileStat) -> Self {
        Self {
            id: s.id,
            path: s.path,
            name: s.name,
            kind: match s.kind {
                bucklite::FileKind::File => "file".to_string(),
                bucklite::FileKind::Dir => "dir".to_string(),
            },
            size: s.size as f64,
            mime_type: s.mime_type,
            meta_json: s.meta.and_then(|v| serde_json::to_string(&v).ok()),
            created_at: s.created_at as f64,
            updated_at: s.updated_at as f64,
        }
    }
}

#[napi(object)]
pub struct NativeExecuteResult {
    pub rows_affected: f64,
    pub last_insert_rowid: f64,
}

#[napi(object)]
pub struct NativeSyncResult {
    pub pushed_tx_count: f64,
    pub pulled_tx_count: f64,
    pub current_tx_id: f64,
    pub merged_peer_nodes: Vec<String>,
}

#[napi(object)]
pub struct NativeGcOptions {
    pub compaction_threshold: Option<u32>,
    pub force_compaction: Option<bool>,
    pub retention_window_ms: Option<f64>,
    pub grace_period_ms: Option<f64>,
    pub write_audit_log: Option<bool>,
}

#[napi(object)]
pub struct NativeGcResult {
    pub compacted: bool,
    pub snapshot_tx_id: Option<f64>,
    pub deleted_segments: f64,
    pub scanned_chunks: f64,
    pub live_chunks: f64,
    pub deleted_chunks: f64,
    pub reclaimed_bytes: f64,
}

#[napi(object)]
pub struct NativeHydrationStatus {
    pub total_live_blocks: u32,
    pub hydrated_blocks: u32,
    pub is_complete: bool,
}

#[napi(object)]
pub struct NativeEncryptionConfig {
    pub algorithm: String,
    pub key_id: Option<String>,
}

#[napi(object)]
pub struct NativeRestoreTarget {
    pub txid: Option<f64>,
    pub timestamp_ms: Option<f64>,
}

#[napi(object)]
pub struct NativeRestorePoint {
    pub txid: f64,
    pub min_tx: f64,
    pub timestamp_ms: f64,
    pub is_snapshot: bool,
    pub page_count: u32,
    pub key: String,
}

#[napi(object)]
pub struct NativeRestoreResult {
    pub restored_from_txid: f64,
    pub new_txid: f64,
    pub epoch: u32,
    pub page_count: u32,
}

#[napi(object)]
pub struct NativeBucketFormat {
    pub spec_version: u32,
    pub hash_algo: String,
    pub fs_chunk_size: u32,
    pub db_page_size: u32,
    pub db_block_pages: u32,
    pub compression: String,
    pub sync_mode: String,
    pub encryption: Option<NativeEncryptionConfig>,
}

#[napi(object)]
pub struct NativeObjectMeta {
    pub key: String,
    pub size: f64,
    pub etag: String,
    pub last_modified_ms: f64,
}

#[napi]
pub struct NativeReadStream {
    inner: Arc<tokio::sync::Mutex<VfsReadStream>>,
}

#[napi]
impl NativeReadStream {
    #[napi]
    pub async fn next_chunk(&self) -> Result<Option<Buffer>> {
        let mut guard = self.inner.lock().await;
        match guard.next().await {
            Some(Ok(bytes)) => Ok(Some(Buffer::from(bytes.to_vec()))),
            Some(Err(e)) => Err(to_napi_err(e)),
            None => Ok(None),
        }
    }
}

#[napi]
pub struct NativeWriteStream {
    inner: Arc<tokio::sync::Mutex<Option<VfsWriteStream>>>,
}

#[napi]
impl NativeWriteStream {
    #[napi]
    pub async fn write(&self, data: Buffer) -> Result<()> {
        let mut guard = self.inner.lock().await;
        let stream = guard
            .as_mut()
            .ok_or_else(|| invalid_arg("write stream is already closed"))?;
        stream.write(&data).await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn finish(&self) -> Result<NativeFileStat> {
        let stream = self
            .inner
            .lock()
            .await
            .take()
            .ok_or_else(|| invalid_arg("write stream is already closed"))?;
        let stat = stream.finish().await.map_err(to_napi_err)?;
        Ok(NativeFileStat::from(stat))
    }
}

#[napi]
pub struct NativeVault {
    inner: Arc<Vault>,
}

#[napi]
impl NativeVault {
    #[napi]
    pub fn format(&self) -> NativeBucketFormat {
        let f = self.inner.format();
        NativeBucketFormat {
            spec_version: f.spec_version,
            hash_algo: f.hash_algo.clone(),
            fs_chunk_size: f.fs_chunk_size,
            db_page_size: f.db_page_size,
            db_block_pages: f.db_block_pages,
            compression: match f.compression {
                Compression::Zstd => "zstd".to_string(),
                Compression::None => "none".to_string(),
            },
            sync_mode: match f.sync_mode {
                SyncMode::SingleWriter => "single_writer".to_string(),
                SyncMode::MultiWriter => "multi_writer".to_string(),
            },
            encryption: f.encryption.as_ref().map(|e| NativeEncryptionConfig {
                algorithm: match e.algorithm {
                    EncryptionAlgorithm::Aes256GcmBke1 => "aes256_gcm_bke1".to_string(),
                },
                key_id: e.key_id.clone(),
            }),
        }
    }

    #[napi]
    pub fn hydration_status(&self) -> NativeHydrationStatus {
        let s = self.inner.hydration_status();
        NativeHydrationStatus {
            total_live_blocks: s.total_live_blocks as u32,
            hydrated_blocks: s.hydrated_blocks as u32,
            is_complete: s.is_complete,
        }
    }

    #[napi]
    pub async fn wait_for_hydration(&self) -> Result<()> {
        self.inner.wait_for_hydration().await;
        Ok(())
    }

    #[napi]
    pub async fn sync(&self) -> Result<NativeSyncResult> {
        let r = self.inner.sync().await.map_err(to_napi_err)?;
        Ok(NativeSyncResult {
            pushed_tx_count: r.pushed_tx_count as f64,
            pulled_tx_count: r.pulled_tx_count as f64,
            current_tx_id: r.current_txid as f64,
            merged_peer_nodes: r.merged_peer_nodes,
        })
    }

    #[napi]
    pub async fn list_restore_points(&self) -> Result<Vec<NativeRestorePoint>> {
        let points = self.inner.list_restore_points().await.map_err(to_napi_err)?;
        Ok(points
            .into_iter()
            .map(|p| NativeRestorePoint {
                txid: p.txid as f64,
                min_tx: p.min_tx as f64,
                timestamp_ms: p.timestamp_ms as f64,
                is_snapshot: p.is_snapshot,
                page_count: p.page_count,
                key: p.key,
            })
            .collect())
    }

    #[napi]
    pub async fn restore(&self, target: NativeRestoreTarget) -> Result<NativeRestoreResult> {
        let target = match (target.txid, target.timestamp_ms) {
            (Some(t), None) if t >= 0.0 => RestoreTarget::TxId(t as u64),
            (None, Some(ts)) if ts >= 0.0 => RestoreTarget::TimestampMs(ts as u64),
            _ => {
                return Err(invalid_arg(
                    "restore target must specify exactly one of non-negative txid or timestampMs",
                ));
            }
        };
        let r = self.inner.restore(target).await.map_err(to_napi_err)?;
        Ok(NativeRestoreResult {
            restored_from_txid: r.restored_from_txid as f64,
            new_txid: r.new_txid as f64,
            epoch: r.epoch,
            page_count: r.page_count,
        })
    }

    #[napi]
    pub async fn compact_and_gc(&self, options: Option<NativeGcOptions>) -> Result<NativeGcResult> {
        let defaults = GcOptions::default();
        let opts = match options {
            Some(o) => GcOptions {
                compaction_threshold: o.compaction_threshold.map(|v| v as usize),
                force_compaction: o.force_compaction.unwrap_or(defaults.force_compaction),
                retention_window_ms: o
                    .retention_window_ms
                    .map(|v| v.max(0.0) as u64)
                    .unwrap_or(defaults.retention_window_ms),
                grace_period_ms: o
                    .grace_period_ms
                    .map(|v| v.max(0.0) as u64)
                    .unwrap_or(defaults.grace_period_ms),
                write_audit_log: o.write_audit_log.unwrap_or(defaults.write_audit_log),
            },
            None => defaults,
        };
        let r = self.inner.compact_and_gc(opts).await.map_err(to_napi_err)?;
        Ok(NativeGcResult {
            compacted: r.compacted,
            snapshot_tx_id: r.snapshot_txid.map(|v| v as f64),
            deleted_segments: r.deleted_segments as f64,
            scanned_chunks: r.scanned_chunks as f64,
            live_chunks: r.live_chunks as f64,
            deleted_chunks: r.deleted_chunks as f64,
            reclaimed_bytes: r.reclaimed_bytes as f64,
        })
    }

    #[napi]
    pub fn close(&self) {
        self.inner.close();
    }

    #[napi]
    pub async fn fs_write_file(
        &self,
        path: String,
        data: Buffer,
        options: Option<NativeWriteOptions>,
    ) -> Result<NativeFileStat> {
        let opts = match options {
            Some(o) => o.into_core()?,
            None => WriteOptions::default(),
        };
        let stat = self
            .inner
            .fs()
            .write_file(&path, &data, opts)
            .await
            .map_err(to_napi_err)?;
        Ok(NativeFileStat::from(stat))
    }

    #[napi]
    pub async fn fs_read_file(&self, path: String) -> Result<Buffer> {
        let bytes = self.inner.fs().read_file(&path).await.map_err(to_napi_err)?;
        Ok(Buffer::from(bytes))
    }

    #[napi]
    pub async fn fs_read_range(&self, path: String, offset: f64, length: f64) -> Result<Buffer> {
        if offset < 0.0 || length < 0.0 {
            return Err(invalid_arg("offset and length must be non-negative"));
        }
        let bytes = self
            .inner
            .fs()
            .read_range(&path, offset as u64, length as u64)
            .await
            .map_err(to_napi_err)?;
        Ok(Buffer::from(bytes))
    }

    #[napi]
    pub async fn fs_open_read_stream(&self, path: String) -> Result<NativeReadStream> {
        let stream = self
            .inner
            .fs()
            .open_read_stream(&path)
            .await
            .map_err(to_napi_err)?;
        Ok(NativeReadStream {
            inner: Arc::new(tokio::sync::Mutex::new(stream)),
        })
    }

    #[napi]
    pub fn fs_open_write_stream(
        &self,
        path: String,
        options: Option<NativeWriteOptions>,
    ) -> Result<NativeWriteStream> {
        let opts = match options {
            Some(o) => o.into_core()?,
            None => WriteOptions::default(),
        };
        let stream = self
            .inner
            .fs()
            .open_write_stream(&path, opts)
            .map_err(to_napi_err)?;
        Ok(NativeWriteStream {
            inner: Arc::new(tokio::sync::Mutex::new(Some(stream))),
        })
    }

    #[napi]
    pub async fn fs_stat(&self, path: String) -> Result<Option<NativeFileStat>> {
        let stat = self.inner.fs().stat(&path).await.map_err(to_napi_err)?;
        Ok(stat.map(NativeFileStat::from))
    }

    #[napi]
    pub async fn fs_readdir(&self, path: String) -> Result<Vec<NativeFileStat>> {
        let items = self.inner.fs().readdir(&path).await.map_err(to_napi_err)?;
        Ok(items.into_iter().map(NativeFileStat::from).collect())
    }

    #[napi]
    pub async fn fs_mkdir(&self, path: String, recursive: Option<bool>) -> Result<NativeFileStat> {
        let stat = self
            .inner
            .fs()
            .mkdir(&path, recursive.unwrap_or(false))
            .await
            .map_err(to_napi_err)?;
        Ok(NativeFileStat::from(stat))
    }

    #[napi]
    pub async fn fs_rename(&self, old_path: String, new_path: String) -> Result<()> {
        self.inner
            .fs()
            .rename(&old_path, &new_path)
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn fs_unlink(&self, path: String) -> Result<()> {
        self.inner.fs().unlink(&path).await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn fs_rmdir(&self, path: String, recursive: Option<bool>) -> Result<()> {
        self.inner
            .fs()
            .rmdir(&path, recursive.unwrap_or(false))
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn db_enable_multi_writer_table(&self, table_name: String) -> Result<()> {
        self.inner
            .db()
            .enable_multi_writer_table(&table_name)
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn db_execute(
        &self,
        sql: String,
        params_json: Option<String>,
    ) -> Result<NativeExecuteResult> {
        let params = parse_params_json(params_json)?;
        let r = self
            .inner
            .db()
            .execute(sql, params)
            .await
            .map_err(to_napi_err)?;
        Ok(NativeExecuteResult {
            rows_affected: r.rows_affected as f64,
            last_insert_rowid: r.last_insert_rowid as f64,
        })
    }

    #[napi]
    pub async fn db_execute_batch(&self, sql: String) -> Result<()> {
        self.inner.db().execute_batch(sql).await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn db_query(&self, sql: String, params_json: Option<String>) -> Result<String> {
        let params = parse_params_json(params_json)?;
        let rows = self
            .inner
            .db()
            .query(sql, params)
            .await
            .map_err(to_napi_err)?;
        let json_rows: Vec<JsonValue> = rows.into_iter().map(row_to_json).collect();
        serde_json::to_string(&json_rows).map_err(|e| invalid_arg(e.to_string()))
    }

    #[napi]
    pub async fn db_query_one(
        &self,
        sql: String,
        params_json: Option<String>,
    ) -> Result<Option<String>> {
        let params = parse_params_json(params_json)?;
        let row = self
            .inner
            .db()
            .query_one(sql, params)
            .await
            .map_err(to_napi_err)?;
        match row {
            Some(r) => Ok(Some(
                serde_json::to_string(&row_to_json(r)).map_err(|e| invalid_arg(e.to_string()))?,
            )),
            None => Ok(None),
        }
    }
}

fn parse_memory_uri(bucket: &str) -> Option<(String, String)> {
    let rest = bucket.strip_prefix("memory://")?;
    let (name, prefix) = match rest.split_once('/') {
        Some((n, p)) => (n, p.trim_matches('/')),
        None => (rest, ""),
    };
    let store_name = if name.is_empty() { "default" } else { name };
    Some((store_name.to_string(), prefix.to_string()))
}

#[napi]
pub async fn open_native_vault(config: NativeVaultConfig) -> Result<NativeVault> {
    let mut cfg = if let Some((name, prefix)) = parse_memory_uri(&config.bucket) {
        let store: Arc<dyn ObjectStore> = get_or_create_memory_store(&name);
        if prefix.is_empty() {
            VaultConfig::with_store(store)
        } else {
            VaultConfig::with_store_prefix(store, prefix)
        }
    } else {
        VaultConfig::from_uri(config.bucket).map_err(to_napi_err)?
    };

    if let Some(ep) = config.endpoint {
        cfg = cfg.endpoint(ep);
    }
    if let Some(reg) = config.region {
        cfg = cfg.region(reg);
    }
    if let Some(creds) = config.credentials {
        cfg = cfg.credentials(S3Credentials {
            access_key_id: creds.access_key_id,
            secret_access_key: creds.secret_access_key,
            session_token: creds.session_token,
        });
    }
    cfg = cfg.sync_mode(parse_sync_mode(config.sync_mode.as_deref())?);
    cfg = cfg.hydration(parse_hydration(config.hydration.as_deref())?);
    cfg = cfg.durability(parse_durability(config.durability.as_deref())?);
    cfg = cfg.compression(parse_compression(config.compression.as_deref())?);
    cfg = cfg.vfs_conflict_policy(parse_vfs_conflict_policy(
        config.vfs_conflict_policy.as_deref(),
    )?);

    if let Some(raw_key) = config.encryption_key {
        let key = EncryptionKey::parse(&raw_key).map_err(to_napi_err)?;
        cfg = cfg.encryption_key(key);
    }
    if let Some(key_id) = config.encryption_key_id {
        cfg = cfg.encryption_key_id(key_id);
    }

    if let Some(dir) = config.local_cache_dir {
        cfg = cfg.local_cache_dir(dir);
    }
    if let Some(max_bytes) = config.max_cache_bytes {
        cfg = cfg.max_cache_bytes(max_bytes.max(0.0) as usize);
    }
    if let Some(ro) = config.read_only {
        cfg = cfg.read_only(ro);
    }
    if let Some(nid) = config.node_id {
        cfg = cfg.node_id(nid);
    }
    if let Some(cs) = config.fs_chunk_size {
        cfg = cfg.fs_chunk_size(cs);
    }
    if let Some(ps) = config.db_page_size {
        cfg = cfg.db_page_size(ps);
    }
    if let Some(bp) = config.db_block_pages {
        cfg = cfg.db_block_pages(bp);
    }
    if let Some(ct) = config.compaction_threshold {
        cfg = cfg.compaction_threshold(ct as usize);
    }
    if let Some(ms) = config.auto_sync_interval_ms
        && ms > 0.0
    {
        cfg = cfg.auto_sync_interval_ms(ms as u64);
    }

    let vault = open_vault(cfg).await.map_err(to_napi_err)?;
    Ok(NativeVault {
        inner: Arc::new(vault),
    })
}

/// Lists objects inside a named `memory://` store (for tests and cross-runtime interop).
#[napi]
pub async fn memory_list_objects(bucket: String, prefix: String) -> Result<Vec<NativeObjectMeta>> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_arg("memory_list_objects requires a memory:// URI"));
    };
    let store = get_or_create_memory_store(&name);
    let items = store.list(&prefix).await.map_err(to_napi_err)?;
    Ok(items
        .into_iter()
        .map(|m| NativeObjectMeta {
            key: m.key,
            size: m.size as f64,
            etag: m.etag,
            last_modified_ms: m.last_modified_ms as f64,
        })
        .collect())
}

/// Reads raw object bytes from a named `memory://` store (for cross-runtime interop tests).
#[napi]
pub async fn memory_get_object(bucket: String, key: String) -> Result<Buffer> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_arg("memory_get_object requires a memory:// URI"));
    };
    let store = get_or_create_memory_store(&name);
    let out = store.get(&key).await.map_err(to_napi_err)?;
    Ok(Buffer::from(out.data.to_vec()))
}

/// Writes raw object bytes into a named `memory://` store (for cross-runtime interop tests).
#[napi]
pub async fn memory_put_object(bucket: String, key: String, data: Buffer) -> Result<()> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_arg("memory_put_object requires a memory:// URI"));
    };
    let store = get_or_create_memory_store(&name);
    store
        .put(&key, data.to_vec().into())
        .await
        .map_err(to_napi_err)?;
    Ok(())
}

/// Backdates `last_modified_ms` on objects matching `prefix` inside a `memory://` store.
#[napi]
pub async fn memory_backdate_objects(
    bucket: String,
    prefix: String,
    ts_ms: f64,
) -> Result<u32> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_arg(
            "memory_backdate_objects requires a memory:// URI",
        ));
    };
    let store = get_or_create_memory_store(&name);
    let items = store.list(&prefix).await.map_err(to_napi_err)?;
    let ts = ts_ms.max(0.0) as u64;
    let mut updated = 0u32;
    for item in items {
        if store.set_last_modified_ms(&item.key, ts) {
            updated += 1;
        }
    }
    Ok(updated)
}

/// Removes a named `memory://` store from the process registry.
#[napi]
pub fn memory_reset(bucket: String) -> Result<()> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_arg("memory_reset requires a memory:// URI"));
    };
    memory_registry().lock().remove(&name);
    Ok(())
}
