//! Stable C-ABI surface for Go (`cgo`) and other foreign-function consumers.
//!
//! Every `extern "C"` entrypoint wraps execution in `std::panic::catch_unwind` and records
//! structured error codes/messages in thread-local storage.

use bucklite::{
    Compression, DurabilityMode, EncryptionKey, ErrorCode, GcOptions, HydrationMode, MemoryStore,
    ObjectStore, RestoreTarget, S3Credentials, SqlValue, SyncMode, Vault, VaultConfig,
    VfsConflictPolicy, VfsReadStream, VfsWriteStream, WriteOptions, open_vault,
};
use futures::StreamExt;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::{Arc, OnceLock};
use tokio::runtime::Runtime;
use tokio::sync::Mutex as AsyncMutex;

const BLOB_TAG: &str = "$bucklite_blob_b64";

thread_local! {
    static LAST_ERROR: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
}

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

fn parse_memory_uri(bucket: &str) -> Option<(String, String)> {
    let rest = bucket.strip_prefix("memory://")?;
    let (name, prefix) = match rest.split_once('/') {
        Some((n, p)) => (n, p.trim_matches('/')),
        None => (rest, ""),
    };
    let store_name = if name.is_empty() { "default" } else { name };
    Some((store_name.to_string(), prefix.to_string()))
}

fn set_last_error(code: ErrorCode, msg: impl Into<String>) {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = Some((code.as_str().to_string(), msg.into()));
    });
}

fn clear_last_error() {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

fn into_c_string(s: String) -> *mut c_char {
    match CString::new(s) {
        Ok(cs) => cs.into_raw(),
        Err(_) => {
            set_last_error(ErrorCode::Internal, "string contained interior NUL byte");
            ptr::null_mut()
        }
    }
}

fn json_to_c_string<T: Serialize>(value: &T) -> *mut c_char {
    match serde_json::to_string(value) {
        Ok(s) => into_c_string(s),
        Err(e) => {
            set_last_error(
                ErrorCode::Internal,
                format!("JSON serialization failed: {e}"),
            );
            ptr::null_mut()
        }
    }
}

fn bytes_to_out(bytes: Vec<u8>, out_data: *mut *mut u8, out_len: *mut usize) {
    let mut boxed = bytes.into_boxed_slice();
    let len = boxed.len();
    let ptr = boxed.as_mut_ptr();
    std::mem::forget(boxed);
    // SAFETY: Caller verified `out_data` and `out_len` are non-null writable pointers.
    unsafe {
        *out_data = ptr;
        *out_len = len;
    }
}

/// SAFETY: Caller must guarantee `ptr` is non-null and points to a NUL-terminated C string.
unsafe fn read_required_cstr<'a>(ptr: *const c_char, name: &str) -> Result<&'a str, ()> {
    if ptr.is_null() {
        set_last_error(ErrorCode::InvalidInput, format!("null {name}"));
        return Err(());
    }
    // SAFETY: Validated non-null; caller guarantees NUL-terminated string validity.
    unsafe { CStr::from_ptr(ptr) }.to_str().map_err(|_| {
        set_last_error(
            ErrorCode::InvalidInput,
            format!("{name} is not valid UTF-8"),
        );
    })
}

/// SAFETY: Caller must guarantee `ptr` is either null or points to a NUL-terminated C string.
unsafe fn read_optional_cstr<'a>(ptr: *const c_char, name: &str) -> Result<Option<&'a str>, ()> {
    if ptr.is_null() {
        return Ok(None);
    }
    // SAFETY: Validated non-null; caller guarantees NUL-terminated string validity.
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map(Some)
        .map_err(|_| {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("{name} is not valid UTF-8"),
            );
        })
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

fn b64_decode(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length".to_string());
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let v0 = b64_val(chunk[0]).ok_or_else(|| "invalid base64 char".to_string())?;
        let v1 = b64_val(chunk[1]).ok_or_else(|| "invalid base64 char".to_string())?;
        let v2 = if chunk[2] == b'=' {
            None
        } else {
            Some(b64_val(chunk[2]).ok_or_else(|| "invalid base64 char".to_string())?)
        };
        let v3 = if chunk[3] == b'=' {
            None
        } else {
            Some(b64_val(chunk[3]).ok_or_else(|| "invalid base64 char".to_string())?)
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

fn json_to_sql_value(val: JsonValue) -> Result<SqlValue, String> {
    match val {
        JsonValue::Null => Ok(SqlValue::Null),
        JsonValue::Bool(b) => Ok(SqlValue::Integer(if b { 1 } else { 0 })),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(SqlValue::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Ok(SqlValue::Real(f))
            } else {
                Err(format!("unsupported SQL number: {n}"))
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
                serde_json::to_string(&map).map_err(|e| e.to_string())?,
            ))
        }
        JsonValue::Array(arr) => Ok(SqlValue::Text(
            serde_json::to_string(&arr).map_err(|e| e.to_string())?,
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

fn parse_params_json(raw: Option<&str>) -> Result<Vec<SqlValue>, ()> {
    let Some(s) = raw else {
        return Ok(Vec::new());
    };
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let parsed: Vec<JsonValue> = match serde_json::from_str(s) {
        Ok(v) => v,
        Err(e) => {
            set_last_error(ErrorCode::InvalidInput, format!("invalid params JSON: {e}"));
            return Err(());
        }
    };
    parsed
        .into_iter()
        .map(|v| {
            json_to_sql_value(v).map_err(|msg| {
                set_last_error(ErrorCode::InvalidInput, msg);
            })
        })
        .collect()
}

#[derive(Debug, Deserialize)]
struct FfiCredentials {
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    session_token: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FfiVaultConfig {
    bucket: String,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    region: Option<String>,
    #[serde(default)]
    credentials: Option<FfiCredentials>,
    #[serde(default)]
    sync_mode: Option<String>,
    #[serde(default)]
    hydration: Option<String>,
    #[serde(default)]
    durability: Option<String>,
    #[serde(default)]
    encryption_key: Option<String>,
    #[serde(default)]
    encryption_key_id: Option<String>,
    #[serde(default)]
    local_cache_dir: Option<String>,
    #[serde(default)]
    max_cache_bytes: Option<usize>,
    #[serde(default)]
    read_only: Option<bool>,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    fs_chunk_size: Option<u32>,
    #[serde(default)]
    db_page_size: Option<u32>,
    #[serde(default)]
    db_block_pages: Option<u32>,
    #[serde(default)]
    compression: Option<String>,
    #[serde(default)]
    compaction_threshold: Option<usize>,
    #[serde(default)]
    vfs_conflict_policy: Option<String>,
    #[serde(default)]
    auto_sync_interval_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct FfiWriteOptions {
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    meta: Option<JsonValue>,
    #[serde(default)]
    create_parents: Option<bool>,
}

impl FfiWriteOptions {
    fn into_core(self) -> WriteOptions {
        WriteOptions {
            mime_type: self.mime_type,
            meta: self.meta,
            create_parents: self.create_parents.unwrap_or(true),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct FfiGcOptions {
    #[serde(default)]
    compaction_threshold: Option<usize>,
    #[serde(default)]
    force_compaction: Option<bool>,
    #[serde(default)]
    retention_window_ms: Option<u64>,
    #[serde(default)]
    grace_period_ms: Option<u64>,
    #[serde(default)]
    write_audit_log: Option<bool>,
}

#[derive(Debug, Serialize)]
struct FfiSyncResult {
    pushed_tx_count: u64,
    pulled_tx_count: u64,
    current_tx_id: u64,
    merged_peer_nodes: Vec<String>,
}

#[derive(Debug, Serialize)]
struct FfiGcResult {
    compacted: bool,
    snapshot_tx_id: Option<u64>,
    deleted_segments: u64,
    scanned_chunks: u64,
    live_chunks: u64,
    deleted_chunks: u64,
    reclaimed_bytes: u64,
}

#[derive(Debug, Serialize)]
struct FfiExecuteResult {
    rows_affected: u64,
    last_insert_rowid: i64,
}

#[derive(Debug, Serialize)]
struct FfiHydrationStatus {
    total_live_blocks: usize,
    hydrated_blocks: usize,
    is_complete: bool,
}

#[derive(Debug, Serialize)]
struct FfiQueryResult {
    columns: Vec<String>,
    rows: Vec<Vec<JsonValue>>,
}

fn parse_write_opts(raw: Option<&str>) -> Result<WriteOptions, ()> {
    let Some(s) = raw else {
        return Ok(WriteOptions::default());
    };
    if s.is_empty() {
        return Ok(WriteOptions::default());
    }
    let parsed: FfiWriteOptions = match serde_json::from_str(s) {
        Ok(v) => v,
        Err(e) => {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("invalid write options JSON: {e}"),
            );
            return Err(());
        }
    };
    Ok(parsed.into_core())
}

fn parse_sync_mode(s: Option<&str>) -> Result<SyncMode, ()> {
    match s.unwrap_or("single_writer") {
        "single_writer" => Ok(SyncMode::SingleWriter),
        "multi_writer" => Ok(SyncMode::MultiWriter),
        other => {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("invalid sync_mode: {other:?}"),
            );
            Err(())
        }
    }
}

#[derive(Debug, Serialize)]
struct FfiRestorePoint {
    txid: u64,
    min_tx: u64,
    timestamp_ms: u64,
    is_snapshot: bool,
    page_count: u32,
    key: String,
}

#[derive(Debug, Serialize)]
struct FfiRestoreResult {
    restored_from_txid: u64,
    new_txid: u64,
    epoch: u32,
    page_count: u32,
}

fn parse_durability(s: Option<&str>) -> Result<DurabilityMode, ()> {
    match s.unwrap_or("manual") {
        "manual" => Ok(DurabilityMode::Manual),
        "sync_on_commit" => Ok(DurabilityMode::SyncOnCommit),
        other => {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("invalid durability: {other:?} (expected 'manual' or 'sync_on_commit')"),
            );
            Err(())
        }
    }
}

#[derive(Debug, Deserialize)]
struct FfiRestoreTarget {
    #[serde(default)]
    txid: Option<u64>,
    #[serde(default)]
    timestamp_ms: Option<u64>,
}

fn parse_hydration(s: Option<&str>) -> Result<HydrationMode, ()> {
    match s.unwrap_or("background") {
        "eager" => Ok(HydrationMode::Eager),
        "background" => Ok(HydrationMode::Background),
        "on_demand" => Ok(HydrationMode::OnDemand),
        other => {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("invalid hydration: {other:?}"),
            );
            Err(())
        }
    }
}

fn parse_compression(s: Option<&str>) -> Result<Compression, ()> {
    match s.unwrap_or("zstd") {
        "zstd" => Ok(Compression::Zstd),
        "none" => Ok(Compression::None),
        other => {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("invalid compression: {other:?}"),
            );
            Err(())
        }
    }
}

fn parse_vfs_conflict_policy(s: Option<&str>) -> Result<VfsConflictPolicy, ()> {
    match s.unwrap_or("lww") {
        "lww" => Ok(VfsConflictPolicy::Lww),
        "conflict_copy" => Ok(VfsConflictPolicy::ConflictCopy),
        other => {
            set_last_error(
                ErrorCode::InvalidInput,
                format!("invalid vfs_conflict_policy: {other:?}"),
            );
            Err(())
        }
    }
}

/// Opaque handle owning a Bucklite `Vault` and its Tokio runtime.
pub struct BuckliteVaultHandle {
    rt: Arc<Runtime>,
    vault: Vault,
}

/// Opaque handle for an active VFS read stream.
pub struct BuckliteReadStreamHandle {
    rt: Arc<Runtime>,
    stream: AsyncMutex<VfsReadStream>,
}

/// Opaque handle for an active VFS write stream.
pub struct BuckliteWriteStreamHandle {
    rt: Arc<Runtime>,
    stream: AsyncMutex<Option<VfsWriteStream>>,
}

/// Returns the static Bucklite crate version string.
#[unsafe(no_mangle)]
pub extern "C" fn bucklite_version() -> *const c_char {
    static VERSION: &[u8] = concat!(env!("CARGO_PKG_VERSION"), "\0").as_bytes();
    VERSION.as_ptr() as *const c_char
}

/// Returns the last thread-local error code string (caller must free with `bucklite_free_string`),
/// or NULL if no error is recorded.
#[unsafe(no_mangle)]
pub extern "C" fn bucklite_last_error_code() -> *mut c_char {
    LAST_ERROR.with(|slot| {
        let guard = slot.borrow();
        let Some((code, _)) = guard.as_ref() else {
            return ptr::null_mut();
        };
        CString::new(code.as_str())
            .map(CString::into_raw)
            .unwrap_or(ptr::null_mut())
    })
}

/// Returns the last thread-local error message string (caller must free with `bucklite_free_string`),
/// or NULL if no error is recorded.
#[unsafe(no_mangle)]
pub extern "C" fn bucklite_last_error_message() -> *mut c_char {
    LAST_ERROR.with(|slot| {
        let guard = slot.borrow();
        let Some((_, msg)) = guard.as_ref() else {
            return ptr::null_mut();
        };
        CString::new(msg.as_str())
            .map(CString::into_raw)
            .unwrap_or(ptr::null_mut())
    })
}

/// Frees a C string previously returned by this library.
///
/// # Safety
/// `ptr` must be either null or a pointer returned by a `bucklite_*` function that transfers ownership.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        // SAFETY: Caller guarantees `ptr` came from `CString::into_raw` in this library.
        unsafe { drop(CString::from_raw(ptr)) };
    }
}

/// Frees a byte buffer previously returned by this library.
///
/// # Safety
/// `(ptr, len)` must match a buffer returned by a `bucklite_*` function.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_free_bytes(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        // SAFETY: Reconstructs the boxed slice forgotten in `bytes_to_out`.
        unsafe {
            let slice = std::ptr::slice_from_raw_parts_mut(ptr, len);
            drop(Box::from_raw(slice));
        }
    }
}

/// Opens an in-memory Bucklite vault handle for smoke testing and FFI integration.
#[unsafe(no_mangle)]
pub extern "C" fn bucklite_vault_open_memory() -> *mut BuckliteVaultHandle {
    clear_last_error();
    let res = catch_unwind(|| {
        let rt = match Runtime::new() {
            Ok(rt) => Arc::new(rt),
            Err(e) => {
                set_last_error(ErrorCode::Internal, format!("runtime init failed: {e}"));
                return ptr::null_mut();
            }
        };
        let store = Arc::new(MemoryStore::new());
        match rt.block_on(open_vault(VaultConfig::with_store(store))) {
            Ok(vault) => Box::into_raw(Box::new(BuckliteVaultHandle { rt, vault })),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    });
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_open_memory");
        ptr::null_mut()
    })
}

/// Opens (or initializes) a Bucklite vault from a JSON configuration string.
///
/// # Safety
/// `config_json` must be a valid NUL-terminated UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_open(
    config_json: *const c_char,
) -> *mut BuckliteVaultHandle {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let Ok(raw) = (unsafe { read_required_cstr(config_json, "config_json") }) else {
            return ptr::null_mut();
        };
        let cfg_in: FfiVaultConfig = match serde_json::from_str(raw) {
            Ok(c) => c,
            Err(e) => {
                set_last_error(ErrorCode::InvalidInput, format!("invalid config JSON: {e}"));
                return ptr::null_mut();
            }
        };

        let mut cfg = if let Some((name, prefix)) = parse_memory_uri(&cfg_in.bucket) {
            let store: Arc<dyn ObjectStore> = get_or_create_memory_store(&name);
            if prefix.is_empty() {
                VaultConfig::with_store(store)
            } else {
                VaultConfig::with_store_prefix(store, prefix)
            }
        } else {
            match VaultConfig::from_uri(cfg_in.bucket) {
                Ok(c) => c,
                Err(e) => {
                    set_last_error(e.code(), e.to_string());
                    return ptr::null_mut();
                }
            }
        };

        if let Some(ep) = cfg_in.endpoint {
            cfg = cfg.endpoint(ep);
        }
        if let Some(reg) = cfg_in.region {
            cfg = cfg.region(reg);
        }
        if let Some(creds) = cfg_in.credentials {
            cfg = cfg.credentials(S3Credentials {
                access_key_id: creds.access_key_id,
                secret_access_key: creds.secret_access_key,
                session_token: creds.session_token,
            });
        }
        let Ok(sync_mode) = parse_sync_mode(cfg_in.sync_mode.as_deref()) else {
            return ptr::null_mut();
        };
        let Ok(hydration) = parse_hydration(cfg_in.hydration.as_deref()) else {
            return ptr::null_mut();
        };
        let Ok(durability) = parse_durability(cfg_in.durability.as_deref()) else {
            return ptr::null_mut();
        };
        let Ok(compression) = parse_compression(cfg_in.compression.as_deref()) else {
            return ptr::null_mut();
        };
        let Ok(vfs_policy) = parse_vfs_conflict_policy(cfg_in.vfs_conflict_policy.as_deref())
        else {
            return ptr::null_mut();
        };
        cfg = cfg
            .sync_mode(sync_mode)
            .hydration(hydration)
            .durability(durability)
            .compression(compression)
            .vfs_conflict_policy(vfs_policy);

        if let Some(raw_key) = cfg_in.encryption_key {
            let key = match EncryptionKey::parse(&raw_key) {
                Ok(k) => k,
                Err(e) => {
                    set_last_error(e.code(), e.to_string());
                    return ptr::null_mut();
                }
            };
            cfg = cfg.encryption_key(key);
        }
        if let Some(key_id) = cfg_in.encryption_key_id {
            cfg = cfg.encryption_key_id(key_id);
        }

        if let Some(dir) = cfg_in.local_cache_dir {
            cfg = cfg.local_cache_dir(dir);
        }
        if let Some(max_bytes) = cfg_in.max_cache_bytes {
            cfg = cfg.max_cache_bytes(max_bytes);
        }
        if let Some(ro) = cfg_in.read_only {
            cfg = cfg.read_only(ro);
        }
        if let Some(nid) = cfg_in.node_id {
            cfg = cfg.node_id(nid);
        }
        if let Some(cs) = cfg_in.fs_chunk_size {
            cfg = cfg.fs_chunk_size(cs);
        }
        if let Some(ps) = cfg_in.db_page_size {
            cfg = cfg.db_page_size(ps);
        }
        if let Some(bp) = cfg_in.db_block_pages {
            cfg = cfg.db_block_pages(bp);
        }
        if let Some(ct) = cfg_in.compaction_threshold {
            cfg = cfg.compaction_threshold(ct);
        }
        if let Some(ms) = cfg_in.auto_sync_interval_ms {
            cfg = cfg.auto_sync_interval_ms(ms);
        }

        let rt = match Runtime::new() {
            Ok(rt) => Arc::new(rt),
            Err(e) => {
                set_last_error(ErrorCode::Internal, format!("runtime init failed: {e}"));
                return ptr::null_mut();
            }
        };
        match rt.block_on(open_vault(cfg)) {
            Ok(vault) => Box::into_raw(Box::new(BuckliteVaultHandle { rt, vault })),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_open");
        ptr::null_mut()
    })
}

/// Returns the vault's `format.json` metadata as a JSON string.
///
/// # Safety
/// `handle` must be a valid open vault handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_format_json(
    handle: *mut BuckliteVaultHandle,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to format_json");
            return ptr::null_mut();
        }
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        json_to_c_string(h.vault.format())
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_format_json");
        ptr::null_mut()
    })
}

/// Returns the vault's current hydration status as a JSON string.
///
/// # Safety
/// `handle` must be a valid open vault handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_hydration_status_json(
    handle: *mut BuckliteVaultHandle,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to hydration_status_json",
            );
            return ptr::null_mut();
        }
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        let s = h.vault.hydration_status();
        json_to_c_string(&FfiHydrationStatus {
            total_live_blocks: s.total_live_blocks,
            hydrated_blocks: s.hydrated_blocks,
            is_complete: s.is_complete,
        })
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_hydration_status_json",
        );
        ptr::null_mut()
    })
}

/// Waits until background hydration completes. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be a valid open vault handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_wait_for_hydration(
    handle: *mut BuckliteVaultHandle,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to wait_for_hydration",
            );
            return -1;
        }
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        h.rt.block_on(h.vault.wait_for_hydration());
        0
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_wait_for_hydration",
        );
        -1
    })
}

/// Synchronizes the vault with object storage and returns JSON `SyncResult`.
///
/// # Safety
/// `handle` must be a valid open vault handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_sync_json(handle: *mut BuckliteVaultHandle) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to sync_json");
            return ptr::null_mut();
        }
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.sync()) {
            Ok(r) => json_to_c_string(&FfiSyncResult {
                pushed_tx_count: r.pushed_tx_count,
                pulled_tx_count: r.pulled_tx_count,
                current_tx_id: r.current_txid,
                merged_peer_nodes: r.merged_peer_nodes,
            }),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_sync_json");
        ptr::null_mut()
    })
}

/// Lists all reconstructable Mode A point-in-time restore points as JSON.
///
/// # Safety
/// `handle` must be a valid open vault handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_list_restore_points_json(
    handle: *mut BuckliteVaultHandle,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to list_restore_points_json",
            );
            return ptr::null_mut();
        }
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.list_restore_points()) {
            Ok(points) => {
                let dto: Vec<FfiRestorePoint> = points
                    .into_iter()
                    .map(|p| FfiRestorePoint {
                        txid: p.txid,
                        min_tx: p.min_tx,
                        timestamp_ms: p.timestamp_ms,
                        is_snapshot: p.is_snapshot,
                        page_count: p.page_count,
                        key: p.key,
                    })
                    .collect();
                json_to_c_string(&dto)
            }
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_list_restore_points_json",
        );
        ptr::null_mut()
    })
}

/// Restores a Mode A vault to a historical `txid` or `timestamp_ms` target.
///
/// `target_json` must be `{"txid": <u64>}` or `{"timestamp_ms": <u64>}`.
///
/// # Safety
/// `handle` must be a valid open handle. `target_json` must be a valid UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_restore_json(
    handle: *mut BuckliteVaultHandle,
    target_json: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to restore_json",
            );
            return ptr::null_mut();
        }
        let Ok(raw_target) = (unsafe { read_required_cstr(target_json, "target_json") }) else {
            return ptr::null_mut();
        };
        let parsed: FfiRestoreTarget = match serde_json::from_str(raw_target) {
            Ok(t) => t,
            Err(e) => {
                set_last_error(
                    ErrorCode::InvalidInput,
                    format!("invalid restore target JSON: {e}"),
                );
                return ptr::null_mut();
            }
        };
        let target = match (parsed.txid, parsed.timestamp_ms) {
            (Some(txid), None) => RestoreTarget::TxId(txid),
            (None, Some(ts)) => RestoreTarget::TimestampMs(ts),
            _ => {
                set_last_error(
                    ErrorCode::InvalidInput,
                    "restore target JSON must specify exactly one of 'txid' or 'timestamp_ms'",
                );
                return ptr::null_mut();
            }
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.restore(target)) {
            Ok(result) => json_to_c_string(&FfiRestoreResult {
                restored_from_txid: result.restored_from_txid,
                new_txid: result.new_txid,
                epoch: result.epoch,
                page_count: result.page_count,
            }),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_restore_json");
        ptr::null_mut()
    })
}

/// Runs compaction and mark-and-sweep chunk GC, returning JSON `GcResult`.
///
/// # Safety
/// `handle` must be a valid open handle. `opts_json` may be null or a valid UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_compact_and_gc_json(
    handle: *mut BuckliteVaultHandle,
    opts_json: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to compact_and_gc_json",
            );
            return ptr::null_mut();
        }
        let Ok(raw_opts) = (unsafe { read_optional_cstr(opts_json, "opts_json") }) else {
            return ptr::null_mut();
        };
        let defaults = GcOptions::default();
        let opts = match raw_opts {
            Some(s) if !s.is_empty() => {
                let parsed: FfiGcOptions = match serde_json::from_str(s) {
                    Ok(o) => o,
                    Err(e) => {
                        set_last_error(
                            ErrorCode::InvalidInput,
                            format!("invalid GC options JSON: {e}"),
                        );
                        return ptr::null_mut();
                    }
                };
                GcOptions {
                    compaction_threshold: parsed.compaction_threshold,
                    force_compaction: parsed.force_compaction.unwrap_or(defaults.force_compaction),
                    retention_window_ms: parsed
                        .retention_window_ms
                        .unwrap_or(defaults.retention_window_ms),
                    grace_period_ms: parsed.grace_period_ms.unwrap_or(defaults.grace_period_ms),
                    write_audit_log: parsed.write_audit_log.unwrap_or(defaults.write_audit_log),
                }
            }
            _ => defaults,
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.compact_and_gc(opts)) {
            Ok(r) => json_to_c_string(&FfiGcResult {
                compacted: r.compacted,
                snapshot_tx_id: r.snapshot_txid,
                deleted_segments: r.deleted_segments,
                scanned_chunks: r.scanned_chunks,
                live_chunks: r.live_chunks,
                deleted_chunks: r.deleted_chunks,
                reclaimed_bytes: r.reclaimed_bytes,
            }),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_compact_and_gc_json",
        );
        ptr::null_mut()
    })
}

/// Writes `len` bytes from `data` to `path` in the vault. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be a valid open handle, `path` must be a valid NUL-terminated UTF-8 string,
/// and `data` must be readable for `len` bytes when `len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_write_file(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    data: *const u8,
    len: usize,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() || (len > 0 && data.is_null()) {
            set_last_error(
                ErrorCode::InvalidInput,
                "null argument passed to write_file",
            );
            return -1;
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        let slice = if len == 0 {
            &[]
        } else {
            // SAFETY: Caller guarantees `data` is valid for `len` bytes.
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        match h.rt.block_on(
            h.vault
                .fs()
                .write_file(path_str, slice, WriteOptions::default()),
        ) {
            Ok(_) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_write_file");
        -1
    })
}

/// Writes `len` bytes to `path` with optional JSON `WriteOptions`, returning `FileStat` JSON.
///
/// # Safety
/// `handle` and `path` must be valid; `data` must be readable for `len` bytes when `len > 0`;
/// `opts_json` may be null or a valid UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_write_file_opts(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    data: *const u8,
    len: usize,
    opts_json: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() || (len > 0 && data.is_null()) {
            set_last_error(
                ErrorCode::InvalidInput,
                "null argument passed to write_file_opts",
            );
            return ptr::null_mut();
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return ptr::null_mut();
        };
        let Ok(raw_opts) = (unsafe { read_optional_cstr(opts_json, "opts_json") }) else {
            return ptr::null_mut();
        };
        let Ok(opts) = parse_write_opts(raw_opts) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        let slice = if len == 0 {
            &[]
        } else {
            // SAFETY: Caller guarantees `data` is valid for `len` bytes.
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        match h
            .rt
            .block_on(h.vault.fs().write_file(path_str, slice, opts))
        {
            Ok(stat) => json_to_c_string(&stat),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_write_file_opts",
        );
        ptr::null_mut()
    })
}

/// Reads `path` from the vault into a newly allocated buffer returned via `out_data` / `out_len`.
/// Caller must free with `bucklite_free_bytes`. Returns `0` on success, `-1` on error.
///
/// # Safety
/// All pointers must be valid and non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_read_file(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() || out_data.is_null() || out_len.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null argument passed to read_file");
            return -1;
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().read_file(path_str)) {
            Ok(bytes) => {
                bytes_to_out(bytes, out_data, out_len);
                0
            }
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_read_file");
        -1
    })
}

/// Reads `[offset, offset + length)` from `path` in the vault, fetching only overlapping chunks.
///
/// # Safety
/// All pointers must be valid and non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_read_range(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    offset: u64,
    length: u64,
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() || out_data.is_null() || out_len.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null argument passed to read_range",
            );
            return -1;
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h
            .rt
            .block_on(h.vault.fs().read_range(path_str, offset, length))
        {
            Ok(bytes) => {
                bytes_to_out(bytes, out_data, out_len);
                0
            }
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_read_range");
        -1
    })
}

/// Returns `FileStat` JSON for `path`, or `"null"` if the path does not exist.
///
/// # Safety
/// `handle` and `path` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_stat_json(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to stat_json");
            return ptr::null_mut();
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().stat(path_str)) {
            Ok(stat) => json_to_c_string(&stat),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_stat_json");
        ptr::null_mut()
    })
}

/// Lists direct children of `path` as a JSON array of `FileStat`.
///
/// # Safety
/// `handle` and `path` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_readdir_json(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to readdir_json",
            );
            return ptr::null_mut();
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().readdir(path_str)) {
            Ok(entries) => json_to_c_string(&entries),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_readdir_json");
        ptr::null_mut()
    })
}

/// Creates a directory at `path` and returns its `FileStat` JSON.
///
/// # Safety
/// `handle` and `path` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_mkdir_json(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    recursive: i32,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to mkdir_json");
            return ptr::null_mut();
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().mkdir(path_str, recursive != 0)) {
            Ok(stat) => json_to_c_string(&stat),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_mkdir_json");
        ptr::null_mut()
    })
}

/// Atomically renames a file or directory. Returns `0` on success, `-1` on error.
///
/// # Safety
/// All pointers must be valid and non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_rename(
    handle: *mut BuckliteVaultHandle,
    old_path: *const c_char,
    new_path: *const c_char,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to rename");
            return -1;
        }
        let Ok(old_s) = (unsafe { read_required_cstr(old_path, "old_path") }) else {
            return -1;
        };
        let Ok(new_s) = (unsafe { read_required_cstr(new_path, "new_path") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().rename(old_s, new_s)) {
            Ok(()) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_rename");
        -1
    })
}

/// Soft-deletes a file. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` and `path` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_unlink(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to unlink");
            return -1;
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().unlink(path_str)) {
            Ok(()) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_unlink");
        -1
    })
}

/// Soft-deletes a directory. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` and `path` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_rmdir(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    recursive: i32,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to rmdir");
            return -1;
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().rmdir(path_str, recursive != 0)) {
            Ok(()) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_rmdir");
        -1
    })
}

/// Opens a streaming reader for `path`.
///
/// # Safety
/// `handle` and `path` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_read_stream_open(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
) -> *mut BuckliteReadStreamHandle {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to read_stream_open",
            );
            return ptr::null_mut();
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.fs().open_read_stream(path_str)) {
            Ok(stream) => Box::into_raw(Box::new(BuckliteReadStreamHandle {
                rt: Arc::clone(&h.rt),
                stream: AsyncMutex::new(stream),
            })),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_read_stream_open");
        ptr::null_mut()
    })
}

/// Reads the next chunk from a read stream.
/// Returns `1` when a chunk was produced, `0` at EOF, `-1` on error.
///
/// # Safety
/// All pointers must be valid and non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_read_stream_next(
    stream: *mut BuckliteReadStreamHandle,
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if stream.is_null() || out_data.is_null() || out_len.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null argument passed to read_stream_next",
            );
            return -1;
        }
        // SAFETY: Validated non-null stream pointer above.
        let s = unsafe { &*stream };
        let next_item = s.rt.block_on(async {
            let mut guard = s.stream.lock().await;
            guard.next().await
        });
        match next_item {
            Some(Ok(chunk)) => {
                bytes_to_out(chunk.to_vec(), out_data, out_len);
                1
            }
            Some(Err(e)) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
            None => 0,
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_read_stream_next");
        -1
    })
}

/// Closes and frees a read stream handle.
///
/// # Safety
/// `stream` must be null or a valid unclosed handle returned by `bucklite_read_stream_open`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_read_stream_close(stream: *mut BuckliteReadStreamHandle) {
    if !stream.is_null() {
        // SAFETY: Reclaims handle allocated via `Box::into_raw` exactly once.
        unsafe { drop(Box::from_raw(stream)) };
    }
}

/// Opens a streaming writer for `path`.
///
/// # Safety
/// `handle` and `path` must be valid; `opts_json` may be null or a valid UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_write_stream_open(
    handle: *mut BuckliteVaultHandle,
    path: *const c_char,
    opts_json: *const c_char,
) -> *mut BuckliteWriteStreamHandle {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to write_stream_open",
            );
            return ptr::null_mut();
        }
        let Ok(path_str) = (unsafe { read_required_cstr(path, "path") }) else {
            return ptr::null_mut();
        };
        let Ok(raw_opts) = (unsafe { read_optional_cstr(opts_json, "opts_json") }) else {
            return ptr::null_mut();
        };
        let Ok(opts) = parse_write_opts(raw_opts) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.vault.fs().open_write_stream(path_str, opts) {
            Ok(stream) => Box::into_raw(Box::new(BuckliteWriteStreamHandle {
                rt: Arc::clone(&h.rt),
                stream: AsyncMutex::new(Some(stream)),
            })),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_write_stream_open");
        ptr::null_mut()
    })
}

/// Writes a chunk to an open write stream. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `stream` must be a valid open handle; `data` must be readable for `len` bytes when `len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_write_stream_write(
    stream: *mut BuckliteWriteStreamHandle,
    data: *const u8,
    len: usize,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if stream.is_null() || (len > 0 && data.is_null()) {
            set_last_error(
                ErrorCode::InvalidInput,
                "null argument passed to write_stream_write",
            );
            return -1;
        }
        // SAFETY: Validated non-null stream pointer above.
        let s = unsafe { &*stream };
        let slice = if len == 0 {
            &[]
        } else {
            // SAFETY: Caller guarantees `data` is valid for `len` bytes.
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        let result = s.rt.block_on(async {
            let mut guard = s.stream.lock().await;
            let Some(ws) = guard.as_mut() else {
                return Err(bucklite::BuckliteError::invalid_input(
                    "write stream already closed",
                ));
            };
            ws.write(slice).await
        });
        match result {
            Ok(()) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_write_stream_write");
        -1
    })
}

/// Finishes and consumes a write stream handle, returning `FileStat` JSON.
/// The handle is ALWAYS freed by this call (even on error).
///
/// # Safety
/// `stream` must be null or a valid unclosed handle returned by `bucklite_write_stream_open`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_write_stream_finish_json(
    stream: *mut BuckliteWriteStreamHandle,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if stream.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null stream passed to write_stream_finish_json",
            );
            return ptr::null_mut();
        }
        // SAFETY: Reclaims handle allocated via `Box::into_raw` exactly once.
        let s = unsafe { Box::from_raw(stream) };
        let result = s.rt.block_on(async {
            let ws = s.stream.lock().await.take();
            match ws {
                Some(ws) => ws.finish().await,
                None => Err(bucklite::BuckliteError::invalid_input(
                    "write stream already closed",
                )),
            }
        });
        match result {
            Ok(stat) => json_to_c_string(&stat),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_write_stream_finish_json",
        );
        ptr::null_mut()
    })
}

/// Aborts and frees an unfinished write stream handle.
///
/// # Safety
/// `stream` must be null or a valid unclosed handle returned by `bucklite_write_stream_open`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_write_stream_abort(stream: *mut BuckliteWriteStreamHandle) {
    if !stream.is_null() {
        // SAFETY: Reclaims handle allocated via `Box::into_raw` exactly once.
        unsafe { drop(Box::from_raw(stream)) };
    }
}

/// Executes a parameterized SQL statement, returning `{ rows_affected, last_insert_rowid }` JSON.
///
/// # Safety
/// `handle` and `sql` must be valid; `params_json` may be null or a valid UTF-8 JSON array.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_db_execute_json(
    handle: *mut BuckliteVaultHandle,
    sql: *const c_char,
    params_json: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to db_execute_json",
            );
            return ptr::null_mut();
        }
        let Ok(sql_str) = (unsafe { read_required_cstr(sql, "sql") }) else {
            return ptr::null_mut();
        };
        let Ok(raw_params) = (unsafe { read_optional_cstr(params_json, "params_json") }) else {
            return ptr::null_mut();
        };
        let Ok(params) = parse_params_json(raw_params) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h
            .rt
            .block_on(h.vault.db().execute(sql_str.to_string(), params))
        {
            Ok(r) => json_to_c_string(&FfiExecuteResult {
                rows_affected: r.rows_affected,
                last_insert_rowid: r.last_insert_rowid,
            }),
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_db_execute_json",
        );
        ptr::null_mut()
    })
}

/// Executes a batch of SQL statements. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` and `sql` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_db_execute_batch(
    handle: *mut BuckliteVaultHandle,
    sql: *const c_char,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to db_execute_batch",
            );
            return -1;
        }
        let Ok(sql_str) = (unsafe { read_required_cstr(sql, "sql") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h
            .rt
            .block_on(h.vault.db().execute_batch(sql_str.to_string()))
        {
            Ok(()) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_db_execute_batch",
        );
        -1
    })
}

/// Executes a parameterized SQL query and returns `{ "columns": [...], "rows": [[...], ...] }` JSON.
///
/// # Safety
/// `handle` and `sql` must be valid; `params_json` may be null or a valid UTF-8 JSON array.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_db_query_json(
    handle: *mut BuckliteVaultHandle,
    sql: *const c_char,
    params_json: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to db_query_json",
            );
            return ptr::null_mut();
        }
        let Ok(sql_str) = (unsafe { read_required_cstr(sql, "sql") }) else {
            return ptr::null_mut();
        };
        let Ok(raw_params) = (unsafe { read_optional_cstr(params_json, "params_json") }) else {
            return ptr::null_mut();
        };
        let Ok(params) = parse_params_json(raw_params) else {
            return ptr::null_mut();
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h
            .rt
            .block_on(h.vault.db().query(sql_str.to_string(), params))
        {
            Ok(rows) => {
                let columns = rows.first().map(|r| r.columns.clone()).unwrap_or_default();
                let encoded_rows: Vec<Vec<JsonValue>> = rows
                    .into_iter()
                    .map(|r| r.values.into_iter().map(sql_value_to_json).collect())
                    .collect();
                json_to_c_string(&FfiQueryResult {
                    columns,
                    rows: encoded_rows,
                })
            }
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_db_query_json");
        ptr::null_mut()
    })
}

/// Enables Mode B HLC change-tracking triggers on a user table. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` and `table_name` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_db_enable_multi_writer_table(
    handle: *mut BuckliteVaultHandle,
    table_name: *const c_char,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null handle passed to db_enable_multi_writer_table",
            );
            return -1;
        }
        let Ok(table) = (unsafe { read_required_cstr(table_name, "table_name") }) else {
            return -1;
        };
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.db().enable_multi_writer_table(table)) {
            Ok(()) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(
            ErrorCode::Internal,
            "panic in bucklite_vault_db_enable_multi_writer_table",
        );
        -1
    })
}

/// Synchronizes the vault with object storage. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be a valid open handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_sync(handle: *mut BuckliteVaultHandle) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_last_error(ErrorCode::InvalidInput, "null handle passed to sync");
            return -1;
        }
        // SAFETY: Validated non-null handle above.
        let h = unsafe { &*handle };
        match h.rt.block_on(h.vault.sync()) {
            Ok(_) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_vault_sync");
        -1
    })
}

/// Closes and frees a vault handle.
///
/// # Safety
/// `handle` must be either null or a pointer returned by `bucklite_vault_open*` not yet closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_vault_close(handle: *mut BuckliteVaultHandle) {
    if !handle.is_null() {
        // SAFETY: Takes ownership back from `Box::into_raw` exactly once.
        let h = unsafe { Box::from_raw(handle) };
        h.vault.close();
        drop(h);
    }
}

/// Test helper: backdates `last_modified_ms` on all objects matching `prefix` in a `memory://` store.
/// Returns the number of updated objects, or `-1` on error.
///
/// # Safety
/// `bucket_uri` must be valid non-null; `prefix` may be null (matches all keys).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_memory_backdate(
    bucket_uri: *const c_char,
    prefix: *const c_char,
    ts_ms: u64,
) -> i64 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let Ok(uri) = (unsafe { read_required_cstr(bucket_uri, "bucket_uri") }) else {
            return -1;
        };
        let Ok(opt_prefix) = (unsafe { read_optional_cstr(prefix, "prefix") }) else {
            return -1;
        };
        let Some((name, uri_prefix)) = parse_memory_uri(uri) else {
            set_last_error(
                ErrorCode::InvalidInput,
                "bucklite_memory_backdate requires a memory:// URI",
            );
            return -1;
        };
        let filter = match opt_prefix {
            Some(p) if !p.is_empty() => p.to_string(),
            _ => uri_prefix,
        };
        let store = get_or_create_memory_store(&name);
        let Ok(rt) = Runtime::new() else {
            set_last_error(ErrorCode::Internal, "runtime init failed");
            return -1;
        };
        match rt.block_on(store.list(&filter)) {
            Ok(items) => {
                let mut count = 0i64;
                for meta in items {
                    if store.set_last_modified_ms(&meta.key, ts_ms) {
                        count += 1;
                    }
                }
                count
            }
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_memory_backdate");
        -1
    })
}

/// Test helper: removes a named `memory://` store from the process registry.
/// Returns `0` on success, `-1` on error.
///
/// # Safety
/// `bucket_uri` must be a valid non-null NUL-terminated UTF-8 string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_memory_reset(bucket_uri: *const c_char) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let Ok(uri) = (unsafe { read_required_cstr(bucket_uri, "bucket_uri") }) else {
            return -1;
        };
        let Some((name, _)) = parse_memory_uri(uri) else {
            set_last_error(
                ErrorCode::InvalidInput,
                "bucklite_memory_reset requires a memory:// URI",
            );
            return -1;
        };
        memory_registry().lock().remove(&name);
        0
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_memory_reset");
        -1
    })
}

/// Test helper: writes raw bytes directly to `key` in a `memory://` store.
/// Returns `0` on success, `-1` on error.
///
/// # Safety
/// `bucket_uri` and `key` must be valid NUL-terminated UTF-8 strings; `data` must be readable for `len` bytes when `len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_memory_put_raw(
    bucket_uri: *const c_char,
    key: *const c_char,
    data: *const u8,
    len: usize,
) -> i32 {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        if len > 0 && data.is_null() {
            set_last_error(
                ErrorCode::InvalidInput,
                "null data passed to memory_put_raw",
            );
            return -1;
        }
        let Ok(uri) = (unsafe { read_required_cstr(bucket_uri, "bucket_uri") }) else {
            return -1;
        };
        let Ok(key_str) = (unsafe { read_required_cstr(key, "key") }) else {
            return -1;
        };
        let Some((name, _)) = parse_memory_uri(uri) else {
            set_last_error(
                ErrorCode::InvalidInput,
                "bucklite_memory_put_raw requires a memory:// URI",
            );
            return -1;
        };
        let slice = if len == 0 {
            &[]
        } else {
            // SAFETY: Caller guarantees `data` is valid for `len` bytes.
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        let store = get_or_create_memory_store(&name);
        let Ok(rt) = Runtime::new() else {
            set_last_error(ErrorCode::Internal, "runtime init failed");
            return -1;
        };
        match rt.block_on(store.put(key_str, bytes::Bytes::copy_from_slice(slice))) {
            Ok(_) => 0,
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                -1
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_memory_put_raw");
        -1
    })
}

/// Test helper: lists keys matching `prefix` inside a `memory://` store as a JSON array of strings.
///
/// # Safety
/// `bucket_uri` must be valid non-null; `prefix` may be null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bucklite_memory_list_json(
    bucket_uri: *const c_char,
    prefix: *const c_char,
) -> *mut c_char {
    clear_last_error();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let Ok(uri) = (unsafe { read_required_cstr(bucket_uri, "bucket_uri") }) else {
            return ptr::null_mut();
        };
        let Ok(opt_prefix) = (unsafe { read_optional_cstr(prefix, "prefix") }) else {
            return ptr::null_mut();
        };
        let Some((name, uri_prefix)) = parse_memory_uri(uri) else {
            set_last_error(
                ErrorCode::InvalidInput,
                "bucklite_memory_list_json requires a memory:// URI",
            );
            return ptr::null_mut();
        };
        let filter = match opt_prefix {
            Some(p) if !p.is_empty() => p.to_string(),
            _ => uri_prefix,
        };
        let store = get_or_create_memory_store(&name);
        let Ok(rt) = Runtime::new() else {
            set_last_error(ErrorCode::Internal, "runtime init failed");
            return ptr::null_mut();
        };
        match rt.block_on(store.list(&filter)) {
            Ok(items) => {
                let keys: Vec<String> = items.into_iter().map(|m| m.key).collect();
                json_to_c_string(&keys)
            }
            Err(e) => {
                set_last_error(e.code(), e.to_string());
                ptr::null_mut()
            }
        }
    }));
    res.unwrap_or_else(|_| {
        set_last_error(ErrorCode::Internal, "panic in bucklite_memory_list_json");
        ptr::null_mut()
    })
}
