use bucklite::{
    BuckliteError, Compression, DurabilityMode, EncryptionAlgorithm, EncryptionKey, ErrorCode,
    FileKind, FileStat, GcOptions, HydrationMode, MemoryStore, ObjectStore, RestoreTarget,
    S3Credentials, SqlValue, SyncMode, Vault, VaultConfig, VfsConflictPolicy, VfsReadStream,
    VfsWriteStream, WriteOptions, open_vault,
};
use futures::StreamExt;
use parking_lot::Mutex;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use tokio::runtime::Runtime;
use tokio::sync::Mutex as AsyncMutex;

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

fn make_bucklite_err(code: &str, message: &str) -> PyErr {
    Python::attach(|py| {
        if let Ok(mod_err) = py.import("bucklite.errors")
            && let Ok(cls) = mod_err.getattr("BuckliteError")
            && let Ok(instance) = cls.call1((code, message))
        {
            return PyErr::from_value(instance);
        }
        PyRuntimeError::new_err(format!("[{code}] {message}"))
    })
}

fn to_py_err(err: BuckliteError) -> PyErr {
    make_bucklite_err(err.code().as_str(), &err.to_string())
}

fn invalid_input(msg: impl Into<String>) -> PyErr {
    make_bucklite_err(ErrorCode::InvalidInput.as_str(), &msg.into())
}

fn parse_sync_mode(s: Option<&str>) -> PyResult<SyncMode> {
    match s.unwrap_or("single_writer") {
        "single_writer" => Ok(SyncMode::SingleWriter),
        "multi_writer" => Ok(SyncMode::MultiWriter),
        other => Err(invalid_input(format!("invalid sync_mode: {other:?}"))),
    }
}

fn parse_durability(s: Option<&str>) -> PyResult<DurabilityMode> {
    match s.unwrap_or("manual") {
        "manual" => Ok(DurabilityMode::Manual),
        "sync_on_commit" => Ok(DurabilityMode::SyncOnCommit),
        other => Err(invalid_input(format!(
            "invalid durability: {other:?} (expected 'manual' or 'sync_on_commit')"
        ))),
    }
}

fn parse_hydration(s: Option<&str>) -> PyResult<HydrationMode> {
    match s.unwrap_or("background") {
        "eager" => Ok(HydrationMode::Eager),
        "background" => Ok(HydrationMode::Background),
        "on_demand" => Ok(HydrationMode::OnDemand),
        other => Err(invalid_input(format!("invalid hydration: {other:?}"))),
    }
}

fn parse_compression(s: Option<&str>) -> PyResult<Compression> {
    match s.unwrap_or("zstd") {
        "zstd" => Ok(Compression::Zstd),
        "none" => Ok(Compression::None),
        other => Err(invalid_input(format!("invalid compression: {other:?}"))),
    }
}

fn parse_vfs_conflict_policy(s: Option<&str>) -> PyResult<VfsConflictPolicy> {
    match s.unwrap_or("lww") {
        "lww" => Ok(VfsConflictPolicy::Lww),
        "conflict_copy" => Ok(VfsConflictPolicy::ConflictCopy),
        other => Err(invalid_input(format!(
            "invalid vfs_conflict_policy: {other:?}"
        ))),
    }
}

fn json_to_py(py: Python<'_>, val: &JsonValue) -> PyResult<Py<PyAny>> {
    match val {
        JsonValue::Null => Ok(py.None()),
        JsonValue::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(PyInt::new(py, i).into_any().unbind())
            } else if let Some(u) = n.as_u64() {
                Ok(PyInt::new(py, u).into_any().unbind())
            } else if let Some(f) = n.as_f64() {
                Ok(PyFloat::new(py, f).into_any().unbind())
            } else {
                Ok(py.None())
            }
        }
        JsonValue::String(s) => Ok(PyString::new(py, s).into_any().unbind()),
        JsonValue::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr {
                list.append(json_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        JsonValue::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

fn stat_to_py(py: Python<'_>, s: FileStat) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("id", s.id)?;
    dict.set_item("path", s.path)?;
    dict.set_item("name", s.name)?;
    dict.set_item(
        "kind",
        match s.kind {
            FileKind::File => "file",
            FileKind::Dir => "dir",
        },
    )?;
    dict.set_item("size", s.size)?;
    dict.set_item("mime_type", s.mime_type)?;
    match s.meta {
        Some(meta) => dict.set_item("meta", json_to_py(py, &meta)?)?,
        None => dict.set_item("meta", py.None())?,
    }
    dict.set_item("created_at", s.created_at)?;
    dict.set_item("updated_at", s.updated_at)?;
    Ok(dict.into_any().unbind())
}

fn py_to_sql_value(obj: &Bound<'_, PyAny>) -> PyResult<SqlValue> {
    if obj.is_none() {
        return Ok(SqlValue::Null);
    }
    // Check bool before int because bool is a subclass of int in Python.
    if obj.is_instance_of::<PyBool>() {
        let b: bool = obj.extract()?;
        return Ok(SqlValue::Integer(if b { 1 } else { 0 }));
    }
    if obj.is_instance_of::<PyInt>() {
        let i: i64 = obj.extract()?;
        return Ok(SqlValue::Integer(i));
    }
    if obj.is_instance_of::<PyFloat>() {
        let f: f64 = obj.extract()?;
        return Ok(SqlValue::Real(f));
    }
    if obj.is_instance_of::<PyString>() {
        let s: String = obj.extract()?;
        return Ok(SqlValue::Text(s));
    }
    if let Ok(b) = obj.extract::<Vec<u8>>() {
        return Ok(SqlValue::Blob(b));
    }
    if let Ok(buf) = PyBuffer::<u8>::get(obj) {
        let bytes = buf.to_vec(obj.py())?;
        return Ok(SqlValue::Blob(bytes));
    }
    Err(invalid_input(format!(
        "unsupported SQL parameter type: {}",
        obj.get_type().name()?
    )))
}

fn parse_sql_params(params: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<SqlValue>> {
    let Some(obj) = params else {
        return Ok(Vec::new());
    };
    if obj.is_none() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for item in obj.try_iter()? {
        let item = item?;
        out.push(py_to_sql_value(&item)?);
    }
    Ok(out)
}

fn sql_value_to_py(py: Python<'_>, val: SqlValue) -> Py<PyAny> {
    match val {
        SqlValue::Null => py.None(),
        SqlValue::Integer(i) => PyInt::new(py, i).into_any().unbind(),
        SqlValue::Real(f) => PyFloat::new(py, f).into_any().unbind(),
        SqlValue::Text(s) => PyString::new(py, &s).into_any().unbind(),
        SqlValue::Blob(b) => PyBytes::new(py, &b).into_any().unbind(),
    }
}

fn extract_bytes_arg(data: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(b) = data.cast::<PyBytes>() {
        return Ok(b.as_bytes().to_vec());
    }
    if let Ok(buf) = PyBuffer::<u8>::get(data) {
        return buf.to_vec(data.py());
    }
    data.extract::<Vec<u8>>()
        .map_err(|e| invalid_input(format!("expected bytes-like object: {e}")))
}

fn build_write_options(
    mime_type: Option<String>,
    meta_json: Option<String>,
    create_parents: Option<bool>,
) -> PyResult<WriteOptions> {
    let meta = match meta_json {
        Some(s) if !s.is_empty() => Some(
            serde_json::from_str::<JsonValue>(&s)
                .map_err(|e| invalid_input(format!("invalid meta_json: {e}")))?,
        ),
        _ => None,
    };
    Ok(WriteOptions {
        mime_type,
        meta,
        create_parents: create_parents.unwrap_or(true),
    })
}

#[pyclass(frozen)]
pub struct NativeReadStream {
    rt: Arc<Runtime>,
    inner: Arc<AsyncMutex<VfsReadStream>>,
}

#[pymethods]
impl NativeReadStream {
    pub fn next_chunk(&self, py: Python<'_>) -> PyResult<Option<Py<PyBytes>>> {
        let rt = Arc::clone(&self.rt);
        let inner = Arc::clone(&self.inner);
        let result = py.detach(move || {
            rt.block_on(async {
                let mut guard = inner.lock().await;
                guard.next().await
            })
        });
        match result {
            Some(Ok(bytes)) => Ok(Some(PyBytes::new(py, &bytes).unbind())),
            Some(Err(e)) => Err(to_py_err(e)),
            None => Ok(None),
        }
    }
}

#[pyclass(frozen)]
pub struct NativeWriteStream {
    rt: Arc<Runtime>,
    inner: Arc<AsyncMutex<Option<VfsWriteStream>>>,
}

#[pymethods]
impl NativeWriteStream {
    pub fn write(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let buf = extract_bytes_arg(data)?;
        let rt = Arc::clone(&self.rt);
        let inner = Arc::clone(&self.inner);
        let res = py.detach(move || {
            rt.block_on(async {
                let mut guard = inner.lock().await;
                let Some(ws) = guard.as_mut() else {
                    return Err(BuckliteError::invalid_input("write stream already closed"));
                };
                ws.write(&buf).await
            })
        });
        res.map_err(to_py_err)
    }

    pub fn finish(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let rt = Arc::clone(&self.rt);
        let inner = Arc::clone(&self.inner);
        let res = py.detach(move || {
            rt.block_on(async {
                let ws = inner.lock().await.take();
                match ws {
                    Some(ws) => ws.finish().await,
                    None => Err(BuckliteError::invalid_input("write stream already closed")),
                }
            })
        });
        let stat = res.map_err(to_py_err)?;
        stat_to_py(py, stat)
    }

    pub fn abort(&self, py: Python<'_>) {
        let rt = Arc::clone(&self.rt);
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            rt.block_on(async {
                let _ = inner.lock().await.take();
            });
        });
    }
}

#[pyclass(frozen)]
pub struct NativeVault {
    rt: Arc<Runtime>,
    inner: Arc<Vault>,
}

#[pymethods]
impl NativeVault {
    pub fn format(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let f = self.inner.format();
        let dict = PyDict::new(py);
        dict.set_item("spec_version", f.spec_version)?;
        dict.set_item("hash_algo", f.hash_algo.clone())?;
        dict.set_item("fs_chunk_size", f.fs_chunk_size)?;
        dict.set_item("db_page_size", f.db_page_size)?;
        dict.set_item("db_block_pages", f.db_block_pages)?;
        dict.set_item(
            "compression",
            match f.compression {
                Compression::Zstd => "zstd",
                Compression::None => "none",
            },
        )?;
        dict.set_item(
            "sync_mode",
            match f.sync_mode {
                SyncMode::SingleWriter => "single_writer",
                SyncMode::MultiWriter => "multi_writer",
            },
        )?;
        match &f.encryption {
            Some(enc) => {
                let ed = PyDict::new(py);
                ed.set_item(
                    "algorithm",
                    match enc.algorithm {
                        EncryptionAlgorithm::Aes256GcmBke1 => "aes256_gcm_bke1",
                    },
                )?;
                ed.set_item("key_id", enc.key_id.clone())?;
                dict.set_item("encryption", ed)?;
            }
            None => dict.set_item("encryption", py.None())?,
        }
        Ok(dict.into_any().unbind())
    }

    pub fn hydration_status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let s = self.inner.hydration_status();
        let dict = PyDict::new(py);
        dict.set_item("total_live_blocks", s.total_live_blocks)?;
        dict.set_item("hydrated_blocks", s.hydrated_blocks)?;
        dict.set_item("is_complete", s.is_complete)?;
        Ok(dict.into_any().unbind())
    }

    pub fn wait_for_hydration(&self, py: Python<'_>) {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        py.detach(move || {
            rt.block_on(vault.wait_for_hydration());
        });
    }

    pub fn sync(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let r = py
            .detach(move || rt.block_on(vault.sync()))
            .map_err(to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item("pushed_tx_count", r.pushed_tx_count)?;
        dict.set_item("pulled_tx_count", r.pulled_tx_count)?;
        dict.set_item("current_tx_id", r.current_txid)?;
        dict.set_item("merged_peer_nodes", r.merged_peer_nodes)?;
        Ok(dict.into_any().unbind())
    }

    pub fn list_restore_points(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let points = py
            .detach(move || rt.block_on(vault.list_restore_points()))
            .map_err(to_py_err)?;
        let list = PyList::empty(py);
        for p in points {
            let d = PyDict::new(py);
            d.set_item("txid", p.txid)?;
            d.set_item("min_tx", p.min_tx)?;
            d.set_item("timestamp_ms", p.timestamp_ms)?;
            d.set_item("is_snapshot", p.is_snapshot)?;
            d.set_item("page_count", p.page_count)?;
            d.set_item("key", p.key)?;
            list.append(d)?;
        }
        Ok(list.into_any().unbind())
    }

    #[pyo3(signature = (txid=None, timestamp_ms=None))]
    pub fn restore(
        &self,
        py: Python<'_>,
        txid: Option<u64>,
        timestamp_ms: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let target = match (txid, timestamp_ms) {
            (Some(t), None) => RestoreTarget::TxId(t),
            (None, Some(ts)) => RestoreTarget::TimestampMs(ts),
            _ => {
                return Err(invalid_input(
                    "restore requires exactly one of txid or timestamp_ms",
                ));
            }
        };
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let r = py
            .detach(move || rt.block_on(vault.restore(target)))
            .map_err(to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item("restored_from_txid", r.restored_from_txid)?;
        dict.set_item("new_txid", r.new_txid)?;
        dict.set_item("epoch", r.epoch)?;
        dict.set_item("page_count", r.page_count)?;
        Ok(dict.into_any().unbind())
    }

    #[pyo3(signature = (compaction_threshold=None, force_compaction=None, retention_window_ms=None, grace_period_ms=None, write_audit_log=None))]
    pub fn compact_and_gc(
        &self,
        py: Python<'_>,
        compaction_threshold: Option<usize>,
        force_compaction: Option<bool>,
        retention_window_ms: Option<u64>,
        grace_period_ms: Option<u64>,
        write_audit_log: Option<bool>,
    ) -> PyResult<Py<PyAny>> {
        let defaults = GcOptions::default();
        let opts = GcOptions {
            compaction_threshold,
            force_compaction: force_compaction.unwrap_or(defaults.force_compaction),
            retention_window_ms: retention_window_ms.unwrap_or(defaults.retention_window_ms),
            grace_period_ms: grace_period_ms.unwrap_or(defaults.grace_period_ms),
            write_audit_log: write_audit_log.unwrap_or(defaults.write_audit_log),
        };
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let r = py
            .detach(move || rt.block_on(vault.compact_and_gc(opts)))
            .map_err(to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item("compacted", r.compacted)?;
        dict.set_item("snapshot_tx_id", r.snapshot_txid)?;
        dict.set_item("deleted_segments", r.deleted_segments)?;
        dict.set_item("scanned_chunks", r.scanned_chunks)?;
        dict.set_item("live_chunks", r.live_chunks)?;
        dict.set_item("deleted_chunks", r.deleted_chunks)?;
        dict.set_item("reclaimed_bytes", r.reclaimed_bytes)?;
        Ok(dict.into_any().unbind())
    }

    pub fn close(&self, py: Python<'_>) {
        let vault = Arc::clone(&self.inner);
        py.detach(move || {
            vault.close();
        });
    }

    #[pyo3(signature = (path, data, mime_type=None, meta_json=None, create_parents=None))]
    pub fn fs_write_file(
        &self,
        py: Python<'_>,
        path: String,
        data: &Bound<'_, PyAny>,
        mime_type: Option<String>,
        meta_json: Option<String>,
        create_parents: Option<bool>,
    ) -> PyResult<Py<PyAny>> {
        let buf = extract_bytes_arg(data)?;
        let opts = build_write_options(mime_type, meta_json, create_parents)?;
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let stat = py
            .detach(move || rt.block_on(vault.fs().write_file(&path, &buf, opts)))
            .map_err(to_py_err)?;
        stat_to_py(py, stat)
    }

    pub fn fs_read_file(&self, py: Python<'_>, path: String) -> PyResult<Py<PyBytes>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let bytes = py
            .detach(move || rt.block_on(vault.fs().read_file(&path)))
            .map_err(to_py_err)?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    pub fn fs_read_range(
        &self,
        py: Python<'_>,
        path: String,
        offset: u64,
        length: u64,
    ) -> PyResult<Py<PyBytes>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let bytes = py
            .detach(move || rt.block_on(vault.fs().read_range(&path, offset, length)))
            .map_err(to_py_err)?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    pub fn fs_open_read_stream(&self, py: Python<'_>, path: String) -> PyResult<NativeReadStream> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let stream = py
            .detach(move || rt.block_on(vault.fs().open_read_stream(&path)))
            .map_err(to_py_err)?;
        Ok(NativeReadStream {
            rt: Arc::clone(&self.rt),
            inner: Arc::new(AsyncMutex::new(stream)),
        })
    }

    #[pyo3(signature = (path, mime_type=None, meta_json=None, create_parents=None))]
    pub fn fs_open_write_stream(
        &self,
        path: String,
        mime_type: Option<String>,
        meta_json: Option<String>,
        create_parents: Option<bool>,
    ) -> PyResult<NativeWriteStream> {
        let opts = build_write_options(mime_type, meta_json, create_parents)?;
        let stream = self
            .inner
            .fs()
            .open_write_stream(&path, opts)
            .map_err(to_py_err)?;
        Ok(NativeWriteStream {
            rt: Arc::clone(&self.rt),
            inner: Arc::new(AsyncMutex::new(Some(stream))),
        })
    }

    pub fn fs_stat(&self, py: Python<'_>, path: String) -> PyResult<Option<Py<PyAny>>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let stat = py
            .detach(move || rt.block_on(vault.fs().stat(&path)))
            .map_err(to_py_err)?;
        match stat {
            Some(s) => Ok(Some(stat_to_py(py, s)?)),
            None => Ok(None),
        }
    }

    pub fn fs_readdir(&self, py: Python<'_>, path: String) -> PyResult<Py<PyAny>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let items = py
            .detach(move || rt.block_on(vault.fs().readdir(&path)))
            .map_err(to_py_err)?;
        let list = PyList::empty(py);
        for item in items {
            list.append(stat_to_py(py, item)?)?;
        }
        Ok(list.into_any().unbind())
    }

    #[pyo3(signature = (path, recursive=false))]
    pub fn fs_mkdir(&self, py: Python<'_>, path: String, recursive: bool) -> PyResult<Py<PyAny>> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let stat = py
            .detach(move || rt.block_on(vault.fs().mkdir(&path, recursive)))
            .map_err(to_py_err)?;
        stat_to_py(py, stat)
    }

    pub fn fs_rename(&self, py: Python<'_>, old_path: String, new_path: String) -> PyResult<()> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        py.detach(move || rt.block_on(vault.fs().rename(&old_path, &new_path)))
            .map_err(to_py_err)
    }

    pub fn fs_unlink(&self, py: Python<'_>, path: String) -> PyResult<()> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        py.detach(move || rt.block_on(vault.fs().unlink(&path)))
            .map_err(to_py_err)
    }

    #[pyo3(signature = (path, recursive=false))]
    pub fn fs_rmdir(&self, py: Python<'_>, path: String, recursive: bool) -> PyResult<()> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        py.detach(move || rt.block_on(vault.fs().rmdir(&path, recursive)))
            .map_err(to_py_err)
    }

    pub fn db_enable_multi_writer_table(&self, py: Python<'_>, table_name: String) -> PyResult<()> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        py.detach(move || rt.block_on(vault.db().enable_multi_writer_table(&table_name)))
            .map_err(to_py_err)
    }

    #[pyo3(signature = (sql, params=None))]
    pub fn db_execute(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let sql_params = parse_sql_params(params)?;
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let r = py
            .detach(move || rt.block_on(vault.db().execute(sql, sql_params)))
            .map_err(to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item("rows_affected", r.rows_affected)?;
        dict.set_item("last_insert_rowid", r.last_insert_rowid)?;
        Ok(dict.into_any().unbind())
    }

    pub fn db_execute_batch(&self, py: Python<'_>, sql: String) -> PyResult<()> {
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        py.detach(move || rt.block_on(vault.db().execute_batch(sql)))
            .map_err(to_py_err)
    }

    #[pyo3(signature = (sql, params=None))]
    pub fn db_query(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let sql_params = parse_sql_params(params)?;
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let rows = py
            .detach(move || rt.block_on(vault.db().query(sql, sql_params)))
            .map_err(to_py_err)?;
        let list = PyList::empty(py);
        for row in rows {
            let dict = PyDict::new(py);
            for (col, val) in row.columns.into_iter().zip(row.values.into_iter()) {
                dict.set_item(col, sql_value_to_py(py, val))?;
            }
            list.append(dict)?;
        }
        Ok(list.into_any().unbind())
    }

    #[pyo3(signature = (sql, params=None))]
    pub fn db_query_raw(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(Vec<String>, Py<PyAny>)> {
        let sql_params = parse_sql_params(params)?;
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let rows = py
            .detach(move || rt.block_on(vault.db().query(sql, sql_params)))
            .map_err(to_py_err)?;
        let columns = rows.first().map(|r| r.columns.clone()).unwrap_or_default();
        let out_rows = PyList::empty(py);
        for row in rows {
            let vals = PyList::empty(py);
            for val in row.values {
                vals.append(sql_value_to_py(py, val))?;
            }
            out_rows.append(vals)?;
        }
        Ok((columns, out_rows.into_any().unbind()))
    }

    #[pyo3(signature = (sql, params=None))]
    pub fn db_query_one(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<Py<PyAny>>> {
        let sql_params = parse_sql_params(params)?;
        let rt = Arc::clone(&self.rt);
        let vault = Arc::clone(&self.inner);
        let row = py
            .detach(move || rt.block_on(vault.db().query_one(sql, sql_params)))
            .map_err(to_py_err)?;
        match row {
            Some(r) => {
                let dict = PyDict::new(py);
                for (col, val) in r.columns.into_iter().zip(r.values.into_iter()) {
                    dict.set_item(col, sql_value_to_py(py, val))?;
                }
                Ok(Some(dict.into_any().unbind()))
            }
            None => Ok(None),
        }
    }
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (
    bucket,
    *,
    endpoint=None,
    region=None,
    access_key_id=None,
    secret_access_key=None,
    session_token=None,
    sync_mode=None,
    hydration=None,
    durability=None,
    encryption_key=None,
    encryption_key_id=None,
    local_cache_dir=None,
    max_cache_bytes=None,
    read_only=false,
    node_id=None,
    fs_chunk_size=None,
    db_page_size=None,
    db_block_pages=None,
    compression=None,
    compaction_threshold=None,
    vfs_conflict_policy=None,
    auto_sync_interval_ms=None,
))]
pub fn open_native_vault(
    py: Python<'_>,
    bucket: String,
    endpoint: Option<String>,
    region: Option<String>,
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    session_token: Option<String>,
    sync_mode: Option<String>,
    hydration: Option<String>,
    durability: Option<String>,
    encryption_key: Option<String>,
    encryption_key_id: Option<String>,
    local_cache_dir: Option<String>,
    max_cache_bytes: Option<usize>,
    read_only: bool,
    node_id: Option<String>,
    fs_chunk_size: Option<u32>,
    db_page_size: Option<u32>,
    db_block_pages: Option<u32>,
    compression: Option<String>,
    compaction_threshold: Option<usize>,
    vfs_conflict_policy: Option<String>,
    auto_sync_interval_ms: Option<u64>,
) -> PyResult<NativeVault> {
    let mut cfg = if let Some((name, prefix)) = parse_memory_uri(&bucket) {
        let store: Arc<dyn ObjectStore> = get_or_create_memory_store(&name);
        if prefix.is_empty() {
            VaultConfig::with_store(store)
        } else {
            VaultConfig::with_store_prefix(store, prefix)
        }
    } else {
        VaultConfig::from_uri(bucket).map_err(to_py_err)?
    };

    if let Some(ep) = endpoint {
        cfg = cfg.endpoint(ep);
    }
    if let Some(reg) = region {
        cfg = cfg.region(reg);
    }
    if let (Some(ak), Some(sk)) = (access_key_id, secret_access_key) {
        cfg = cfg.credentials(S3Credentials {
            access_key_id: ak,
            secret_access_key: sk,
            session_token,
        });
    }
    cfg = cfg
        .sync_mode(parse_sync_mode(sync_mode.as_deref())?)
        .hydration(parse_hydration(hydration.as_deref())?)
        .durability(parse_durability(durability.as_deref())?)
        .compression(parse_compression(compression.as_deref())?)
        .vfs_conflict_policy(parse_vfs_conflict_policy(vfs_conflict_policy.as_deref())?)
        .read_only(read_only);

    if let Some(raw_key) = encryption_key {
        let key = EncryptionKey::parse(&raw_key).map_err(to_py_err)?;
        cfg = cfg.encryption_key(key);
    }
    if let Some(key_id) = encryption_key_id {
        cfg = cfg.encryption_key_id(key_id);
    }

    if let Some(dir) = local_cache_dir {
        cfg = cfg.local_cache_dir(dir);
    }
    if let Some(max_bytes) = max_cache_bytes {
        cfg = cfg.max_cache_bytes(max_bytes);
    }
    if let Some(nid) = node_id {
        cfg = cfg.node_id(nid);
    }
    if let Some(cs) = fs_chunk_size {
        cfg = cfg.fs_chunk_size(cs);
    }
    if let Some(ps) = db_page_size {
        cfg = cfg.db_page_size(ps);
    }
    if let Some(bp) = db_block_pages {
        cfg = cfg.db_block_pages(bp);
    }
    if let Some(ct) = compaction_threshold {
        cfg = cfg.compaction_threshold(ct);
    }
    if let Some(ms) = auto_sync_interval_ms {
        cfg = cfg.auto_sync_interval_ms(ms);
    }

    let rt = Arc::new(
        Runtime::new().map_err(|e| make_bucklite_err("ERR_INTERNAL", &format!("runtime: {e}")))?,
    );
    let rt_clone = Arc::clone(&rt);
    let vault = py
        .detach(move || rt_clone.block_on(open_vault(cfg)))
        .map_err(to_py_err)?;

    Ok(NativeVault {
        rt,
        inner: Arc::new(vault),
    })
}

#[pyfunction]
#[pyo3(signature = (bucket, prefix="", ts_ms=1000))]
pub fn _memory_backdate(py: Python<'_>, bucket: String, prefix: &str, ts_ms: u64) -> PyResult<u64> {
    let Some((name, uri_prefix)) = parse_memory_uri(&bucket) else {
        return Err(invalid_input("_memory_backdate requires a memory:// URI"));
    };
    let filter = if prefix.is_empty() {
        uri_prefix
    } else {
        prefix.to_string()
    };
    let store = get_or_create_memory_store(&name);
    let rt = Runtime::new().map_err(|e| make_bucklite_err("ERR_INTERNAL", &e.to_string()))?;
    let items = py
        .detach(move || rt.block_on(store.list(&filter)))
        .map_err(to_py_err)?;
    let store = get_or_create_memory_store(&name);
    let mut updated = 0u64;
    for meta in items {
        if store.set_last_modified_ms(&meta.key, ts_ms) {
            updated += 1;
        }
    }
    Ok(updated)
}

#[pyfunction]
pub fn _memory_reset(bucket: String) -> PyResult<()> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_input("_memory_reset requires a memory:// URI"));
    };
    memory_registry().lock().remove(&name);
    Ok(())
}

#[pyfunction]
pub fn _memory_put_raw(
    py: Python<'_>,
    bucket: String,
    key: String,
    data: &Bound<'_, PyAny>,
) -> PyResult<()> {
    let Some((name, _)) = parse_memory_uri(&bucket) else {
        return Err(invalid_input("_memory_put_raw requires a memory:// URI"));
    };
    let buf = extract_bytes_arg(data)?;
    let store = get_or_create_memory_store(&name);
    let rt = Runtime::new().map_err(|e| make_bucklite_err("ERR_INTERNAL", &e.to_string()))?;
    py.detach(move || rt.block_on(store.put(&key, buf.into())))
        .map_err(to_py_err)?;
    Ok(())
}

#[pyfunction]
#[pyo3(signature = (bucket, prefix=""))]
pub fn _memory_list(py: Python<'_>, bucket: String, prefix: &str) -> PyResult<Vec<String>> {
    let Some((name, uri_prefix)) = parse_memory_uri(&bucket) else {
        return Err(invalid_input("_memory_list requires a memory:// URI"));
    };
    let filter = if prefix.is_empty() {
        uri_prefix
    } else {
        prefix.to_string()
    };
    let store = get_or_create_memory_store(&name);
    let rt = Runtime::new().map_err(|e| make_bucklite_err("ERR_INTERNAL", &e.to_string()))?;
    let items = py
        .detach(move || rt.block_on(store.list(&filter)))
        .map_err(to_py_err)?;
    Ok(items.into_iter().map(|m| m.key).collect())
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeVault>()?;
    m.add_class::<NativeReadStream>()?;
    m.add_class::<NativeWriteStream>()?;
    m.add_function(wrap_pyfunction!(open_native_vault, m)?)?;
    m.add_function(wrap_pyfunction!(_memory_backdate, m)?)?;
    m.add_function(wrap_pyfunction!(_memory_reset, m)?)?;
    m.add_function(wrap_pyfunction!(_memory_put_raw, m)?)?;
    m.add_function(wrap_pyfunction!(_memory_list, m)?)?;
    Ok(())
}
