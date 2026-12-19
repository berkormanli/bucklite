//! Mode B: Multi-Writer CRDT / HLC logical change-set engine.
//!
//! Implements:
//! - Internal oplog, cell clock, peer watermark, redirect, and deferred-op tables
//! - Custom SQLite scalar function `bucklite_hlc_tick()` backed by a shared `Hlc`
//! - Idempotent trigger generation for user tables and `_vfs_nodes` / `_vfs_chunks`
//! - Per-node prefix push (`db/changes/<node_id>/` + `manifests/nodes/<node_id>.json`)
//! - Contention-free pull & deterministic cell-level LWW merge
//! - Deterministic VFS path conflict resolution (`lww` and `conflict_copy`)

use crate::types::SyncResult;
use bucklite_core::keys::{change_key, node_manifest_key, nodes_manifest_prefix};
use bucklite_core::{
    BuckliteError, CellValue, ChangeBatch, ChangeOp, ChangeRef, Compression, Hlc, NodeManifest,
    Result, VfsConflictPolicy, decode_chg, encode_chg,
};
use bucklite_storage::{ConditionalGet, ObjectStore, now_unix_ms};
use bytes::Bytes;
use parking_lot::Mutex;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension, ToSql, Transaction, params, params_from_iter};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

const DELETED_COL: &str = "__deleted";

/// Internal schema required for Mode B multi-writer tracking and merging.
pub const MODE_B_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS _bucklite_sync_state (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS _sync_oplog (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name TEXT NOT NULL,
  pk_json    TEXT NOT NULL,
  col_name   TEXT NOT NULL,
  val_type   TEXT NOT NULL,
  val_int    INTEGER,
  val_real   REAL,
  val_text   TEXT,
  val_blob   BLOB,
  hlc        TEXT NOT NULL,
  tombstone  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS _bucklite_cell_clocks (
  table_name TEXT NOT NULL,
  pk_json    TEXT NOT NULL,
  col_name   TEXT NOT NULL,
  hlc        TEXT NOT NULL,
  val_type   TEXT NOT NULL,
  val_int    INTEGER,
  val_real   REAL,
  val_text   TEXT,
  val_blob   BLOB,
  tombstone  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (table_name, pk_json, col_name)
);

CREATE TABLE IF NOT EXISTS _bucklite_peer_watermarks (
  node_id  TEXT PRIMARY KEY,
  last_seq INTEGER NOT NULL,
  etag     TEXT
);

CREATE TABLE IF NOT EXISTS _bucklite_tracked_tables (
  table_name      TEXT PRIMARY KEY,
  pk_cols_json    TEXT NOT NULL,
  value_cols_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS _bucklite_dir_redirects (
  loser_id  TEXT PRIMARY KEY,
  winner_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS _bucklite_pending_ops (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name TEXT NOT NULL,
  pk_json    TEXT NOT NULL,
  col_name   TEXT NOT NULL,
  val_cbor   BLOB NOT NULL,
  hlc        TEXT NOT NULL,
  tombstone  INTEGER NOT NULL
);
"#;

/// Shared HLC state registered with the SQLite connection's `bucklite_hlc_tick()` function.
#[derive(Debug, Clone)]
pub struct ModeBState {
    pub node_id: String,
    pub hlc: Arc<Mutex<Hlc>>,
    pub policy: VfsConflictPolicy,
}

impl ModeBState {
    pub fn new(node_id: String, policy: VfsConflictPolicy) -> Self {
        let now = now_unix_ms();
        Self {
            hlc: Arc::new(Mutex::new(Hlc::new(now, 0, node_id.clone()))),
            node_id,
            policy,
        }
    }
}

/// Registers the non-deterministic `bucklite_hlc_tick()` SQLite scalar function.
pub fn register_hlc_function(conn: &Connection, state: &ModeBState) -> Result<()> {
    let hlc = Arc::clone(&state.hlc);
    conn.create_scalar_function(
        "bucklite_hlc_tick",
        0,
        FunctionFlags::SQLITE_UTF8,
        move |_| {
            let next = hlc.lock().tick(now_unix_ms());
            Ok(next.to_string())
        },
    )
    .map_err(|e| BuckliteError::sqlite(format!("failed to register bucklite_hlc_tick: {e}")))
}

/// Initializes Mode B internal tables and loads any persisted HLC state.
pub fn init_mode_b_schema(conn: &Connection, state: &ModeBState) -> Result<()> {
    conn.execute_batch(MODE_B_SCHEMA_SQL)
        .map_err(|e| BuckliteError::sqlite(format!("mode B schema init failed: {e}")))?;

    let saved_node: Option<String> = get_state(conn, "node_id")?;
    if saved_node.is_none() {
        set_state(conn, "node_id", &state.node_id)?;
    }
    if get_state(conn, "hlc_wall_ms")?.is_none() {
        let h = state.hlc.lock().clone();
        set_state(conn, "hlc_wall_ms", &h.wall_ms.to_string())?;
        set_state(conn, "hlc_counter", &h.counter.to_string())?;
    } else {
        let wall: u64 = get_state(conn, "hlc_wall_ms")?
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let ctr: u16 = get_state(conn, "hlc_counter")?
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let mut guard = state.hlc.lock();
        if wall > guard.wall_ms || (wall == guard.wall_ms && ctr > guard.counter) {
            guard.wall_ms = wall;
            guard.counter = ctr;
        }
    }
    if get_state(conn, "local_seq")?.is_none() {
        set_state(conn, "local_seq", "0")?;
    }
    set_state(conn, "applying_remote", "0")?;
    Ok(())
}

fn get_state(conn: &Connection, key: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT value FROM _bucklite_sync_state WHERE key = ?1",
        [key],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| BuckliteError::sqlite(format!("sync state read failed: {e}")))
}

fn set_state(conn: &Connection, key: &str, value: &str) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO _bucklite_sync_state (key, value) VALUES (?1, ?2)",
        params![key, value],
    )
    .map_err(|e| BuckliteError::sqlite(format!("sync state write failed: {e}")))?;
    Ok(())
}

fn persist_hlc(conn: &Connection, state: &ModeBState) -> Result<()> {
    let h = state.hlc.lock().clone();
    set_state(conn, "hlc_wall_ms", &h.wall_ms.to_string())?;
    set_state(conn, "hlc_counter", &h.counter.to_string())?;
    Ok(())
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn trigger_ident(prefix: &str, table: &str, suffix: &str) -> String {
    let sanitize = |s: &str| {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect::<String>()
    };
    quote_ident(&format!(
        "_bl_{prefix}_{}_{}",
        sanitize(table),
        sanitize(suffix)
    ))
}

fn table_schema_info(conn: &Connection, table_name: &str) -> Result<(Vec<String>, Vec<String>)> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({})", quote_ident(table_name)))
        .map_err(|e| BuckliteError::sqlite(format!("table_info failed: {e}")))?;
    let mut pk_cols: Vec<(i64, String)> = Vec::new();
    let mut value_cols: Vec<String> = Vec::new();
    let rows = stmt
        .query_map([], |r| {
            let name: String = r.get(1)?;
            let pk: i64 = r.get(5)?;
            Ok((name, pk))
        })
        .map_err(|e| BuckliteError::sqlite(format!("table_info query failed: {e}")))?;
    for row in rows {
        let (name, pk) =
            row.map_err(|e| BuckliteError::sqlite(format!("table_info row failed: {e}")))?;
        if pk > 0 {
            pk_cols.push((pk, name));
        } else {
            value_cols.push(name);
        }
    }
    if pk_cols.is_empty() && value_cols.is_empty() {
        return Err(BuckliteError::not_found(format!(
            "table not found: {table_name}"
        )));
    }
    if pk_cols.is_empty() {
        return Err(BuckliteError::invalid_input(format!(
            "table {table_name:?} must declare an explicit PRIMARY KEY for multi_writer sync"
        )));
    }
    pk_cols.sort_by_key(|(ord, _)| *ord);
    Ok((pk_cols.into_iter().map(|(_, n)| n).collect(), value_cols))
}

fn pk_json_expr(row_alias: &str, pk_cols: &[String]) -> String {
    let args: Vec<String> = pk_cols
        .iter()
        .map(|c| format!("{row_alias}.{}", quote_ident(c)))
        .collect();
    format!("json_array({})", args.join(", "))
}

fn typed_val_exprs(row_alias: &str, col: &str) -> String {
    let q = format!("{row_alias}.{}", quote_ident(col));
    format!(
        "typeof({q}), \
         CASE WHEN typeof({q}) = 'integer' THEN {q} ELSE NULL END, \
         CASE WHEN typeof({q}) = 'real' THEN {q} ELSE NULL END, \
         CASE WHEN typeof({q}) = 'text' THEN {q} ELSE NULL END, \
         CASE WHEN typeof({q}) = 'blob' THEN {q} ELSE NULL END"
    )
}

fn sql_record_op(
    table_esc: &str,
    pk_expr: &str,
    col_esc: &str,
    val_exprs: &str,
    tombstone: i32,
) -> String {
    format!(
        "INSERT INTO _sync_oplog (table_name, pk_json, col_name, val_type, val_int, val_real, val_text, val_blob, hlc, tombstone) \
         VALUES ('{table_esc}', {pk_expr}, '{col_esc}', {val_exprs}, bucklite_hlc_tick(), {tombstone});\n\
         INSERT OR REPLACE INTO _bucklite_cell_clocks (table_name, pk_json, col_name, hlc, val_type, val_int, val_real, val_text, val_blob, tombstone) \
         VALUES ('{table_esc}', {pk_expr}, '{col_esc}', \
                 (SELECT hlc FROM _sync_oplog ORDER BY id DESC LIMIT 1), \
                 {val_exprs}, {tombstone});"
    )
}

/// Enables Mode B HLC change-tracking triggers on `table_name` and drains any deferred remote ops.
pub fn enable_multi_writer_table(
    conn: &mut Connection,
    state: &ModeBState,
    table_name: &str,
) -> Result<()> {
    let (pk_cols, value_cols) = table_schema_info(conn, table_name)?;
    let pk_json = serde_json::to_string(&pk_cols)
        .map_err(|e| BuckliteError::internal(format!("pk cols serialize failed: {e}")))?;
    let val_json = serde_json::to_string(&value_cols)
        .map_err(|e| BuckliteError::internal(format!("value cols serialize failed: {e}")))?;

    conn.execute(
        "INSERT OR REPLACE INTO _bucklite_tracked_tables (table_name, pk_cols_json, value_cols_json) \
         VALUES (?1, ?2, ?3)",
        params![table_name, pk_json, val_json],
    )
    .map_err(|e| BuckliteError::sqlite(format!("tracked table record failed: {e}")))?;

    let table_esc = table_name.replace('\'', "''");
    let q_table = quote_ident(table_name);
    let new_pk = pk_json_expr("NEW", &pk_cols);
    let old_pk = pk_json_expr("OLD", &pk_cols);
    let guard = "WHEN (SELECT value FROM _bucklite_sync_state WHERE key = 'applying_remote') = '0'";

    // AFTER INSERT trigger: emit __deleted = 0 plus every non-PK column.
    let mut insert_body = String::new();
    insert_body.push_str(&sql_record_op(
        &table_esc,
        &new_pk,
        DELETED_COL,
        "'null', NULL, NULL, NULL, NULL",
        0,
    ));
    insert_body.push('\n');
    for col in &value_cols {
        let col_esc = col.replace('\'', "''");
        let val_exprs = typed_val_exprs("NEW", col);
        insert_body.push_str(&sql_record_op(&table_esc, &new_pk, &col_esc, &val_exprs, 0));
        insert_body.push('\n');
    }
    let ins_trig = trigger_ident("ins", table_name, "all");
    conn.execute_batch(&format!(
        "CREATE TRIGGER IF NOT EXISTS {ins_trig} AFTER INSERT ON {q_table}\n\
         {guard}\n\
         BEGIN\n{insert_body}END;"
    ))
    .map_err(|e| BuckliteError::sqlite(format!("insert trigger failed for {table_name}: {e}")))?;

    // AFTER UPDATE OF <col> triggers: one per non-PK column.
    for col in &value_cols {
        let col_esc = col.replace('\'', "''");
        let q_col = quote_ident(col);
        let val_exprs = typed_val_exprs("NEW", col);
        let upd_body = sql_record_op(&table_esc, &new_pk, &col_esc, &val_exprs, 0);
        let upd_trig = trigger_ident("upd", table_name, col);
        conn.execute_batch(&format!(
            "CREATE TRIGGER IF NOT EXISTS {upd_trig} AFTER UPDATE OF {q_col} ON {q_table}\n\
             {guard} AND OLD.{q_col} IS NOT NEW.{q_col}\n\
             BEGIN\n{upd_body}\nEND;"
        ))
        .map_err(|e| {
            BuckliteError::sqlite(format!("update trigger failed for {table_name}.{col}: {e}"))
        })?;
    }

    // AFTER DELETE trigger: emit __deleted = 1 tombstone.
    let del_body = sql_record_op(
        &table_esc,
        &old_pk,
        DELETED_COL,
        "'null', NULL, NULL, NULL, NULL",
        1,
    );
    let del_trig = trigger_ident("del", table_name, "all");
    conn.execute_batch(&format!(
        "CREATE TRIGGER IF NOT EXISTS {del_trig} AFTER DELETE ON {q_table}\n\
         {guard}\n\
         BEGIN\n{del_body}\nEND;"
    ))
    .map_err(|e| BuckliteError::sqlite(format!("delete trigger failed for {table_name}: {e}")))?;

    // Drain any deferred remote ops that arrived before this table was tracked.
    let pending = load_pending_ops_for_table(conn, table_name)?;
    if !pending.is_empty() {
        let ops: Vec<ChangeOp> = pending.iter().map(|(_, op)| op.clone()).collect();
        let ids: Vec<i64> = pending.iter().map(|(id, _)| *id).collect();
        let tx = conn.transaction().map_err(|e| {
            BuckliteError::sqlite(format!("BEGIN failed draining pending ops: {e}"))
        })?;
        set_state(&tx, "applying_remote", "1")?;
        let apply_res = (|| -> Result<()> {
            apply_ops_in_tx(&tx, state, &ops)?;
            for id in ids {
                tx.execute("DELETE FROM _bucklite_pending_ops WHERE id = ?1", [id])
                    .map_err(|e| BuckliteError::sqlite(format!("pending delete failed: {e}")))?;
            }
            persist_hlc(&tx, state)?;
            Ok(())
        })();
        set_state(&tx, "applying_remote", "0")?;
        apply_res?;
        tx.commit().map_err(|e| {
            BuckliteError::sqlite(format!("COMMIT failed draining pending ops: {e}"))
        })?;
    }

    Ok(())
}

fn load_pending_ops_for_table(conn: &Connection, table_name: &str) -> Result<Vec<(i64, ChangeOp)>> {
    let mut stmt = conn
        .prepare(
            "SELECT id, table_name, pk_json, col_name, val_cbor, hlc, tombstone \
             FROM _bucklite_pending_ops WHERE table_name = ?1 ORDER BY id ASC",
        )
        .map_err(|e| BuckliteError::sqlite(format!("pending query failed: {e}")))?;
    let rows = stmt
        .query_map([table_name], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Vec<u8>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, i64>(6)?,
            ))
        })
        .map_err(|e| BuckliteError::sqlite(format!("pending query failed: {e}")))?;

    let mut out = Vec::new();
    for row in rows {
        let (id, table, pk_json, col, val_cbor, hlc_str, tombstone) =
            row.map_err(|e| BuckliteError::sqlite(format!("pending row error: {e}")))?;
        let pk: Vec<CellValue> = serde_json::from_str(&pk_json)
            .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid pk_json: {e}")))?;
        let val: CellValue = ciborium::from_reader(val_cbor.as_slice())
            .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid val_cbor: {e}")))?;
        let hlc: Hlc = hlc_str.parse()?;
        out.push((
            id,
            ChangeOp {
                table,
                pk,
                col,
                val,
                hlc,
                tombstone: tombstone != 0,
            },
        ));
    }
    Ok(out)
}

fn cell_from_typed_columns(
    val_type: &str,
    val_int: Option<i64>,
    val_real: Option<f64>,
    val_text: Option<String>,
    val_blob: Option<Vec<u8>>,
) -> CellValue {
    match val_type {
        "integer" => val_int.map(CellValue::Integer).unwrap_or(CellValue::Null),
        "real" => val_real.map(CellValue::Float).unwrap_or(CellValue::Null),
        "text" => val_text.map(CellValue::Text).unwrap_or(CellValue::Null),
        "blob" => val_blob.map(CellValue::Bytes).unwrap_or(CellValue::Null),
        _ => CellValue::Null,
    }
}

struct TypedCellColumns {
    val_type: &'static str,
    val_int: Option<i64>,
    val_real: Option<f64>,
    val_text: Option<String>,
    val_blob: Option<Vec<u8>>,
}

fn cell_to_typed_columns(val: &CellValue) -> TypedCellColumns {
    match val {
        CellValue::Null => TypedCellColumns {
            val_type: "null",
            val_int: None,
            val_real: None,
            val_text: None,
            val_blob: None,
        },
        CellValue::Bool(b) => TypedCellColumns {
            val_type: "integer",
            val_int: Some(if *b { 1 } else { 0 }),
            val_real: None,
            val_text: None,
            val_blob: None,
        },
        CellValue::Integer(i) => TypedCellColumns {
            val_type: "integer",
            val_int: Some(*i),
            val_real: None,
            val_text: None,
            val_blob: None,
        },
        CellValue::Float(f) => TypedCellColumns {
            val_type: "real",
            val_int: None,
            val_real: Some(*f),
            val_text: None,
            val_blob: None,
        },
        CellValue::Text(s) => TypedCellColumns {
            val_type: "text",
            val_int: None,
            val_real: None,
            val_text: Some(s.clone()),
            val_blob: None,
        },
        CellValue::Bytes(b) => TypedCellColumns {
            val_type: "blob",
            val_int: None,
            val_real: None,
            val_text: None,
            val_blob: Some(b.clone()),
        },
    }
}

fn json_val_to_cell(v: serde_json::Value) -> CellValue {
    match v {
        serde_json::Value::Null => CellValue::Null,
        serde_json::Value::Bool(b) => CellValue::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CellValue::Integer(i)
            } else if let Some(f) = n.as_f64() {
                CellValue::Float(f)
            } else {
                CellValue::Null
            }
        }
        serde_json::Value::String(s) => CellValue::Text(s),
        other => CellValue::Text(other.to_string()),
    }
}

fn cell_to_json_val(c: &CellValue) -> serde_json::Value {
    match c {
        CellValue::Null => serde_json::Value::Null,
        CellValue::Bool(b) => serde_json::Value::from(*b),
        CellValue::Integer(i) => serde_json::Value::from(*i),
        CellValue::Float(f) => serde_json::Value::from(*f),
        CellValue::Text(s) => serde_json::Value::String(s.clone()),
        CellValue::Bytes(b) => serde_json::Value::String(hex::encode(b)),
    }
}

fn cell_to_sql_param(c: &CellValue) -> rusqlite::types::Value {
    match c {
        CellValue::Null => rusqlite::types::Value::Null,
        CellValue::Bool(b) => rusqlite::types::Value::Integer(if *b { 1 } else { 0 }),
        CellValue::Integer(i) => rusqlite::types::Value::Integer(*i),
        CellValue::Float(f) => rusqlite::types::Value::Real(*f),
        CellValue::Text(s) => rusqlite::types::Value::Text(s.clone()),
        CellValue::Bytes(b) => rusqlite::types::Value::Blob(b.clone()),
    }
}

fn val_ref_to_cell(v: ValueRef<'_>) -> CellValue {
    match v {
        ValueRef::Null => CellValue::Null,
        ValueRef::Integer(i) => CellValue::Integer(i),
        ValueRef::Real(r) => CellValue::Float(r),
        ValueRef::Text(t) => CellValue::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => CellValue::Bytes(b.to_vec()),
    }
}

pub struct LocalOplogBatch {
    pub ids: Vec<i64>,
    pub ops: Vec<ChangeOp>,
    pub next_seq: u32,
}

/// Drains local `_sync_oplog` rows, encodes a `.chg` batch, uploads it under the node's own
/// prefix (`db/changes/<node_id>/`), and updates `manifests/nodes/<node_id>.json`.
pub async fn push_mode_b(
    store: &Arc<dyn ObjectStore>,
    compression: Compression,
    state: &ModeBState,
    ops_and_ids: Option<LocalOplogBatch>,
) -> Result<Option<(Vec<i64>, u32, String)>> {
    let Some(LocalOplogBatch { ids, ops, next_seq }) = ops_and_ids else {
        return Ok(None);
    };
    if ops.is_empty() {
        return Ok(None);
    }

    let mut hlc_min = ops[0].hlc.clone();
    let mut hlc_max = ops[0].hlc.clone();
    for op in &ops[1..] {
        if op.hlc < hlc_min {
            hlc_min = op.hlc.clone();
        }
        if op.hlc > hlc_max {
            hlc_max = op.hlc.clone();
        }
    }

    let batch = ChangeBatch {
        node_id: state.node_id.clone(),
        seq: next_seq,
        hlc_min: hlc_min.clone(),
        hlc_max: hlc_max.clone(),
        ops,
    };
    let encoded = encode_chg(&batch, compression)?;
    let chg_key = change_key("", &state.node_id, hlc_max.wall_ms, next_seq)?;
    match store
        .put_if_not_exists(&chg_key, Bytes::from(encoded))
        .await
    {
        Ok(_) | Err(BuckliteError::AlreadyExists { .. }) => {}
        Err(e) => return Err(e),
    }

    let mkey = node_manifest_key("", &state.node_id)?;
    let now_ms = now_unix_ms();
    let mut manifest = match store.get(&mkey).await {
        Ok(out) => serde_json::from_slice::<NodeManifest>(&out.data).map_err(|e| {
            BuckliteError::corrupt_chunk(format!("invalid node manifest {mkey}: {e}"))
        })?,
        Err(BuckliteError::NotFound { .. }) => NodeManifest {
            node_id: state.node_id.clone(),
            latest_seq: 0,
            hlc_max: hlc_max.to_string(),
            updated_at: now_ms,
            changes: Vec::new(),
        },
        Err(e) => return Err(e),
    };

    if !manifest.changes.iter().any(|c| c.seq == next_seq) {
        manifest.changes.push(ChangeRef {
            seq: next_seq,
            key: chg_key.clone(),
        });
    }
    manifest.changes.sort_by_key(|c| c.seq);
    manifest.latest_seq = manifest.latest_seq.max(next_seq);
    let existing_max: Option<Hlc> = manifest.hlc_max.parse().ok();
    if existing_max.is_none_or(|em| hlc_max > em) {
        manifest.hlc_max = hlc_max.to_string();
    }
    manifest.updated_at = now_ms;

    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| BuckliteError::internal(format!("node manifest serialize failed: {e}")))?;
    let put_meta = store.put(&mkey, Bytes::from(manifest_bytes)).await?;

    Ok(Some((ids, next_seq, put_meta.etag)))
}

/// Reads all pending local `_sync_oplog` rows and computes the next sequence number.
pub fn read_local_oplog(conn: &Connection) -> Result<Option<LocalOplogBatch>> {
    let mut stmt = conn
        .prepare(
            "SELECT id, table_name, pk_json, col_name, val_type, val_int, val_real, val_text, val_blob, hlc, tombstone \
             FROM _sync_oplog ORDER BY id ASC",
        )
        .map_err(|e| BuckliteError::sqlite(format!("oplog read failed: {e}")))?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<f64>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, Option<Vec<u8>>>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, i64>(10)?,
            ))
        })
        .map_err(|e| BuckliteError::sqlite(format!("oplog query failed: {e}")))?;

    let mut ids = Vec::new();
    let mut ops = Vec::new();
    for row in rows {
        let (id, table, pk_json, col, val_type, val_int, val_real, val_text, val_blob, hlc_s, tomb) =
            row.map_err(|e| BuckliteError::sqlite(format!("oplog row failed: {e}")))?;
        let pk_vals: Vec<serde_json::Value> = serde_json::from_str(&pk_json)
            .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid oplog pk_json: {e}")))?;
        let pk = pk_vals.into_iter().map(json_val_to_cell).collect();
        let val = cell_from_typed_columns(&val_type, val_int, val_real, val_text, val_blob);
        let hlc: Hlc = hlc_s.parse()?;
        ids.push(id);
        ops.push(ChangeOp {
            table,
            pk,
            col,
            val,
            hlc,
            tombstone: tomb != 0,
        });
    }

    if ops.is_empty() {
        return Ok(None);
    }

    let cur_seq: u32 = get_state(conn, "local_seq")?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    Ok(Some(LocalOplogBatch {
        ids,
        ops,
        next_seq: cur_seq + 1,
    }))
}

/// Marks pushed `_sync_oplog` rows as drained and updates persisted sequence & watermark.
pub fn finalize_local_push(
    conn: &mut Connection,
    state: &ModeBState,
    ids: &[i64],
    new_seq: u32,
    etag: &str,
) -> Result<()> {
    let tx = conn
        .transaction()
        .map_err(|e| BuckliteError::sqlite(format!("BEGIN failed in finalize_push: {e}")))?;
    for id in ids {
        tx.execute("DELETE FROM _sync_oplog WHERE id = ?1", [id])
            .map_err(|e| BuckliteError::sqlite(format!("oplog delete failed: {e}")))?;
    }
    set_state(&tx, "local_seq", &new_seq.to_string())?;
    tx.execute(
        "INSERT OR REPLACE INTO _bucklite_peer_watermarks (node_id, last_seq, etag) VALUES (?1, ?2, ?3)",
        params![state.node_id, new_seq as i64, etag],
    )
    .map_err(|e| BuckliteError::sqlite(format!("watermark update failed: {e}")))?;
    persist_hlc(&tx, state)?;
    tx.commit()
        .map_err(|e| BuckliteError::sqlite(format!("COMMIT failed in finalize_push: {e}")))?;
    Ok(())
}

/// Reads current peer watermarks `(node_id -> (last_seq, etag))`.
pub fn read_peer_watermarks(conn: &Connection) -> Result<HashMap<String, (u32, Option<String>)>> {
    let mut stmt = conn
        .prepare("SELECT node_id, last_seq, etag FROM _bucklite_peer_watermarks")
        .map_err(|e| BuckliteError::sqlite(format!("watermark read failed: {e}")))?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)? as u32,
                r.get::<_, Option<String>>(2)?,
            ))
        })
        .map_err(|e| BuckliteError::sqlite(format!("watermark query failed: {e}")))?;
    let mut out = HashMap::new();
    for row in rows {
        let (nid, seq, etag) =
            row.map_err(|e| BuckliteError::sqlite(format!("watermark row error: {e}")))?;
        out.insert(nid, (seq, etag));
    }
    Ok(out)
}

/// A fetched peer change batch ready to merge.
pub struct PulledPeerBatch {
    pub node_id: String,
    pub seq: u32,
    pub etag: String,
    pub batch: ChangeBatch,
}

/// Fetches all unseen `.chg` batches from peer node manifests in `manifests/nodes/`.
pub async fn fetch_remote_batches(
    store: &Arc<dyn ObjectStore>,
    own_node_id: &str,
    watermarks: &HashMap<String, (u32, Option<String>)>,
) -> Result<Vec<PulledPeerBatch>> {
    let manifest_objs = store.list(&nodes_manifest_prefix("")).await?;
    let mut pulled = Vec::new();

    for obj in manifest_objs {
        if !obj.key.ends_with(".json") {
            continue;
        }
        let Some(file_name) = obj.key.rsplit('/').next() else {
            continue;
        };
        let Some(peer_id) = file_name.strip_suffix(".json") else {
            continue;
        };
        if peer_id == own_node_id {
            continue;
        }

        let (last_seq, cached_etag) = watermarks.get(peer_id).cloned().unwrap_or((0, None));

        let (manifest, etag) = match cached_etag {
            Some(etag_val) => match store.get_if_none_match(&obj.key, &etag_val).await {
                Ok(ConditionalGet::NotModified) => continue,
                Ok(ConditionalGet::Modified(out)) => {
                    let m: NodeManifest = serde_json::from_slice(&out.data).map_err(|e| {
                        BuckliteError::corrupt_chunk(format!(
                            "invalid peer manifest {}: {e}",
                            obj.key
                        ))
                    })?;
                    (m, out.meta.etag)
                }
                Err(BuckliteError::NotFound { .. }) => continue,
                Err(e) => return Err(e),
            },
            None => match store.get(&obj.key).await {
                Ok(out) => {
                    let m: NodeManifest = serde_json::from_slice(&out.data).map_err(|e| {
                        BuckliteError::corrupt_chunk(format!(
                            "invalid peer manifest {}: {e}",
                            obj.key
                        ))
                    })?;
                    (m, out.meta.etag)
                }
                Err(BuckliteError::NotFound { .. }) => continue,
                Err(e) => return Err(e),
            },
        };

        if manifest.latest_seq <= last_seq {
            continue;
        }

        let mut refs: Vec<ChangeRef> = manifest
            .changes
            .into_iter()
            .filter(|c| c.seq > last_seq)
            .collect();
        refs.sort_by_key(|c| c.seq);

        for cref in refs {
            let out = store.get(&cref.key).await?;
            let batch = decode_chg(&out.data)?;
            pulled.push(PulledPeerBatch {
                node_id: manifest.node_id.clone(),
                seq: cref.seq,
                etag: etag.clone(),
                batch,
            });
        }
    }

    Ok(pulled)
}

/// Applies pulled peer batches deterministically inside a single SQLite transaction.
pub fn merge_pulled_batches(
    conn: &mut Connection,
    state: &ModeBState,
    batches: Vec<PulledPeerBatch>,
) -> Result<(u64, Vec<String>)> {
    if batches.is_empty() {
        return Ok((0, Vec::new()));
    }

    let mut merged_peers = BTreeSet::new();
    let mut pulled_count = 0u64;

    let tx = conn
        .transaction()
        .map_err(|e| BuckliteError::sqlite(format!("BEGIN failed in mode B merge: {e}")))?;
    set_state(&tx, "applying_remote", "1")?;

    let merge_res = (|| -> Result<()> {
        let mut all_ops = Vec::new();
        let mut max_watermarks: BTreeMap<String, (u32, String)> = BTreeMap::new();
        for pb in batches {
            merged_peers.insert(pb.node_id.clone());
            pulled_count += 1;
            let entry = max_watermarks
                .entry(pb.node_id)
                .or_insert((pb.seq, pb.etag.clone()));
            if pb.seq >= entry.0 {
                *entry = (pb.seq, pb.etag);
            }
            all_ops.extend(pb.batch.ops);
        }

        apply_ops_in_tx(&tx, state, &all_ops)?;

        for (peer_id, (seq, etag)) in max_watermarks {
            tx.execute(
                "INSERT OR REPLACE INTO _bucklite_peer_watermarks (node_id, last_seq, etag) \
                 VALUES (?1, ?2, ?3)",
                params![peer_id, seq as i64, etag],
            )
            .map_err(|e| BuckliteError::sqlite(format!("peer watermark update failed: {e}")))?;
        }

        persist_hlc(&tx, state)?;
        Ok(())
    })();

    set_state(&tx, "applying_remote", "0")?;
    merge_res?;

    tx.commit()
        .map_err(|e| BuckliteError::sqlite(format!("COMMIT failed in mode B merge: {e}")))?;

    Ok((pulled_count, merged_peers.into_iter().collect()))
}

struct TrackedTableSchema {
    pk_cols: Vec<String>,
    value_cols: Vec<String>,
}

fn load_tracked_tables(conn: &Connection) -> Result<HashMap<String, TrackedTableSchema>> {
    let mut stmt = conn
        .prepare("SELECT table_name, pk_cols_json, value_cols_json FROM _bucklite_tracked_tables")
        .map_err(|e| BuckliteError::sqlite(format!("tracked tables read failed: {e}")))?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(|e| BuckliteError::sqlite(format!("tracked tables query failed: {e}")))?;
    let mut out = HashMap::new();
    for row in rows {
        let (t, pk_j, val_j) =
            row.map_err(|e| BuckliteError::sqlite(format!("tracked table row failed: {e}")))?;
        let pks: Vec<String> = serde_json::from_str(&pk_j)
            .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid pk_cols_json: {e}")))?;
        let vals: Vec<String> = serde_json::from_str(&val_j)
            .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid value_cols_json: {e}")))?;
        out.insert(
            t,
            TrackedTableSchema {
                pk_cols: pks,
                value_cols: vals,
            },
        );
    }
    Ok(out)
}

fn apply_ops_in_tx(tx: &Transaction<'_>, state: &ModeBState, ops: &[ChangeOp]) -> Result<()> {
    let tracked = load_tracked_tables(tx)?;
    let now_ms = now_unix_ms();

    // Tracks `(table_name, pk_json)` rows that had at least one winning incoming cell.
    let mut touched_user_rows: BTreeSet<(String, String)> = BTreeSet::new();
    let mut touched_vfs_nodes: BTreeSet<String> = BTreeSet::new();
    let mut touched_vfs_chunks: BTreeSet<(String, String)> = BTreeSet::new();

    // Step 1: Receive HLCs and apply cell-level LWW wins into `_bucklite_cell_clocks`.
    for op in ops {
        state.hlc.lock().receive(&op.hlc, now_ms);

        let pk_json =
            serde_json::to_string(&op.pk.iter().map(cell_to_json_val).collect::<Vec<_>>())
                .map_err(|e| BuckliteError::internal(format!("pk json serialize failed: {e}")))?;

        if !tracked.contains_key(&op.table) {
            let mut val_cbor = Vec::new();
            ciborium::into_writer(&op.val, &mut val_cbor)
                .map_err(|e| BuckliteError::internal(format!("pending val cbor failed: {e}")))?;
            tx.execute(
                "INSERT INTO _bucklite_pending_ops (table_name, pk_json, col_name, val_cbor, hlc, tombstone) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    op.table,
                    pk_json,
                    op.col,
                    val_cbor,
                    op.hlc.to_string(),
                    i64::from(op.tombstone)
                ],
            )
            .map_err(|e| BuckliteError::sqlite(format!("pending op insert failed: {e}")))?;
            continue;
        }

        let existing_hlc_str: Option<String> = tx
            .query_row(
                "SELECT hlc FROM _bucklite_cell_clocks \
                 WHERE table_name = ?1 AND pk_json = ?2 AND col_name = ?3",
                params![op.table, pk_json, op.col],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| BuckliteError::sqlite(format!("cell clock read failed: {e}")))?;

        let wins = match existing_hlc_str {
            None => true,
            Some(ref s) => {
                let existing: Hlc = s.parse()?;
                op.hlc > existing
            }
        };

        if wins {
            let typed = cell_to_typed_columns(&op.val);
            tx.execute(
                "INSERT OR REPLACE INTO _bucklite_cell_clocks \
                 (table_name, pk_json, col_name, hlc, val_type, val_int, val_real, val_text, val_blob, tombstone) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    op.table,
                    pk_json,
                    op.col,
                    op.hlc.to_string(),
                    typed.val_type,
                    typed.val_int,
                    typed.val_real,
                    typed.val_text,
                    typed.val_blob,
                    i64::from(op.tombstone),
                ],
            )
            .map_err(|e| BuckliteError::sqlite(format!("cell clock upsert failed: {e}")))?;

            if op.table == "_vfs_nodes" {
                touched_vfs_nodes.insert(pk_json);
            } else if op.table == "_vfs_chunks" {
                touched_vfs_chunks.insert((op.table.clone(), pk_json));
            } else {
                touched_user_rows.insert((op.table.clone(), pk_json));
            }
        }
    }

    // Step 2: Materialize touched user table rows.
    for (table, pk_json) in touched_user_rows {
        let Some(schema) = tracked.get(&table) else {
            continue;
        };
        materialize_standard_row(tx, &table, &schema.pk_cols, &schema.value_cols, &pk_json)?;
    }

    // Step 3: Materialize touched `_vfs_nodes` (directories first, then files, sorted by id).
    if !touched_vfs_nodes.is_empty() {
        materialize_vfs_nodes(tx, state.policy, &touched_vfs_nodes)?;
    }

    // Step 4: Materialize touched `_vfs_chunks` and prune stale chunks beyond active file size.
    if let Some(schema) = tracked.get("_vfs_chunks") {
        for (table, pk_json) in touched_vfs_chunks {
            materialize_standard_row(tx, &table, &schema.pk_cols, &schema.value_cols, &pk_json)?;
        }
    }
    if !touched_vfs_nodes.is_empty() || tracked.contains_key("_vfs_chunks") {
        let _ = tx.execute(
            "DELETE FROM _vfs_chunks \
             WHERE EXISTS ( \
               SELECT 1 FROM _vfs_nodes n \
               WHERE n.id = _vfs_chunks.node_id AND n.deleted_at IS NULL \
                 AND _vfs_chunks.byte_offset >= n.size \
             )",
            [],
        );
    }

    Ok(())
}

struct CellSnapshot {
    value: CellValue,
    tombstone: bool,
}

fn load_row_clocks(
    tx: &Transaction<'_>,
    table: &str,
    pk_json: &str,
) -> Result<HashMap<String, CellSnapshot>> {
    let mut stmt = tx
        .prepare(
            "SELECT col_name, val_type, val_int, val_real, val_text, val_blob, tombstone \
             FROM _bucklite_cell_clocks WHERE table_name = ?1 AND pk_json = ?2",
        )
        .map_err(|e| BuckliteError::sqlite(format!("row clocks read failed: {e}")))?;
    let rows = stmt
        .query_map(params![table, pk_json], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<Vec<u8>>>(5)?,
                r.get::<_, i64>(6)?,
            ))
        })
        .map_err(|e| BuckliteError::sqlite(format!("row clocks query failed: {e}")))?;
    let mut out = HashMap::new();
    for row in rows {
        let (col, vt, vi, vr, vx, vb, tomb) =
            row.map_err(|e| BuckliteError::sqlite(format!("row clock item error: {e}")))?;
        out.insert(
            col,
            CellSnapshot {
                value: cell_from_typed_columns(&vt, vi, vr, vx, vb),
                tombstone: tomb != 0,
            },
        );
    }
    Ok(out)
}

fn parse_pk_cells(pk_json: &str) -> Result<Vec<CellValue>> {
    let vals: Vec<serde_json::Value> = serde_json::from_str(pk_json)
        .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid pk_json: {e}")))?;
    Ok(vals.into_iter().map(json_val_to_cell).collect())
}

fn materialize_standard_row(
    tx: &Transaction<'_>,
    table: &str,
    pk_cols: &[String],
    value_cols: &[String],
    pk_json: &str,
) -> Result<()> {
    let cells = load_row_clocks(tx, table, pk_json)?;
    let pk_vals = parse_pk_cells(pk_json)?;
    if pk_vals.len() != pk_cols.len() {
        return Err(BuckliteError::corrupt_chunk(format!(
            "PK length mismatch for {table}: expected {}, got {}",
            pk_cols.len(),
            pk_vals.len()
        )));
    }

    let q_table = quote_ident(table);
    let where_clause: String = pk_cols
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} = ?{}", quote_ident(c), i + 1))
        .collect::<Vec<_>>()
        .join(" AND ");

    if cells.get(DELETED_COL).is_some_and(|c| c.tombstone) {
        let sql = format!("DELETE FROM {q_table} WHERE {where_clause}");
        let params_vec: Vec<rusqlite::types::Value> =
            pk_vals.iter().map(cell_to_sql_param).collect();
        tx.execute(&sql, params_from_iter(params_vec.iter()))
            .map_err(|e| BuckliteError::sqlite(format!("merge delete failed on {table}: {e}")))?;
        return Ok(());
    }

    let exists_sql = format!("SELECT 1 FROM {q_table} WHERE {where_clause}");
    let pk_params: Vec<rusqlite::types::Value> = pk_vals.iter().map(cell_to_sql_param).collect();
    let row_exists: Option<i64> = tx
        .query_row(&exists_sql, params_from_iter(pk_params.iter()), |r| {
            r.get(0)
        })
        .optional()
        .map_err(|e| BuckliteError::sqlite(format!("merge exists check failed on {table}: {e}")))?;

    if row_exists.is_some() {
        let mut set_parts = Vec::new();
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        for col in value_cols {
            if let Some(snap) = cells.get(col) {
                args.push(cell_to_sql_param(&snap.value));
                set_parts.push(format!("{} = ?{}", quote_ident(col), args.len()));
            }
        }
        if !set_parts.is_empty() {
            let mut where_parts = Vec::new();
            for (c, v) in pk_cols.iter().zip(pk_vals.iter()) {
                args.push(cell_to_sql_param(v));
                where_parts.push(format!("{} = ?{}", quote_ident(c), args.len()));
            }
            let sql = format!(
                "UPDATE {q_table} SET {} WHERE {}",
                set_parts.join(", "),
                where_parts.join(" AND ")
            );
            tx.execute(&sql, params_from_iter(args.iter()))
                .map_err(|e| {
                    BuckliteError::sqlite(format!("merge update failed on {table}: {e}"))
                })?;
        }
    } else {
        // Insert row using all PK columns and all known winning value columns.
        // Only insert when all NOT NULL columns without defaults are present (i.e., wait if partial).
        let mut cols = Vec::new();
        let mut placeholders = Vec::new();
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        for (c, v) in pk_cols.iter().zip(pk_vals.iter()) {
            cols.push(quote_ident(c));
            args.push(cell_to_sql_param(v));
            placeholders.push(format!("?{}", args.len()));
        }
        for col in value_cols {
            if let Some(snap) = cells.get(col) {
                cols.push(quote_ident(col));
                args.push(cell_to_sql_param(&snap.value));
                placeholders.push(format!("?{}", args.len()));
            }
        }
        let sql = format!(
            "INSERT OR REPLACE INTO {q_table} ({}) VALUES ({})",
            cols.join(", "),
            placeholders.join(", ")
        );
        let _ = tx.execute(&sql, params_from_iter(args.iter()));
    }

    Ok(())
}

#[derive(Debug, Clone)]
struct VfsNodeRow {
    id: String,
    parent_id: Option<String>,
    name: String,
    kind: String,
    size: i64,
    mime_type: Option<String>,
    meta_json: Option<String>,
    created_at: i64,
    updated_at: i64,
    deleted_at: Option<i64>,
}

fn resolve_dir_redirect(
    tx: &Transaction<'_>,
    mut parent_id: Option<String>,
) -> Result<Option<String>> {
    let mut hops = 0;
    while let Some(ref pid) = parent_id {
        let next: Option<String> = tx
            .query_row(
                "SELECT winner_id FROM _bucklite_dir_redirects WHERE loser_id = ?1",
                [pid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| BuckliteError::sqlite(format!("redirect lookup failed: {e}")))?;
        match next {
            Some(winner) if winner != *pid && hops < 64 => {
                parent_id = Some(winner);
                hops += 1;
            }
            _ => break,
        }
    }
    Ok(parent_id)
}

fn max_hlc_for_node(tx: &Transaction<'_>, node_id: &str) -> Result<Option<Hlc>> {
    let pk_json = serde_json::to_string(&vec![node_id])
        .map_err(|e| BuckliteError::internal(format!("node pk json failed: {e}")))?;
    let mut stmt = tx
        .prepare("SELECT hlc FROM _bucklite_cell_clocks WHERE table_name = '_vfs_nodes' AND pk_json = ?1")
        .map_err(|e| BuckliteError::sqlite(format!("node hlc query failed: {e}")))?;
    let rows = stmt
        .query_map([pk_json], |r| r.get::<_, String>(0))
        .map_err(|e| BuckliteError::sqlite(format!("node hlc query failed: {e}")))?;
    let mut max: Option<Hlc> = None;
    for row in rows {
        let h: Hlc = row
            .map_err(|e| BuckliteError::sqlite(format!("node hlc row error: {e}")))?
            .parse()?;
        if max.as_ref().is_none_or(|m| h > *m) {
            max = Some(h);
        }
    }
    Ok(max)
}

fn conflict_copy_name(name: &str, loser_id: &str) -> String {
    let suffix = &loser_id[..loser_id.len().min(8)];
    if let Some((stem, ext)) = name.rsplit_once('.')
        && !stem.is_empty()
    {
        format!("{stem}.conflict-{suffix}.{ext}")
    } else {
        format!("{name}.conflict-{suffix}")
    }
}

fn find_active_vfs_node_at(
    tx: &Transaction<'_>,
    parent_id: Option<&str>,
    name: &str,
    exclude_id: &str,
) -> Result<Option<VfsNodeRow>> {
    let parent_key = parent_id.unwrap_or("");
    tx.query_row(
        "SELECT id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at \
         FROM _vfs_nodes \
         WHERE COALESCE(parent_id, '') = ?1 AND name = ?2 AND deleted_at IS NULL AND id != ?3",
        params![parent_key, name, exclude_id],
        |r| {
            Ok(VfsNodeRow {
                id: r.get(0)?,
                parent_id: r.get(1)?,
                name: r.get(2)?,
                kind: r.get(3)?,
                size: r.get(4)?,
                mime_type: r.get(5)?,
                meta_json: r.get(6)?,
                created_at: r.get(7)?,
                updated_at: r.get(8)?,
                deleted_at: r.get(9)?,
            })
        },
    )
    .optional()
    .map_err(|e| BuckliteError::sqlite(format!("active vfs lookup failed: {e}")))
}

fn insert_or_update_vfs_row(tx: &Transaction<'_>, node: &VfsNodeRow) -> Result<()> {
    tx.execute(
        "INSERT OR REPLACE INTO _vfs_nodes \
         (id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            node.id,
            node.parent_id,
            node.name,
            node.kind,
            node.size,
            node.mime_type,
            node.meta_json,
            node.created_at,
            node.updated_at,
            node.deleted_at,
        ],
    )
    .map_err(|e| BuckliteError::sqlite(format!("vfs node upsert failed: {e}")))?;
    Ok(())
}

fn compare_node_winner(tx: &Transaction<'_>, a_id: &str, b_id: &str) -> Result<Ordering> {
    let ha = max_hlc_for_node(tx, a_id)?;
    let hb = max_hlc_for_node(tx, b_id)?;
    Ok(ha.cmp(&hb).then_with(|| a_id.cmp(b_id)))
}

fn apply_vfs_node_with_conflicts(
    tx: &Transaction<'_>,
    policy: VfsConflictPolicy,
    mut node: VfsNodeRow,
) -> Result<()> {
    node.parent_id = resolve_dir_redirect(tx, node.parent_id)?;

    // If incoming node itself is already soft-deleted, upsert directly.
    if node.deleted_at.is_some() {
        return insert_or_update_vfs_row(tx, &node);
    }

    // Check if this node's own id was already redirected as a directory loser.
    let redirected: Option<String> = tx
        .query_row(
            "SELECT winner_id FROM _bucklite_dir_redirects WHERE loser_id = ?1",
            [&node.id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BuckliteError::sqlite(format!("self redirect lookup failed: {e}")))?;
    if redirected.is_some() {
        node.deleted_at = Some(node.updated_at.max(1));
        return insert_or_update_vfs_row(tx, &node);
    }

    // Resolve any path collision at `(parent_id, name)`.
    if let Some(mut existing) =
        find_active_vfs_node_at(tx, node.parent_id.as_deref(), &node.name, &node.id)?
    {
        if existing.kind == "dir" && node.kind == "dir" {
            // Deterministic directory merge: smaller id always wins.
            if existing.id < node.id {
                let winner_id = existing.id.clone();
                let loser_id = node.id.clone();
                tx.execute(
                    "INSERT OR REPLACE INTO _bucklite_dir_redirects (loser_id, winner_id) VALUES (?1, ?2)",
                    params![loser_id, winner_id],
                )
                .map_err(|e| BuckliteError::sqlite(format!("dir redirect insert failed: {e}")))?;
                node.deleted_at = Some(node.updated_at.max(1));
                insert_or_update_vfs_row(tx, &node)?;
                reparent_children(tx, policy, &loser_id, &winner_id)?;
            } else {
                // Incoming node wins; soft-delete existing loser first so winner can take `(parent_id, name)`.
                let winner_id = node.id.clone();
                let loser_id = existing.id.clone();
                tx.execute(
                    "INSERT OR REPLACE INTO _bucklite_dir_redirects (loser_id, winner_id) VALUES (?1, ?2)",
                    params![loser_id, winner_id],
                )
                .map_err(|e| BuckliteError::sqlite(format!("dir redirect insert failed: {e}")))?;
                existing.deleted_at = Some(existing.updated_at.max(1));
                insert_or_update_vfs_row(tx, &existing)?;
                insert_or_update_vfs_row(tx, &node)?;
                reparent_children(tx, policy, &loser_id, &winner_id)?;
            }
            return Ok(());
        }

        // File vs File (or File vs Dir) collision.
        let incoming_wins = compare_node_winner(tx, &node.id, &existing.id)? == Ordering::Greater;
        match policy {
            VfsConflictPolicy::Lww => {
                let ts = existing.updated_at.max(node.updated_at).max(1);
                if incoming_wins {
                    existing.deleted_at = Some(ts);
                    insert_or_update_vfs_row(tx, &existing)?;
                    insert_or_update_vfs_row(tx, &node)?;
                } else {
                    node.deleted_at = Some(ts);
                    insert_or_update_vfs_row(tx, &node)?;
                }
            }
            VfsConflictPolicy::ConflictCopy => {
                if incoming_wins {
                    let copy_name = conflict_copy_name(&existing.name, &existing.id);
                    existing.name = copy_name;
                    insert_or_update_vfs_row(tx, &existing)?;
                    insert_or_update_vfs_row(tx, &node)?;
                } else {
                    let copy_name = conflict_copy_name(&node.name, &node.id);
                    node.name = copy_name;
                    insert_or_update_vfs_row(tx, &node)?;
                }
            }
        }
        return Ok(());
    }

    insert_or_update_vfs_row(tx, &node)
}

fn reparent_children(
    tx: &Transaction<'_>,
    policy: VfsConflictPolicy,
    loser_dir_id: &str,
    winner_dir_id: &str,
) -> Result<()> {
    let mut stmt = tx
        .prepare(
            "SELECT id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at \
             FROM _vfs_nodes WHERE parent_id = ?1 AND deleted_at IS NULL ORDER BY kind ASC, id ASC",
        )
        .map_err(|e| BuckliteError::sqlite(format!("reparent query failed: {e}")))?;
    let rows = stmt
        .query_map([loser_dir_id], |r| {
            Ok(VfsNodeRow {
                id: r.get(0)?,
                parent_id: r.get(1)?,
                name: r.get(2)?,
                kind: r.get(3)?,
                size: r.get(4)?,
                mime_type: r.get(5)?,
                meta_json: r.get(6)?,
                created_at: r.get(7)?,
                updated_at: r.get(8)?,
                deleted_at: r.get(9)?,
            })
        })
        .map_err(|e| BuckliteError::sqlite(format!("reparent query failed: {e}")))?;
    let mut children = Vec::new();
    for row in rows {
        children.push(row.map_err(|e| BuckliteError::sqlite(format!("reparent row error: {e}")))?);
    }
    drop(stmt);

    for mut child in children {
        child.parent_id = Some(winner_dir_id.to_string());
        // Clear old location briefly only if moving triggers a conflict handled cleanly below.
        apply_vfs_node_with_conflicts(tx, policy, child)?;
    }
    Ok(())
}

fn materialize_vfs_nodes(
    tx: &Transaction<'_>,
    policy: VfsConflictPolicy,
    touched: &BTreeSet<String>,
) -> Result<()> {
    let mut candidates = Vec::new();
    let mut deletes = Vec::new();

    for pk_json in touched {
        let cells = load_row_clocks(tx, "_vfs_nodes", pk_json)?;
        let pk_vals = parse_pk_cells(pk_json)?;
        let Some(CellValue::Text(node_id)) = pk_vals.first() else {
            continue;
        };
        if cells.get(DELETED_COL).is_some_and(|c| c.tombstone) {
            deletes.push(node_id.clone());
            continue;
        }
        let get_text = |col: &str| -> Option<String> {
            match cells.get(col).map(|c| &c.value) {
                Some(CellValue::Text(s)) => Some(s.clone()),
                _ => None,
            }
        };
        let get_int = |col: &str| -> Option<i64> {
            match cells.get(col).map(|c| &c.value) {
                Some(CellValue::Integer(i)) => Some(*i),
                _ => None,
            }
        };
        let Some(name) = get_text("name") else {
            continue;
        };
        let Some(kind) = get_text("kind") else {
            continue;
        };
        candidates.push(VfsNodeRow {
            id: node_id.clone(),
            parent_id: get_text("parent_id"),
            name,
            kind,
            size: get_int("size").unwrap_or(0),
            mime_type: get_text("mime_type"),
            meta_json: get_text("meta_json"),
            created_at: get_int("created_at").unwrap_or(0),
            updated_at: get_int("updated_at").unwrap_or(0),
            deleted_at: get_int("deleted_at"),
        });
    }

    // Apply hard deletes first (if any).
    for id in deletes {
        tx.execute("DELETE FROM _vfs_nodes WHERE id = ?1", [id])
            .map_err(|e| BuckliteError::sqlite(format!("vfs node delete failed: {e}")))?;
    }

    // Apply directories before files, deterministically by id.
    candidates.sort_by(|a, b| {
        let ka = i32::from(a.kind != "dir");
        let kb = i32::from(b.kind != "dir");
        ka.cmp(&kb).then_with(|| a.id.cmp(&b.id))
    });

    for node in candidates {
        apply_vfs_node_with_conflicts(tx, policy, node)?;
    }
    Ok(())
}

/// Convenience helper for converting a row's dynamic SQLite value refs to `CellValue`s.
#[allow(dead_code)]
fn _unused_val_helper(_: &dyn ToSql, v: ValueRef<'_>) -> CellValue {
    val_ref_to_cell(v)
}

/// Builds a Mode B `SyncResult`.
pub fn mode_b_sync_result(
    pushed_tx_count: u64,
    pulled_tx_count: u64,
    current_seq: u64,
    merged_peer_nodes: Vec<String>,
) -> SyncResult {
    SyncResult {
        pushed_tx_count,
        pulled_tx_count,
        current_txid: current_seq,
        merged_peer_nodes,
    }
}
