use rusqlite::ToSql;
use rusqlite::types::{Assign, ValueRef};

/// Dynamic SQL value exchanged across the `SqliteDb` worker thread boundary.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<i64> for SqlValue {
    fn from(v: i64) -> Self {
        Self::Integer(v)
    }
}

impl From<i32> for SqlValue {
    fn from(v: i32) -> Self {
        Self::Integer(v as i64)
    }
}

impl From<f64> for SqlValue {
    fn from(v: f64) -> Self {
        Self::Real(v)
    }
}

impl From<String> for SqlValue {
    fn from(v: String) -> Self {
        Self::Text(v)
    }
}

impl From<&str> for SqlValue {
    fn from(v: &str) -> Self {
        Self::Text(v.to_string())
    }
}

impl From<Vec<u8>> for SqlValue {
    fn from(v: Vec<u8>) -> Self {
        Self::Blob(v)
    }
}

impl From<&[u8]> for SqlValue {
    fn from(v: &[u8]) -> Self {
        Self::Blob(v.to_vec())
    }
}

impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

impl From<ValueRef<'_>> for SqlValue {
    fn from(v: ValueRef<'_>) -> Self {
        match v {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(i) => Self::Integer(i),
            ValueRef::Real(r) => Self::Real(r),
            ValueRef::Text(t) => Self::Text(String::from_utf8_lossy(t).into_owned()),
            ValueRef::Blob(b) => Self::Blob(b.to_vec()),
        }
    }
}

impl ToSql for SqlValue {
    fn to_sql(&self, a: Assign<'_>) -> rusqlite::Result<()> {
        match self {
            Self::Null => a.assign_null(),
            Self::Integer(i) => a.assign_int(*i),
            Self::Real(r) => a.assign_real(*r),
            Self::Text(s) => s.as_str().to_sql(a),
            Self::Blob(b) => b.as_slice().to_sql(a),
        }
    }
}

impl SqlValue {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Real(r) => Some(*r),
            Self::Integer(i) => Some(*i as f64),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Blob(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

/// A single row returned from a SQL query.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlRow {
    pub columns: Vec<String>,
    pub values: Vec<SqlValue>,
}

impl SqlRow {
    pub fn get(&self, idx: usize) -> Option<&SqlValue> {
        self.values.get(idx)
    }

    pub fn get_by_name(&self, name: &str) -> Option<&SqlValue> {
        let idx = self.columns.iter().position(|c| c == name)?;
        self.values.get(idx)
    }
}

/// Result of executing a DDL/DML statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecuteResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}

/// Result of synchronizing the database with object storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncResult {
    pub pushed_tx_count: u64,
    pub pulled_tx_count: u64,
    pub current_txid: u64,
    pub merged_peer_nodes: Vec<String>,
}

/// Options controlling Mode A LTX compaction.
#[derive(Debug, Clone, Copy)]
pub struct CompactOptions {
    /// Minimum number of incremental `.ltx` segments before compacting (default: 32).
    pub threshold: usize,
    /// If `true`, compacts even when `segments.len() < threshold`.
    pub force: bool,
    /// Grace window in ms to retain old `.snap`/`.ltx` objects before deletion (default: 24h).
    pub retention_window_ms: u64,
}

impl Default for CompactOptions {
    fn default() -> Self {
        Self {
            threshold: 32,
            force: false,
            retention_window_ms: 86_400_000,
        }
    }
}

/// Result of a Mode A compaction run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactResult {
    pub compacted: bool,
    pub snapshot_txid: Option<u64>,
    pub deleted_segments: u64,
}

/// Progress snapshot of local SQLite block hydration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HydrationStatus {
    pub total_live_blocks: usize,
    pub hydrated_blocks: usize,
    pub is_complete: bool,
}

/// Target for point-in-time restore in Mode A (`single_writer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreTarget {
    /// Restore to an exact historical `txid`.
    TxId(u64),
    /// Restore to the latest available transaction with `timestamp_ms <= target_ms`.
    TimestampMs(u64),
}

/// A reconstructable historical transaction discovered from `.snap` and `.ltx` objects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestorePoint {
    pub txid: u64,
    pub min_tx: u64,
    pub timestamp_ms: u64,
    pub is_snapshot: bool,
    pub page_count: u32,
    pub key: String,
}

/// Result of a point-in-time restore operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreResult {
    pub restored_from_txid: u64,
    pub new_txid: u64,
    pub epoch: u32,
    pub page_count: u32,
}
