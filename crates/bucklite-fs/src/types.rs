use serde::{Deserialize, Serialize};

/// Node kind in `_vfs_nodes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Dir,
}

/// Metadata returned for files and directories matching `docs/api-reference.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStat {
    pub id: String,
    pub path: String,
    pub name: String,
    pub kind: FileKind,
    pub size: u64,
    pub mime_type: Option<String>,
    pub meta: Option<serde_json::Value>,
    pub created_at: u64,
    pub updated_at: u64,
}

/// Options for writing a file to the App-Level VFS.
#[derive(Debug, Clone)]
pub struct WriteOptions {
    pub mime_type: Option<String>,
    pub meta: Option<serde_json::Value>,
    pub create_parents: bool,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            mime_type: None,
            meta: None,
            create_parents: true,
        }
    }
}

/// Options for mark-and-sweep VFS chunk garbage collection.
#[derive(Debug, Clone, Copy)]
pub struct ChunkGcOptions {
    /// Minimum age in ms before an unreferenced chunk may be deleted (default: 24h).
    pub grace_period_ms: u64,
    /// Write an audit report to `gc/sweep-<unix_ms>.json`.
    pub write_audit_log: bool,
}

impl Default for ChunkGcOptions {
    fn default() -> Self {
        Self {
            grace_period_ms: 86_400_000,
            write_audit_log: false,
        }
    }
}

/// Summary of a mark-and-sweep VFS chunk GC run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkGcResult {
    pub scanned_chunks: u64,
    pub live_chunks: u64,
    pub deleted_chunks: u64,
    pub reclaimed_bytes: u64,
}
