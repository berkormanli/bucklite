use bucklite_core::ROOT_NODE_ID;

/// Canonical VFS schema DDL matching `docs/wire-format-v1.md` Section 5.
pub const VFS_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS _vfs_nodes (
  id          TEXT PRIMARY KEY,
  parent_id   TEXT,
  name        TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('file', 'dir')),
  size        INTEGER NOT NULL DEFAULT 0,
  mime_type   TEXT,
  meta_json   TEXT,
  created_at  INTEGER NOT NULL,
  updated_at  INTEGER NOT NULL,
  deleted_at  INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS _vfs_nodes_active_path
  ON _vfs_nodes (COALESCE(parent_id, ''), name)
  WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS _vfs_chunks (
  node_id     TEXT NOT NULL,
  chunk_index INTEGER NOT NULL,
  chunk_hash  TEXT NOT NULL,
  byte_offset INTEGER NOT NULL,
  byte_length INTEGER NOT NULL,
  PRIMARY KEY (node_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS _vfs_chunks_hash_idx
  ON _vfs_chunks (chunk_hash);
"#;

pub fn root_node_insert_sql() -> String {
    format!(
        "INSERT OR IGNORE INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) \
         VALUES ('{ROOT_NODE_ID}', NULL, '', 'dir', 0, 0, 0);"
    )
}
