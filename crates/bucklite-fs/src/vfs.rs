use crate::path::{join_child, normalize_path, path_components, split_parent};
use crate::schema::{VFS_SCHEMA_SQL, root_node_insert_sql};
use crate::types::{ChunkGcOptions, ChunkGcResult, FileKind, FileStat, WriteOptions};
use bucklite_core::keys::{
    fs_chunk_key, fs_chunks_prefix, gc_sweep_key, parse_chunk_hash_from_key,
};
use bucklite_core::lru::ByteLruCache;
use bucklite_core::{
    BucketFormat, BuckliteError, ROOT_NODE_ID, Result, SyncMode, decode_chunk, encode_chunk,
    hash_bytes, new_uuid_v7,
};
use bucklite_sqlite::SqliteDb;
use bucklite_storage::{DiskCacheStore, ObjectStore, now_unix_ms};
use bytes::Bytes;
use futures::stream::{self, Stream, StreamExt};
use parking_lot::RwLock;
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

const UPLOAD_CONCURRENCY: usize = 8;

/// Descriptor of one chunk belonging to a virtual file.
#[derive(Debug, Clone)]
struct ChunkRef {
    chunk_index: u64,
    chunk_hash: String,
    byte_offset: u64,
    byte_length: u64,
}

/// App-level POSIX-like Virtual Filesystem backed by `_vfs_nodes` / `_vfs_chunks`
/// in SQLite and immutable content-addressed `.chk` objects in S3/R2.
pub struct Vfs {
    db: Arc<SqliteDb>,
    store: Arc<dyn ObjectStore>,
    format: BucketFormat,
    disk_cache: Option<Arc<DiskCacheStore>>,
    ram_cache: Arc<RwLock<ByteLruCache<String, Bytes>>>,
    known_chunks: Arc<RwLock<HashSet<String>>>,
    pending_uploads: Arc<RwLock<HashMap<String, Vec<u8>>>>,
}

impl std::fmt::Debug for Vfs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vfs")
            .field("chunk_size", &self.format.fs_chunk_size)
            .finish()
    }
}

impl Vfs {
    pub fn new(
        db: Arc<SqliteDb>,
        store: Arc<dyn ObjectStore>,
        format: BucketFormat,
        disk_cache: Option<Arc<DiskCacheStore>>,
        max_ram_cache_bytes: usize,
    ) -> Self {
        Self {
            db,
            store,
            format,
            disk_cache,
            ram_cache: Arc::new(RwLock::new(ByteLruCache::new(max_ram_cache_bytes))),
            known_chunks: Arc::new(RwLock::new(HashSet::new())),
            pending_uploads: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Ensures `_vfs_nodes`, `_vfs_chunks`, and the canonical root directory exist.
    ///
    /// Performs a read-only check first so opening an already-initialized vault
    /// does not dirty any SQLite pages.
    pub async fn init_schema(&self) -> Result<()> {
        let already_initialized = self
            .db
            .with_connection(|conn| {
                let nodes_exists: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_vfs_nodes'",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| BuckliteError::sqlite(format!("schema check failed: {e}")))?;
                if nodes_exists.is_none() {
                    return Ok(false);
                }
                let chunks_exists: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_vfs_chunks'",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| BuckliteError::sqlite(format!("schema check failed: {e}")))?;
                if chunks_exists.is_none() {
                    return Ok(false);
                }
                let root_exists: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM _vfs_nodes WHERE id = ?1 AND deleted_at IS NULL",
                        [ROOT_NODE_ID],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| BuckliteError::sqlite(format!("root check failed: {e}")))?;
                Ok(root_exists.is_some())
            })
            .await?;

        if !already_initialized {
            if self.db.read_only() {
                return Err(BuckliteError::read_only(
                    "VFS schema is not initialized and vault is read-only",
                ));
            }
            let sql = format!("{VFS_SCHEMA_SQL}\n{}", root_node_insert_sql());
            self.db.execute_batch(sql).await?;
        }

        // In Mode B (multi_writer), enable HLC triggers on VFS tables *after* the canonical root
        // directory exists so root initialization never emits spurious oplog entries.
        if self.format.sync_mode == SyncMode::MultiWriter && !self.db.read_only() {
            self.db.enable_multi_writer_table("_vfs_nodes").await?;
            self.db.enable_multi_writer_table("_vfs_chunks").await?;
        }
        Ok(())
    }

    /// Uploads any VFS chunks that were queued while offline in Mode B (`multi_writer`).
    pub async fn flush_pending_chunks(&self) -> Result<usize> {
        let queued: Vec<(String, Vec<u8>)> = {
            let guard = self.pending_uploads.read();
            if guard.is_empty() {
                return Ok(0);
            }
            guard.iter().map(|(h, b)| (h.clone(), b.clone())).collect()
        };

        let mut flushed = 0usize;
        for (hash, encoded) in queued {
            let key = fs_chunk_key("", &hash)?;
            match self
                .store
                .put_if_not_exists(&key, Bytes::from(encoded))
                .await
            {
                Ok(_) | Err(BuckliteError::AlreadyExists { .. }) => {
                    self.pending_uploads.write().remove(&hash);
                    self.known_chunks.write().insert(hash);
                    flushed += 1;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(flushed)
    }

    /// Writes/overwrites a file (upload-before-commit with parallel deduped chunk uploads).
    pub async fn write_file(
        &self,
        path: &str,
        data: &[u8],
        opts: WriteOptions,
    ) -> Result<FileStat> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only("cannot write to read-only vault"));
        }
        let norm = normalize_path(path)?;
        if norm == "/" {
            return Err(BuckliteError::invalid_input(
                "cannot overwrite root '/' as a file",
            ));
        }

        let chunk_size = self.format.fs_chunk_size as usize;
        let mut chunk_refs = Vec::new();
        let mut to_upload = Vec::new();

        for (idx, slice) in data.chunks(chunk_size).enumerate() {
            let hash = hash_bytes(slice);
            let byte_offset = (idx * chunk_size) as u64;
            let byte_length = slice.len() as u64;
            chunk_refs.push(ChunkRef {
                chunk_index: idx as u64,
                chunk_hash: hash.clone(),
                byte_offset,
                byte_length,
            });
            if !self.known_chunks.read().contains(&hash) {
                to_upload.push((hash, slice.to_vec()));
            }
        }

        // Deduplicate within this single file upload as well.
        let mut seen = HashSet::new();
        let unique_uploads: Vec<(String, Vec<u8>)> = to_upload
            .into_iter()
            .filter(|(h, _)| seen.insert(h.clone()))
            .collect();

        upload_chunks_parallel(
            &self.store,
            self.format.compression,
            self.format.sync_mode,
            &self.known_chunks,
            &self.pending_uploads,
            &self.ram_cache,
            self.disk_cache.as_deref(),
            unique_uploads,
        )
        .await?;

        self.commit_file_metadata(&norm, data.len() as u64, chunk_refs, opts)
            .await
    }

    /// Reads an entire file into memory.
    pub async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let stat = self
            .stat(path)
            .await?
            .ok_or_else(|| BuckliteError::not_found(format!("file not found: {path}")))?;
        if stat.kind != FileKind::File {
            return Err(BuckliteError::invalid_input(format!(
                "path is a directory, not a file: {path}"
            )));
        }
        if stat.size == 0 {
            return Ok(Vec::new());
        }
        self.read_range_by_node(&stat.id, 0, stat.size).await
    }

    /// Reads `[offset, offset + length)` by fetching ONLY overlapping chunks from S3/R2.
    pub async fn read_range(&self, path: &str, offset: u64, length: u64) -> Result<Vec<u8>> {
        let stat = self
            .stat(path)
            .await?
            .ok_or_else(|| BuckliteError::not_found(format!("file not found: {path}")))?;
        if stat.kind != FileKind::File {
            return Err(BuckliteError::invalid_input(format!(
                "path is a directory, not a file: {path}"
            )));
        }
        if length == 0 || offset >= stat.size {
            return Ok(Vec::new());
        }
        let clamped_len = length.min(stat.size - offset);
        self.read_range_by_node(&stat.id, offset, clamped_len).await
    }

    async fn read_range_by_node(&self, node_id: &str, offset: u64, length: u64) -> Result<Vec<u8>> {
        let end = offset.saturating_add(length);
        let nid = node_id.to_string();
        let chunks = self
            .db
            .with_connection(move |conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT chunk_index, chunk_hash, byte_offset, byte_length \
                         FROM _vfs_chunks \
                         WHERE node_id = ?1 AND (byte_offset + byte_length) > ?2 AND byte_offset < ?3 \
                         ORDER BY chunk_index ASC",
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("chunk query failed: {e}")))?;
                let rows = stmt
                    .query_map(params![nid, offset as i64, end as i64], |r| {
                        Ok(ChunkRef {
                            chunk_index: r.get::<_, i64>(0)? as u64,
                            chunk_hash: r.get(1)?,
                            byte_offset: r.get::<_, i64>(2)? as u64,
                            byte_length: r.get::<_, i64>(3)? as u64,
                        })
                    })
                    .map_err(|e| BuckliteError::sqlite(format!("chunk query failed: {e}")))?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(|e| BuckliteError::sqlite(format!("chunk row error: {e}")))?);
                }
                Ok(out)
            })
            .await?;

        let mut result = Vec::with_capacity(length as usize);
        for cref in chunks {
            let data = self.fetch_chunk(&cref.chunk_hash).await?;
            let chunk_start = cref.byte_offset;
            let chunk_end = cref.byte_offset + cref.byte_length;
            let copy_start = offset.max(chunk_start) - chunk_start;
            let copy_end = end.min(chunk_end) - chunk_start;
            if copy_end > copy_start {
                result.extend_from_slice(&data[copy_start as usize..copy_end as usize]);
            }
        }
        Ok(result)
    }

    async fn fetch_chunk(&self, hash: &str) -> Result<Bytes> {
        if let Some(cached) = self.ram_cache.write().get(&hash.to_string()).cloned() {
            return Ok(cached);
        }

        if let Some(disk) = &self.disk_cache {
            let dkey = format!("chk:{hash}");
            if let Some(raw) = disk.get(&dkey) {
                let bytes = Bytes::from(raw);
                self.ram_cache
                    .write()
                    .insert(hash.to_string(), bytes.clone(), bytes.len());
                return Ok(bytes);
            }
        }

        let key = fs_chunk_key("", hash)?;
        let out = self.store.get(&key).await?;
        let raw = decode_chunk(&out.data, Some(hash))?;
        let bytes = Bytes::from(raw);

        if let Some(disk) = &self.disk_cache {
            let _ = disk.put(&format!("chk:{hash}"), &bytes);
        }
        self.ram_cache
            .write()
            .insert(hash.to_string(), bytes.clone(), bytes.len());
        self.known_chunks.write().insert(hash.to_string());
        Ok(bytes)
    }

    /// Opens a sequential async read stream yielding one decoded chunk at a time.
    pub async fn open_read_stream(&self, path: &str) -> Result<VfsReadStream> {
        let stat = self
            .stat(path)
            .await?
            .ok_or_else(|| BuckliteError::not_found(format!("file not found: {path}")))?;
        if stat.kind != FileKind::File {
            return Err(BuckliteError::invalid_input(format!(
                "path is a directory, not a file: {path}"
            )));
        }
        let nid = stat.id.clone();
        let chunks = self
            .db
            .with_connection(move |conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT chunk_index, chunk_hash, byte_offset, byte_length \
                         FROM _vfs_chunks WHERE node_id = ?1 ORDER BY chunk_index ASC",
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("chunk query failed: {e}")))?;
                let rows = stmt
                    .query_map([nid], |r| {
                        Ok(ChunkRef {
                            chunk_index: r.get::<_, i64>(0)? as u64,
                            chunk_hash: r.get(1)?,
                            byte_offset: r.get::<_, i64>(2)? as u64,
                            byte_length: r.get::<_, i64>(3)? as u64,
                        })
                    })
                    .map_err(|e| BuckliteError::sqlite(format!("chunk query failed: {e}")))?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(
                        row.map_err(|e| BuckliteError::sqlite(format!("chunk row error: {e}")))?,
                    );
                }
                Ok(out)
            })
            .await?;

        let store = Arc::clone(&self.store);
        let disk_cache = self.disk_cache.clone();
        let ram_cache = Arc::clone(&self.ram_cache);
        let known_chunks = Arc::clone(&self.known_chunks);

        let inner = stream::unfold(
            (
                chunks.into_iter(),
                store,
                disk_cache,
                ram_cache,
                known_chunks,
            ),
            |(mut iter, store, disk_cache, ram_cache, known_chunks)| async move {
                let cref = iter.next()?;
                let res: Result<Bytes> = async {
                    if let Some(cached) = ram_cache.write().get(&cref.chunk_hash).cloned() {
                        return Ok(cached);
                    }
                    if let Some(disk) = &disk_cache
                        && let Some(raw) = disk.get(&format!("chk:{}", cref.chunk_hash))
                    {
                        let bytes = Bytes::from(raw);
                        ram_cache.write().insert(
                            cref.chunk_hash.clone(),
                            bytes.clone(),
                            bytes.len(),
                        );
                        return Ok(bytes);
                    }
                    let key = fs_chunk_key("", &cref.chunk_hash)?;
                    let out = store.get(&key).await?;
                    let raw = decode_chunk(&out.data, Some(&cref.chunk_hash))?;
                    let bytes = Bytes::from(raw);
                    if let Some(disk) = &disk_cache {
                        let _ = disk.put(&format!("chk:{}", cref.chunk_hash), &bytes);
                    }
                    ram_cache
                        .write()
                        .insert(cref.chunk_hash.clone(), bytes.clone(), bytes.len());
                    known_chunks.write().insert(cref.chunk_hash.clone());
                    Ok(bytes)
                }
                .await;
                Some((res, (iter, store, disk_cache, ram_cache, known_chunks)))
            },
        );

        Ok(VfsReadStream {
            inner: Box::pin(inner),
        })
    }

    /// Opens a streaming writer that uploads chunks to S3/R2 as each `fs_chunk_size` boundary fills.
    pub fn open_write_stream(&self, path: &str, opts: WriteOptions) -> Result<VfsWriteStream> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only("cannot write to read-only vault"));
        }
        let norm = normalize_path(path)?;
        if norm == "/" {
            return Err(BuckliteError::invalid_input(
                "cannot overwrite root '/' as a file",
            ));
        }
        Ok(VfsWriteStream {
            vfs: Self {
                db: Arc::clone(&self.db),
                store: Arc::clone(&self.store),
                format: self.format.clone(),
                disk_cache: self.disk_cache.clone(),
                ram_cache: Arc::clone(&self.ram_cache),
                known_chunks: Arc::clone(&self.known_chunks),
                pending_uploads: Arc::clone(&self.pending_uploads),
            },
            path: norm,
            opts,
            buf: Vec::new(),
            chunks: Vec::new(),
            total_size: 0,
        })
    }

    /// Looks up metadata for a file or directory directly from SQLite.
    pub async fn stat(&self, path: &str) -> Result<Option<FileStat>> {
        let norm = normalize_path(path)?;
        self.db
            .with_connection(move |conn| resolve_path(conn, &norm))
            .await
    }

    /// Lists direct active children of a directory from SQLite.
    pub async fn readdir(&self, path: &str) -> Result<Vec<FileStat>> {
        let norm = normalize_path(path)?;
        self.db
            .with_connection(move |conn| {
                let dir = resolve_path(conn, &norm)?.ok_or_else(|| {
                    BuckliteError::not_found(format!("directory not found: {norm}"))
                })?;
                if dir.kind != FileKind::Dir {
                    return Err(BuckliteError::invalid_input(format!(
                        "path is not a directory: {norm}"
                    )));
                }
                let mut stmt = conn
                    .prepare(
                        "SELECT id, name, kind, size, mime_type, meta_json, created_at, updated_at \
                         FROM _vfs_nodes \
                         WHERE parent_id = ?1 AND deleted_at IS NULL \
                         ORDER BY name ASC",
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("readdir query failed: {e}")))?;
                let rows = stmt
                    .query_map([dir.id], |r| {
                        let id: String = r.get(0)?;
                        let name: String = r.get(1)?;
                        let kind_str: String = r.get(2)?;
                        let size: i64 = r.get(3)?;
                        let mime_type: Option<String> = r.get(4)?;
                        let meta_json: Option<String> = r.get(5)?;
                        let created_at: i64 = r.get(6)?;
                        let updated_at: i64 = r.get(7)?;
                        Ok((
                            id, name, kind_str, size, mime_type, meta_json, created_at, updated_at,
                        ))
                    })
                    .map_err(|e| BuckliteError::sqlite(format!("readdir failed: {e}")))?;

                let mut out = Vec::new();
                for row in rows {
                    let (id, name, kind_str, size, mime_type, meta_json, created_at, updated_at) =
                        row.map_err(|e| BuckliteError::sqlite(format!("readdir row error: {e}")))?;
                    let meta = meta_json
                        .as_deref()
                        .and_then(|s| serde_json::from_str(s).ok());
                    out.push(FileStat {
                        id,
                        path: join_child(&norm, &name),
                        name,
                        kind: parse_kind(&kind_str)?,
                        size: size.max(0) as u64,
                        mime_type,
                        meta,
                        created_at: created_at.max(0) as u64,
                        updated_at: updated_at.max(0) as u64,
                    });
                }
                Ok(out)
            })
            .await
    }

    /// Creates a directory (and missing parents when `recursive == true`).
    pub async fn mkdir(&self, path: &str, recursive: bool) -> Result<FileStat> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only("cannot mkdir on read-only vault"));
        }
        let norm = normalize_path(path)?;
        let now_ms = now_unix_ms();
        self.db
            .with_transaction(move |tx| {
                if norm == "/" {
                    return resolve_path_tx(tx, "/")?
                        .ok_or_else(|| BuckliteError::not_found("root directory missing"));
                }
                if recursive {
                    ensure_dir_tx(tx, &norm, now_ms)
                } else {
                    let (parent_path, name) = split_parent(&norm)?;
                    let parent = resolve_path_tx(tx, &parent_path)?.ok_or_else(|| {
                        BuckliteError::not_found(format!(
                            "parent directory not found: {parent_path}"
                        ))
                    })?;
                    if parent.kind != FileKind::Dir {
                        return Err(BuckliteError::invalid_input(format!(
                            "parent path is not a directory: {parent_path}"
                        )));
                    }
                    if resolve_child_tx(tx, &parent.id, &parent_path, &name)?.is_some() {
                        return Err(BuckliteError::already_exists(format!(
                            "path already exists: {norm}"
                        )));
                    }
                    let id = new_uuid_v7();
                    tx.execute(
                        "INSERT INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) \
                         VALUES (?1, ?2, ?3, 'dir', 0, ?4, ?4)",
                        params![id, parent.id, name, now_ms as i64],
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("mkdir insert failed: {e}")))?;
                    Ok(FileStat {
                        id,
                        path: norm,
                        name,
                        kind: FileKind::Dir,
                        size: 0,
                        mime_type: None,
                        meta: None,
                        created_at: now_ms,
                        updated_at: now_ms,
                    })
                }
            })
            .await
    }

    /// Atomically moves/renames a file or directory inside SQLite with zero S3/R2 data copies.
    pub async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only("cannot rename on read-only vault"));
        }
        let old_norm = normalize_path(old_path)?;
        let new_norm = normalize_path(new_path)?;
        if old_norm == "/" || new_norm == "/" {
            return Err(BuckliteError::invalid_input("cannot rename root '/'"));
        }
        if old_norm == new_norm {
            return Ok(());
        }
        if new_norm.starts_with(&format!("{old_norm}/")) {
            return Err(BuckliteError::invalid_input(format!(
                "cannot move directory {old_norm} into its own subtree {new_norm}"
            )));
        }
        let now_ms = now_unix_ms();
        self.db
            .with_transaction(move |tx| {
                let src = resolve_path_tx(tx, &old_norm)?
                    .ok_or_else(|| BuckliteError::not_found(format!("path not found: {old_norm}")))?;
                let (dst_parent_path, dst_name) = split_parent(&new_norm)?;
                let dst_parent = resolve_path_tx(tx, &dst_parent_path)?.ok_or_else(|| {
                    BuckliteError::not_found(format!(
                        "destination parent directory not found: {dst_parent_path}"
                    ))
                })?;
                if dst_parent.kind != FileKind::Dir {
                    return Err(BuckliteError::invalid_input(format!(
                        "destination parent is not a directory: {dst_parent_path}"
                    )));
                }
                if let Some(existing) = resolve_child_tx(tx, &dst_parent.id, &dst_parent_path, &dst_name)? {
                    if existing.kind == FileKind::Dir {
                        return Err(BuckliteError::already_exists(format!(
                            "destination directory already exists: {new_norm}"
                        )));
                    }
                    // Overwrite existing file atomically via soft-delete tombstone.
                    tx.execute(
                        "UPDATE _vfs_nodes SET deleted_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now_ms as i64, existing.id],
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("rename overwrite failed: {e}")))?;
                }
                tx.execute(
                    "UPDATE _vfs_nodes SET parent_id = ?1, name = ?2, updated_at = ?3 WHERE id = ?4",
                    params![dst_parent.id, dst_name, now_ms as i64, src.id],
                )
                .map_err(|e| BuckliteError::sqlite(format!("rename update failed: {e}")))?;
                Ok(())
            })
            .await
    }

    /// Soft-deletes a file (`deleted_at = now_ms`). Its chunks are swept later by `gc_chunks`.
    pub async fn unlink(&self, path: &str) -> Result<()> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only("cannot unlink on read-only vault"));
        }
        let norm = normalize_path(path)?;
        let now_ms = now_unix_ms();
        self.db
            .with_transaction(move |tx| {
                let node = resolve_path_tx(tx, &norm)?
                    .ok_or_else(|| BuckliteError::not_found(format!("file not found: {norm}")))?;
                if node.kind != FileKind::File {
                    return Err(BuckliteError::invalid_input(format!(
                        "cannot unlink directory {norm}; use rmdir"
                    )));
                }
                tx.execute(
                    "UPDATE _vfs_nodes SET deleted_at = ?1, updated_at = ?1 WHERE id = ?2",
                    params![now_ms as i64, node.id],
                )
                .map_err(|e| BuckliteError::sqlite(format!("unlink failed: {e}")))?;
                Ok(())
            })
            .await
    }

    /// Soft-deletes an empty directory (or an entire subtree when `recursive == true`).
    pub async fn rmdir(&self, path: &str, recursive: bool) -> Result<()> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only("cannot rmdir on read-only vault"));
        }
        let norm = normalize_path(path)?;
        if norm == "/" {
            return Err(BuckliteError::invalid_input(
                "cannot remove root directory '/'",
            ));
        }
        let now_ms = now_unix_ms();
        self.db
            .with_transaction(move |tx| {
                let node = resolve_path_tx(tx, &norm)?
                    .ok_or_else(|| BuckliteError::not_found(format!("directory not found: {norm}")))?;
                if node.kind != FileKind::Dir {
                    return Err(BuckliteError::invalid_input(format!(
                        "path is not a directory: {norm}"
                    )));
                }
                if !recursive {
                    let child_count: i64 = tx
                        .query_row(
                            "SELECT COUNT(*) FROM _vfs_nodes WHERE parent_id = ?1 AND deleted_at IS NULL",
                            [&node.id],
                            |r| r.get(0),
                        )
                        .map_err(|e| BuckliteError::sqlite(format!("rmdir check failed: {e}")))?;
                    if child_count > 0 {
                        return Err(BuckliteError::invalid_input(format!(
                            "directory is not empty: {norm}"
                        )));
                    }
                    tx.execute(
                        "UPDATE _vfs_nodes SET deleted_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now_ms as i64, node.id],
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("rmdir failed: {e}")))?;
                } else {
                    tx.execute(
                        "WITH RECURSIVE subtree(id) AS ( \
                            SELECT ?1 \
                            UNION ALL \
                            SELECT n.id FROM _vfs_nodes n \
                            INNER JOIN subtree s ON n.parent_id = s.id \
                            WHERE n.deleted_at IS NULL \
                         ) \
                         UPDATE _vfs_nodes SET deleted_at = ?2, updated_at = ?2 \
                         WHERE id IN (SELECT id FROM subtree)",
                        params![node.id, now_ms as i64],
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("recursive rmdir failed: {e}")))?;
                }
                Ok(())
            })
            .await
    }

    /// Runs mark-and-sweep GC over `chunks/fs/`, deleting unreferenced chunks older than `grace_period_ms`.
    pub async fn gc_chunks(&self, opts: ChunkGcOptions) -> Result<ChunkGcResult> {
        if self.db.read_only() {
            return Err(BuckliteError::read_only(
                "cannot run chunk GC on read-only vault",
            ));
        }

        // Mark phase: collect all chunk hashes referenced by active (non-deleted) file nodes.
        let live_set: HashSet<String> = self
            .db
            .with_connection(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT DISTINCT c.chunk_hash \
                         FROM _vfs_chunks c \
                         INNER JOIN _vfs_nodes n ON c.node_id = n.id \
                         WHERE n.deleted_at IS NULL",
                    )
                    .map_err(|e| BuckliteError::sqlite(format!("GC mark query failed: {e}")))?;
                let rows = stmt
                    .query_map([], |r| r.get::<_, String>(0))
                    .map_err(|e| BuckliteError::sqlite(format!("GC mark query failed: {e}")))?;
                let mut set = HashSet::new();
                for row in rows {
                    set.insert(
                        row.map_err(|e| BuckliteError::sqlite(format!("GC row error: {e}")))?,
                    );
                }
                Ok(set)
            })
            .await?;

        // Sweep phase.
        let objects = self.store.list(&fs_chunks_prefix("")).await?;
        let now_ms = now_unix_ms();
        let scanned_chunks = objects.len() as u64;
        let live_chunks = live_set.len() as u64;
        let mut deleted_chunks = 0u64;
        let mut reclaimed_bytes = 0u64;

        for obj in objects {
            let Some(hash) = parse_chunk_hash_from_key(&obj.key) else {
                continue;
            };
            if live_set.contains(hash) {
                continue;
            }
            if obj.last_modified_ms.saturating_add(opts.grace_period_ms) <= now_ms {
                self.store.delete(&obj.key).await?;
                self.ram_cache.write().remove(&hash.to_string());
                self.known_chunks.write().remove(hash);
                if let Some(disk) = &self.disk_cache {
                    disk.remove(&format!("chk:{hash}"));
                }
                deleted_chunks += 1;
                reclaimed_bytes += obj.size;
            }
        }

        let result = ChunkGcResult {
            scanned_chunks,
            live_chunks,
            deleted_chunks,
            reclaimed_bytes,
        };

        if opts.write_audit_log {
            let audit_key = gc_sweep_key("", now_ms);
            let payload = serde_json::to_vec_pretty(&result)
                .map_err(|e| BuckliteError::internal(format!("GC audit serialize failed: {e}")))?;
            self.store.put(&audit_key, Bytes::from(payload)).await?;
        }

        Ok(result)
    }

    async fn commit_file_metadata(
        &self,
        norm: &str,
        total_size: u64,
        chunk_refs: Vec<ChunkRef>,
        opts: WriteOptions,
    ) -> Result<FileStat> {
        let norm_owned = norm.to_string();
        let now_ms = now_unix_ms();
        let meta_json = opts
            .meta
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| BuckliteError::invalid_input(format!("invalid meta JSON: {e}")))?;

        self.db
            .with_transaction(move |tx| {
                let (parent_path, name) = split_parent(&norm_owned)?;
                let parent = if opts.create_parents {
                    ensure_dir_tx(tx, &parent_path, now_ms)?
                } else {
                    let p = resolve_path_tx(tx, &parent_path)?.ok_or_else(|| {
                        BuckliteError::not_found(format!(
                            "parent directory not found: {parent_path}"
                        ))
                    })?;
                    if p.kind != FileKind::Dir {
                        return Err(BuckliteError::invalid_input(format!(
                            "parent path is not a directory: {parent_path}"
                        )));
                    }
                    p
                };

                let (node_id, created_at) =
                    match resolve_child_tx(tx, &parent.id, &parent_path, &name)? {
                        Some(existing) => {
                            if existing.kind != FileKind::File {
                                return Err(BuckliteError::already_exists(format!(
                                    "directory already exists at path: {norm_owned}"
                                )));
                            }
                            tx.execute(
                                "UPDATE _vfs_nodes \
                                 SET size = ?1, mime_type = ?2, meta_json = ?3, updated_at = ?4 \
                                 WHERE id = ?5",
                                params![
                                    total_size as i64,
                                    opts.mime_type,
                                    meta_json,
                                    now_ms as i64,
                                    existing.id
                                ],
                            )
                            .map_err(|e| {
                                BuckliteError::sqlite(format!("file node update failed: {e}"))
                            })?;
                            tx.execute(
                                "DELETE FROM _vfs_chunks WHERE node_id = ?1",
                                [&existing.id],
                            )
                            .map_err(|e| {
                                BuckliteError::sqlite(format!("old chunks delete failed: {e}"))
                            })?;
                            (existing.id, existing.created_at)
                        }
                        None => {
                            let id = new_uuid_v7();
                            tx.execute(
                                "INSERT INTO _vfs_nodes \
                                 (id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at) \
                                 VALUES (?1, ?2, ?3, 'file', ?4, ?5, ?6, ?7, ?7)",
                                params![
                                    id,
                                    parent.id,
                                    name,
                                    total_size as i64,
                                    opts.mime_type,
                                    meta_json,
                                    now_ms as i64
                                ],
                            )
                            .map_err(|e| {
                                BuckliteError::sqlite(format!("file node insert failed: {e}"))
                            })?;
                            (id, now_ms)
                        }
                    };

                {
                    let mut stmt = tx
                        .prepare(
                            "INSERT INTO _vfs_chunks \
                             (node_id, chunk_index, chunk_hash, byte_offset, byte_length) \
                             VALUES (?1, ?2, ?3, ?4, ?5)",
                        )
                        .map_err(|e| {
                            BuckliteError::sqlite(format!("chunk insert prepare failed: {e}"))
                        })?;
                    for cref in &chunk_refs {
                        stmt.execute(params![
                            node_id,
                            cref.chunk_index as i64,
                            cref.chunk_hash,
                            cref.byte_offset as i64,
                            cref.byte_length as i64,
                        ])
                        .map_err(|e| {
                            BuckliteError::sqlite(format!("chunk insert failed: {e}"))
                        })?;
                    }
                }

                Ok(FileStat {
                    id: node_id,
                    path: norm_owned,
                    name,
                    kind: FileKind::File,
                    size: total_size,
                    mime_type: opts.mime_type,
                    meta: opts.meta,
                    created_at,
                    updated_at: now_ms,
                })
            })
            .await
    }
}

/// Async stream yielding decoded file chunks sequentially.
pub struct VfsReadStream {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>,
}

impl Stream for VfsReadStream {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// Streaming writer that uploads full `fs_chunk_size` chunks as data arrives
/// and commits SQLite metadata atomically on `finish()`.
pub struct VfsWriteStream {
    vfs: Vfs,
    path: String,
    opts: WriteOptions,
    buf: Vec<u8>,
    chunks: Vec<ChunkRef>,
    total_size: u64,
}

impl VfsWriteStream {
    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        let chunk_size = self.vfs.format.fs_chunk_size as usize;
        self.buf.extend_from_slice(data);

        let mut to_upload = Vec::new();
        while self.buf.len() >= chunk_size {
            let chunk: Vec<u8> = self.buf.drain(..chunk_size).collect();
            let hash = hash_bytes(&chunk);
            let idx = self.chunks.len() as u64;
            let byte_offset = self.total_size;
            let byte_length = chunk.len() as u64;
            self.total_size += byte_length;
            self.chunks.push(ChunkRef {
                chunk_index: idx,
                chunk_hash: hash.clone(),
                byte_offset,
                byte_length,
            });
            if !self.vfs.known_chunks.read().contains(&hash) {
                to_upload.push((hash, chunk));
            }
        }

        if !to_upload.is_empty() {
            upload_chunks_parallel(
                &self.vfs.store,
                self.vfs.format.compression,
                self.vfs.format.sync_mode,
                &self.vfs.known_chunks,
                &self.vfs.pending_uploads,
                &self.vfs.ram_cache,
                self.vfs.disk_cache.as_deref(),
                to_upload,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<FileStat> {
        if !self.buf.is_empty() {
            let chunk = std::mem::take(&mut self.buf);
            let hash = hash_bytes(&chunk);
            let idx = self.chunks.len() as u64;
            let byte_offset = self.total_size;
            let byte_length = chunk.len() as u64;
            self.total_size += byte_length;
            self.chunks.push(ChunkRef {
                chunk_index: idx,
                chunk_hash: hash.clone(),
                byte_offset,
                byte_length,
            });
            if !self.vfs.known_chunks.read().contains(&hash) {
                upload_chunks_parallel(
                    &self.vfs.store,
                    self.vfs.format.compression,
                    self.vfs.format.sync_mode,
                    &self.vfs.known_chunks,
                    &self.vfs.pending_uploads,
                    &self.vfs.ram_cache,
                    self.vfs.disk_cache.as_deref(),
                    vec![(hash, chunk)],
                )
                .await?;
            }
        }

        self.vfs
            .commit_file_metadata(&self.path, self.total_size, self.chunks, self.opts)
            .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn upload_chunks_parallel(
    store: &Arc<dyn ObjectStore>,
    compression: bucklite_core::Compression,
    sync_mode: SyncMode,
    known_chunks: &Arc<RwLock<HashSet<String>>>,
    pending_uploads: &Arc<RwLock<HashMap<String, Vec<u8>>>>,
    ram_cache: &Arc<RwLock<ByteLruCache<String, Bytes>>>,
    disk_cache: Option<&DiskCacheStore>,
    uploads: Vec<(String, Vec<u8>)>,
) -> Result<()> {
    if uploads.is_empty() {
        return Ok(());
    }
    let mut results = stream::iter(uploads.into_iter().map(|(expected_hash, raw)| async move {
        let (computed_hash, encoded) = encode_chunk(&raw, compression)?;
        debug_assert_eq!(computed_hash, expected_hash);
        let key = fs_chunk_key("", &computed_hash)?;
        match store
            .put_if_not_exists(&key, Bytes::from(encoded.clone()))
            .await
        {
            Ok(_) | Err(BuckliteError::AlreadyExists { .. }) => {
                known_chunks.write().insert(computed_hash.clone());
            }
            Err(BuckliteError::Storage { .. }) if sync_mode == SyncMode::MultiWriter => {
                // Offline-first Mode B: queue encoded chunk until sync() reconnects.
                pending_uploads
                    .write()
                    .insert(computed_hash.clone(), encoded);
            }
            Err(e) => return Err(e),
        }
        let raw_bytes = Bytes::from(raw);
        if let Some(disk) = disk_cache {
            let _ = disk.put(&format!("chk:{computed_hash}"), &raw_bytes);
        }
        ram_cache
            .write()
            .insert(computed_hash, raw_bytes.clone(), raw_bytes.len());
        Ok(())
    }))
    .buffer_unordered(UPLOAD_CONCURRENCY);

    while let Some(res) = results.next().await {
        res?;
    }
    Ok(())
}

fn parse_kind(s: &str) -> Result<FileKind> {
    match s {
        "file" => Ok(FileKind::File),
        "dir" => Ok(FileKind::Dir),
        other => Err(BuckliteError::corrupt_chunk(format!(
            "invalid _vfs_nodes kind: {other:?}"
        ))),
    }
}

fn resolve_path(conn: &rusqlite::Connection, norm: &str) -> Result<Option<FileStat>> {
    if norm == "/" {
        return resolve_root(conn);
    }
    let mut parent_id = ROOT_NODE_ID.to_string();
    let mut cur_path = "/".to_string();
    let mut last_stat = None;
    for comp in path_components(norm) {
        let next_path = join_child(&cur_path, comp);
        let row = conn
            .query_row(
                "SELECT id, name, kind, size, mime_type, meta_json, created_at, updated_at \
                 FROM _vfs_nodes \
                 WHERE parent_id = ?1 AND name = ?2 AND deleted_at IS NULL",
                params![parent_id, comp],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, i64>(7)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| BuckliteError::sqlite(format!("path lookup failed: {e}")))?;
        let Some((id, name, kind_str, size, mime_type, meta_json, created_at, updated_at)) = row
        else {
            return Ok(None);
        };
        let meta = meta_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        parent_id = id.clone();
        cur_path = next_path.clone();
        last_stat = Some(FileStat {
            id,
            path: next_path,
            name,
            kind: parse_kind(&kind_str)?,
            size: size.max(0) as u64,
            mime_type,
            meta,
            created_at: created_at.max(0) as u64,
            updated_at: updated_at.max(0) as u64,
        });
    }
    Ok(last_stat)
}

fn resolve_root(conn: &rusqlite::Connection) -> Result<Option<FileStat>> {
    let row = conn
        .query_row(
            "SELECT id, created_at, updated_at FROM _vfs_nodes WHERE id = ?1 AND deleted_at IS NULL",
            [ROOT_NODE_ID],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)),
        )
        .optional()
        .map_err(|e| BuckliteError::sqlite(format!("root lookup failed: {e}")))?;
    Ok(row.map(|(id, created_at, updated_at)| FileStat {
        id,
        path: "/".to_string(),
        name: String::new(),
        kind: FileKind::Dir,
        size: 0,
        mime_type: None,
        meta: None,
        created_at: created_at.max(0) as u64,
        updated_at: updated_at.max(0) as u64,
    }))
}

fn resolve_path_tx(tx: &Transaction<'_>, norm: &str) -> Result<Option<FileStat>> {
    resolve_path(tx, norm)
}

fn resolve_child_tx(
    tx: &Transaction<'_>,
    parent_id: &str,
    parent_path: &str,
    name: &str,
) -> Result<Option<FileStat>> {
    let row = tx
        .query_row(
            "SELECT id, name, kind, size, mime_type, meta_json, created_at, updated_at \
             FROM _vfs_nodes \
             WHERE parent_id = ?1 AND name = ?2 AND deleted_at IS NULL",
            params![parent_id, name],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, i64>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            },
        )
        .optional()
        .map_err(|e| BuckliteError::sqlite(format!("child lookup failed: {e}")))?;
    match row {
        Some((id, name, kind_str, size, mime_type, meta_json, created_at, updated_at)) => {
            let meta = meta_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            Ok(Some(FileStat {
                id,
                path: join_child(parent_path, &name),
                name,
                kind: parse_kind(&kind_str)?,
                size: size.max(0) as u64,
                mime_type,
                meta,
                created_at: created_at.max(0) as u64,
                updated_at: updated_at.max(0) as u64,
            }))
        }
        None => Ok(None),
    }
}

fn ensure_dir_tx(tx: &Transaction<'_>, norm: &str, now_ms: u64) -> Result<FileStat> {
    if norm == "/" {
        return resolve_root(tx)?.ok_or_else(|| BuckliteError::not_found("root directory missing"));
    }
    let mut parent_id = ROOT_NODE_ID.to_string();
    let mut cur_path = "/".to_string();
    let mut current =
        resolve_root(tx)?.ok_or_else(|| BuckliteError::not_found("root directory missing"))?;

    for comp in path_components(norm) {
        if let Some(existing) = resolve_child_tx(tx, &parent_id, &cur_path, comp)? {
            if existing.kind != FileKind::Dir {
                return Err(BuckliteError::already_exists(format!(
                    "file already exists where directory is required: {}",
                    existing.path
                )));
            }
            parent_id = existing.id.clone();
            cur_path = existing.path.clone();
            current = existing;
        } else {
            let id = new_uuid_v7();
            let next_path = join_child(&cur_path, comp);
            tx.execute(
                "INSERT INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, 'dir', 0, ?4, ?4)",
                params![id, parent_id, comp, now_ms as i64],
            )
            .map_err(|e| BuckliteError::sqlite(format!("parent dir insert failed: {e}")))?;
            current = FileStat {
                id: id.clone(),
                path: next_path.clone(),
                name: comp.to_string(),
                kind: FileKind::Dir,
                size: 0,
                mime_type: None,
                meta: None,
                created_at: now_ms,
                updated_at: now_ms,
            };
            parent_id = id;
            cur_path = next_path;
        }
    }
    Ok(current)
}
