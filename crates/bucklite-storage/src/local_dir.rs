//! Plain local directory [`ObjectStore`] backend for self-hosting without S3/R2.
//!
//! Provides crash-safe atomic writes (temp file -> `sync_data` -> `rename`), seek-based
//! `get_range` reads, deterministic BLAKE3 ETags, and cross-process CAS serialization via
//! a lock file (`.bucklite-cas.lock`) using standard library `File::lock()`.

use crate::{ConditionalGet, GetOutput, ObjectMeta, ObjectStore};
use async_trait::async_trait;
use bucklite_core::{BuckliteError, Result, hash_bytes};
use bytes::Bytes;
use parking_lot::Mutex;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::UNIX_EPOCH;

const LOCK_FILE_NAME: &str = ".bucklite-cas.lock";
const TMP_PREFIX: &str = ".bucklite-tmp-";

/// Plain local filesystem directory backend implementing [`ObjectStore`].
#[derive(Debug)]
pub struct LocalDirStore {
    root: PathBuf,
    /// Intra-process mutex paired with OS file locking on `.bucklite-cas.lock`
    /// so CAS operations are atomic both across threads and across processes.
    cas_mu: Mutex<()>,
    tmp_seq: AtomicU64,
}

impl LocalDirStore {
    /// Opens (creating if needed) a vault directory at `root`.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).map_err(|e| {
            BuckliteError::storage(format!(
                "failed to create local store directory {}: {e}",
                root.display()
            ))
        })?;
        Ok(Self {
            root,
            cas_mu: Mutex::new(()),
            tmp_seq: AtomicU64::new(0),
        })
    }

    /// Parses a `file://` URI (`file:///abs/path` or `file://./rel/path`) and opens the directory.
    pub fn from_uri(uri: &str) -> Result<Self> {
        let path = parse_file_uri(uri)?;
        Self::open(path)
    }

    /// Returns the root directory path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn key_to_path(&self, key: &str) -> Result<PathBuf> {
        if key.is_empty() {
            return Err(BuckliteError::invalid_input("object key cannot be empty"));
        }
        if key.contains('\0') || key.contains('\\') {
            return Err(BuckliteError::invalid_input(format!(
                "invalid characters in object key {key:?}"
            )));
        }
        let rel = Path::new(key);
        if rel.is_absolute() {
            return Err(BuckliteError::invalid_input(format!(
                "object key must be relative: {key:?}"
            )));
        }
        let mut full = self.root.clone();
        for comp in rel.components() {
            match comp {
                Component::Normal(seg) => {
                    let s = seg.to_string_lossy();
                    if s == LOCK_FILE_NAME || s.starts_with(TMP_PREFIX) {
                        return Err(BuckliteError::invalid_input(format!(
                            "reserved object key segment {s:?}"
                        )));
                    }
                    full.push(seg);
                }
                Component::CurDir => continue,
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(BuckliteError::invalid_input(format!(
                        "path traversal rejected in object key {key:?}"
                    )));
                }
            }
        }
        Ok(full)
    }

    fn with_cas_lock<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let _guard = self.cas_mu.lock();
        let lock_path = self.root.join(LOCK_FILE_NAME);
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| BuckliteError::storage(format!("failed to open lock file: {e}")))?;
        lock_file
            .lock()
            .map_err(|e| BuckliteError::storage(format!("failed to acquire lock file: {e}")))?;
        let res = f();
        let _ = lock_file.unlock();
        res
    }

    fn file_meta_and_etag(path: &Path, key: &str, compute_etag: bool) -> Result<ObjectMeta> {
        let meta = fs::metadata(path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                BuckliteError::not_found(format!("object not found: {key}"))
            } else {
                BuckliteError::storage(format!("failed to stat {key}: {e}"))
            }
        })?;
        if !meta.is_file() {
            return Err(BuckliteError::not_found(format!("object not found: {key}")));
        }
        let etag = if compute_etag {
            let bytes = fs::read(path).map_err(|e| {
                BuckliteError::storage(format!("failed to read {key} for etag: {e}"))
            })?;
            format!("\"{}\"", hash_bytes(&bytes))
        } else {
            String::new()
        };
        let last_modified_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Ok(ObjectMeta {
            key: key.to_string(),
            size: meta.len(),
            etag,
            last_modified_ms,
        })
    }

    fn write_atomic(&self, path: &Path, key: &str, data: &[u8]) -> Result<ObjectMeta> {
        let parent = path
            .parent()
            .ok_or_else(|| BuckliteError::invalid_input(format!("invalid path for key {key}")))?;
        fs::create_dir_all(parent)
            .map_err(|e| BuckliteError::storage(format!("failed to create directory: {e}")))?;

        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let tmp_path = parent.join(format!("{TMP_PREFIX}{pid}-{seq}"));
        {
            let mut file = File::create(&tmp_path)
                .map_err(|e| BuckliteError::storage(format!("failed to create temp file: {e}")))?;
            if let Err(e) = file.write_all(data).and_then(|()| file.sync_data()) {
                let _ = fs::remove_file(&tmp_path);
                return Err(BuckliteError::storage(format!(
                    "failed to write temp file for {key}: {e}"
                )));
            }
        }
        if let Err(e) = fs::rename(&tmp_path, path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(BuckliteError::storage(format!(
                "failed to commit {key}: {e}"
            )));
        }

        let etag = format!("\"{}\"", hash_bytes(data));
        let last_modified_ms = fs::metadata(path)
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64)
            .unwrap_or_else(crate::now_unix_ms);

        Ok(ObjectMeta {
            key: key.to_string(),
            size: data.len() as u64,
            etag,
            last_modified_ms,
        })
    }

    fn walk_dir(&self, dir: &Path, prefix: &str, out: &mut Vec<ObjectMeta>) -> Result<()> {
        let entries = match fs::read_dir(dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(BuckliteError::storage(format!("list failed: {e}"))),
        };
        for entry in entries {
            let entry =
                entry.map_err(|e| BuckliteError::storage(format!("dir entry error: {e}")))?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str == LOCK_FILE_NAME || name_str.starts_with(TMP_PREFIX) {
                continue;
            }
            let path = entry.path();
            let file_type = entry
                .file_type()
                .map_err(|e| BuckliteError::storage(format!("stat entry error: {e}")))?;
            if file_type.is_dir() {
                self.walk_dir(&path, prefix, out)?;
            } else if file_type.is_file() {
                let rel = path
                    .strip_prefix(&self.root)
                    .map_err(|e| BuckliteError::internal(format!("strip_prefix failed: {e}")))?;
                let key = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                if prefix.is_empty() || key.starts_with(prefix) {
                    let meta = Self::file_meta_and_etag(&path, &key, false)?;
                    out.push(meta);
                }
            }
        }
        Ok(())
    }
}

/// Parses `file:///abs/path` or `file://./rel/path` into a `PathBuf`.
pub fn parse_file_uri(uri: &str) -> Result<PathBuf> {
    let rest = uri.strip_prefix("file://").ok_or_else(|| {
        BuckliteError::invalid_input(format!("invalid file URI {uri:?}: expected file://<path>"))
    })?;
    let trimmed = rest.strip_prefix("localhost").unwrap_or(rest);
    if trimmed.is_empty() {
        return Err(BuckliteError::invalid_input(format!(
            "missing path in file URI {uri:?}"
        )));
    }
    Ok(PathBuf::from(trimmed))
}

#[async_trait]
impl ObjectStore for LocalDirStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        let path = self.key_to_path(key)?;
        let data = fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                BuckliteError::not_found(format!("object not found: {key}"))
            } else {
                BuckliteError::storage(format!("failed to read {key}: {e}"))
            }
        })?;
        let meta_raw = fs::metadata(&path)
            .map_err(|e| BuckliteError::storage(format!("failed to stat {key}: {e}")))?;
        let last_modified_ms = meta_raw
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let etag = format!("\"{}\"", hash_bytes(&data));
        Ok(GetOutput {
            meta: ObjectMeta {
                key: key.to_string(),
                size: data.len() as u64,
                etag,
                last_modified_ms,
            },
            data: Bytes::from(data),
        })
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        let out = self.get(key).await?;
        if out.meta.etag == etag {
            Ok(ConditionalGet::NotModified)
        } else {
            Ok(ConditionalGet::Modified(out))
        }
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let path = self.key_to_path(key)?;
        let mut file = File::open(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                BuckliteError::not_found(format!("object not found: {key}"))
            } else {
                BuckliteError::storage(format!("failed to open {key}: {e}"))
            }
        })?;
        let file_len = file
            .metadata()
            .map_err(|e| BuckliteError::storage(format!("failed to stat {key}: {e}")))?
            .len();
        if range.start >= file_len || range.start >= range.end {
            return Ok(Bytes::new());
        }
        let end = range.end.min(file_len);
        let len = (end - range.start) as usize;
        file.seek(SeekFrom::Start(range.start))
            .map_err(|e| BuckliteError::storage(format!("seek failed on {key}: {e}")))?;
        let mut buf = vec![0u8; len];
        file.read_exact(&mut buf)
            .map_err(|e| BuckliteError::storage(format!("range read failed on {key}: {e}")))?;
        Ok(Bytes::from(buf))
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let path = self.key_to_path(key)?;
        Self::file_meta_and_etag(&path, key, true)
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let path = self.key_to_path(key)?;
        self.with_cas_lock(|| self.write_atomic(&path, key, &data))
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let path = self.key_to_path(key)?;
        self.with_cas_lock(|| {
            if path.exists() {
                return Err(BuckliteError::already_exists(format!(
                    "object already exists: {key}"
                )));
            }
            self.write_atomic(&path, key, &data)
        })
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        let path = self.key_to_path(key)?;
        self.with_cas_lock(|| {
            let current = match Self::file_meta_and_etag(&path, key, true) {
                Ok(m) => m,
                Err(BuckliteError::NotFound { .. }) => {
                    return Err(BuckliteError::fenced(format!(
                        "object {key} missing during If-Match"
                    )));
                }
                Err(e) => return Err(e),
            };
            if current.etag != etag {
                return Err(BuckliteError::fenced(format!(
                    "ETag mismatch on {key}: expected {etag}, found {}",
                    current.etag
                )));
            }
            self.write_atomic(&path, key, &data)
        })
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let path = self.key_to_path(key)?;
        self.with_cas_lock(|| match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(BuckliteError::storage(format!("delete {key} failed: {e}"))),
        })
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let mut out = Vec::new();
        self.walk_dir(&self.root, prefix, &mut out)?;
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bucklite_core::ErrorCode;

    #[tokio::test]
    async fn local_dir_crud_range_and_cas_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalDirStore::open(dir.path()).unwrap();

        let m1 = store
            .put_if_not_exists("manifests/head.json", Bytes::from_static(b"{\"txid\":1}"))
            .await
            .unwrap();
        assert_eq!(
            store
                .put_if_not_exists("manifests/head.json", Bytes::from_static(b"{}"))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::AlreadyExists
        );

        let m2 = store
            .put_if_match(
                "manifests/head.json",
                Bytes::from_static(b"{\"txid\":2}"),
                &m1.etag,
            )
            .await
            .unwrap();
        assert_ne!(m1.etag, m2.etag);

        // Stale ETag must fail with ERR_FENCED.
        assert_eq!(
            store
                .put_if_match("manifests/head.json", Bytes::from_static(b"bad"), &m1.etag)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Fenced
        );

        // Range read and conditional GET.
        store
            .put(
                "chunks/fs/ab/data.chk",
                Bytes::from_static(b"0123456789abcdef"),
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .get_range("chunks/fs/ab/data.chk", 4..10)
                .await
                .unwrap(),
            Bytes::from_static(b"456789")
        );
        assert!(matches!(
            store
                .get_if_none_match("manifests/head.json", &m2.etag)
                .await
                .unwrap(),
            ConditionalGet::NotModified
        ));

        // List excludes lock and temp files.
        let list = store.list("").await.unwrap();
        let keys: Vec<&str> = list.iter().map(|m| m.key.as_str()).collect();
        assert_eq!(keys, vec!["chunks/fs/ab/data.chk", "manifests/head.json"]);

        // Traversal rejected.
        assert_eq!(
            store.get("../escape").await.unwrap_err().code(),
            ErrorCode::InvalidInput
        );
        assert_eq!(
            store.get("/leading").await.unwrap_err().code(),
            ErrorCode::InvalidInput
        );

        // Re-open persists data.
        let reopened =
            LocalDirStore::from_uri(&format!("file://{}", dir.path().display())).unwrap();
        assert_eq!(
            reopened.get("manifests/head.json").await.unwrap().data,
            Bytes::from_static(b"{\"txid\":2}")
        );
    }
}
