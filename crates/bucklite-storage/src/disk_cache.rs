use bucklite_core::lru::ByteLruCache;
use bucklite_core::{
    BuckliteError, EncryptionKey, Result, decrypt_cache_blob, encrypt_cache_blob, hash_bytes,
};
use parking_lot::Mutex;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

/// Persistent local-disk byte-bounded LRU cache for decoded SQLite pages and VFS chunks.
#[derive(Debug)]
pub struct DiskCacheStore {
    root: PathBuf,
    index: Mutex<ByteLruCache<String, PathBuf>>,
    encryption_key: Option<EncryptionKey>,
    tmp_seq: AtomicU64,
}

impl DiskCacheStore {
    /// Opens (creating if needed) a persistent cache directory bounded by `max_bytes`.
    pub fn open(root: impl AsRef<Path>, max_bytes: usize) -> Result<Self> {
        Self::open_inner(root, max_bytes, None)
    }

    /// Opens a persistent cache directory encrypting every cached blob with `BKE1` AES-256-GCM.
    pub fn open_encrypted(
        root: impl AsRef<Path>,
        max_bytes: usize,
        key: EncryptionKey,
    ) -> Result<Self> {
        Self::open_inner(root, max_bytes, Some(key))
    }

    fn open_inner(
        root: impl AsRef<Path>,
        max_bytes: usize,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).map_err(|e| {
            BuckliteError::storage(format!(
                "failed to create disk cache directory {}: {e}",
                root.display()
            ))
        })?;

        let mut existing: Vec<(SystemTime, String, PathBuf, usize)> = Vec::new();
        if let Ok(shards) = fs::read_dir(&root) {
            for shard_entry in shards.flatten() {
                let shard_path = shard_entry.path();
                if !shard_path.is_dir() {
                    continue;
                }
                if let Ok(files) = fs::read_dir(&shard_path) {
                    for file_entry in files.flatten() {
                        let path = file_entry.path();
                        let Some(stem) = path
                            .file_name()
                            .and_then(|n| n.to_str())
                            .and_then(|n| n.strip_suffix(".cache"))
                        else {
                            continue;
                        };
                        if let Ok(meta) = file_entry.metadata()
                            && meta.is_file()
                        {
                            let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                            existing.push((mtime, stem.to_string(), path, meta.len() as usize));
                        }
                    }
                }
            }
        }

        // Insert oldest first so the most recently modified files sit at the MRU end.
        existing.sort_by_key(|(mtime, _, _, _)| *mtime);
        let mut cache = ByteLruCache::new(max_bytes);
        let mut evicted_paths = Vec::new();
        for (_, key_hash, path, size) in existing {
            if size > max_bytes || max_bytes == 0 {
                evicted_paths.push(path);
                continue;
            }
            cache.insert(key_hash, path, size);
        }

        // Remove any files on disk that were not retained in the bounded index.
        if let Ok(shards) = fs::read_dir(&root) {
            for shard_entry in shards.flatten() {
                let shard_path = shard_entry.path();
                if !shard_path.is_dir() {
                    continue;
                }
                if let Ok(files) = fs::read_dir(&shard_path) {
                    for file_entry in files.flatten() {
                        let path = file_entry.path();
                        if let Some(stem) = path
                            .file_name()
                            .and_then(|n| n.to_str())
                            .and_then(|n| n.strip_suffix(".cache"))
                            && !cache.contains(&stem.to_string())
                        {
                            evicted_paths.push(path);
                        }
                    }
                }
            }
        }
        for path in evicted_paths {
            let _ = fs::remove_file(path);
        }

        Ok(Self {
            root,
            index: Mutex::new(cache),
            encryption_key,
            tmp_seq: AtomicU64::new(0),
        })
    }

    fn key_hash(key: &str) -> String {
        hash_bytes(key.as_bytes())
    }

    fn path_for_hash(&self, hash: &str) -> PathBuf {
        self.root.join(&hash[0..2]).join(format!("{hash}.cache"))
    }

    /// Reads cached bytes for `key` if present.
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        let hash = Self::key_hash(key);
        let path = {
            let mut idx = self.index.lock();
            idx.get(&hash).cloned()?
        };
        match fs::read(&path) {
            Ok(bytes) => match &self.encryption_key {
                Some(key) => match decrypt_cache_blob(key, key_str_ref(&hash), &bytes) {
                    Ok(pt) => Some(pt),
                    Err(_) => {
                        self.index.lock().remove(&hash);
                        let _ = fs::remove_file(&path);
                        None
                    }
                },
                None => Some(bytes),
            },
            Err(_) => {
                self.index.lock().remove(&hash);
                None
            }
        }
    }

    /// Persists `data` atomically under `key` (write temp file, then rename) and evicts LRU entries.
    pub fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        let max_bytes = self.index.lock().max_bytes();
        if max_bytes == 0 || data.len() > max_bytes {
            return Ok(());
        }

        let hash = Self::key_hash(key);
        let stored_owned;
        let payload: &[u8] = match &self.encryption_key {
            Some(ek) => {
                stored_owned = encrypt_cache_blob(ek, key_str_ref(&hash), data)?;
                &stored_owned
            }
            None => data,
        };
        if payload.len() > max_bytes {
            return Ok(());
        }
        let final_path = self.path_for_hash(&hash);
        let shard_dir = final_path.parent().unwrap();
        fs::create_dir_all(shard_dir).map_err(|e| {
            BuckliteError::storage(format!("failed to create cache shard dir: {e}"))
        })?;

        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path = shard_dir.join(format!("{hash}.{seq}.tmp"));
        {
            let mut file = fs::File::create(&tmp_path).map_err(|e| {
                BuckliteError::storage(format!("failed to create cache temp file: {e}"))
            })?;
            if let Err(e) = file.write_all(payload) {
                let _ = fs::remove_file(&tmp_path);
                return Err(BuckliteError::storage(format!(
                    "failed to write cache temp file: {e}"
                )));
            }
        }
        if let Err(e) = fs::rename(&tmp_path, &final_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(BuckliteError::storage(format!(
                "failed to rename cache temp file: {e}"
            )));
        }

        let to_remove = {
            let mut idx = self.index.lock();
            idx.insert(hash.clone(), final_path.clone(), payload.len());
            // Reap any evicted files tracked on disk by scanning mismatch only when tight.
            if idx.current_bytes() + payload.len() >= idx.max_bytes() {
                Some(idx.max_bytes())
            } else {
                None
            }
        };

        if to_remove.is_some() {
            self.sweep_unindexed();
        }
        Ok(())
    }

    pub fn remove(&self, key: &str) {
        let hash = Self::key_hash(key);
        if let Some(path) = self.index.lock().remove(&hash) {
            let _ = fs::remove_file(path);
        }
    }

    pub fn current_bytes(&self) -> usize {
        self.index.lock().current_bytes()
    }

    pub fn len(&self) -> usize {
        self.index.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.lock().is_empty()
    }

    fn sweep_unindexed(&self) {
        let idx = self.index.lock();
        let Ok(shards) = fs::read_dir(&self.root) else {
            return;
        };
        for shard_entry in shards.flatten() {
            let shard_path = shard_entry.path();
            if !shard_path.is_dir() {
                continue;
            }
            let Ok(files) = fs::read_dir(&shard_path) else {
                continue;
            };
            for file_entry in files.flatten() {
                let path = file_entry.path();
                if let Some(stem) = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .and_then(|n| n.strip_suffix(".cache"))
                    && !idx.contains(&stem.to_string())
                {
                    let _ = fs::remove_file(path);
                }
            }
        }
    }
}

fn key_str_ref(hash: &str) -> &str {
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_cache_persists_and_evicts() {
        let dir = tempfile::tempdir().unwrap();
        {
            let cache = DiskCacheStore::open(dir.path(), 10).unwrap();
            cache.put("k1", b"1234").unwrap();
            cache.put("k2", b"5678").unwrap();
            assert_eq!(cache.get("k1").unwrap(), b"1234");
            cache.put("k3", b"9012").unwrap();
            assert_eq!(cache.current_bytes(), 8);
            assert!(cache.get("k2").is_none());
            assert_eq!(cache.get("k1").unwrap(), b"1234");
            assert_eq!(cache.get("k3").unwrap(), b"9012");
        }

        // Re-open rebuilds index from disk.
        let reopened = DiskCacheStore::open(dir.path(), 10).unwrap();
        assert_eq!(reopened.current_bytes(), 8);
        assert_eq!(reopened.get("k1").unwrap(), b"1234");
        assert_eq!(reopened.get("k3").unwrap(), b"9012");
    }
}
