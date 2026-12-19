use crate::{ConditionalGet, GetOutput, ObjectMeta, ObjectStore, now_unix_ms};
use async_trait::async_trait;
use bucklite_core::{BuckliteError, Result};
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone)]
struct Entry {
    data: Bytes,
    etag: String,
    last_modified_ms: u64,
}

/// Thread-safe in-memory `ObjectStore` with full CAS (`If-Match` / `If-None-Match`)
/// and byte-range GET support for unit and integration tests.
#[derive(Debug, Default)]
pub struct MemoryStore {
    entries: RwLock<BTreeMap<String, Entry>>,
    etag_seq: AtomicU64,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn next_etag(&self) -> String {
        let n = self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1;
        format!("\"mem-{n:016x}\"")
    }

    /// Test helper to override an object's `last_modified_ms` for deterministic GC grace-period tests.
    pub fn set_last_modified_ms(&self, key: &str, ts_ms: u64) -> bool {
        let mut map = self.entries.write();
        if let Some(entry) = map.get_mut(key) {
            entry.last_modified_ms = ts_ms;
            true
        } else {
            false
        }
    }

    /// Test helper to return the number of objects currently stored.
    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        let map = self.entries.read();
        let entry = map
            .get(key)
            .ok_or_else(|| BuckliteError::not_found(format!("object not found: {key}")))?;
        Ok(GetOutput {
            data: entry.data.clone(),
            meta: ObjectMeta {
                key: key.to_string(),
                size: entry.data.len() as u64,
                etag: entry.etag.clone(),
                last_modified_ms: entry.last_modified_ms,
            },
        })
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        let map = self.entries.read();
        let entry = map
            .get(key)
            .ok_or_else(|| BuckliteError::not_found(format!("object not found: {key}")))?;
        if entry.etag == etag {
            return Ok(ConditionalGet::NotModified);
        }
        Ok(ConditionalGet::Modified(GetOutput {
            data: entry.data.clone(),
            meta: ObjectMeta {
                key: key.to_string(),
                size: entry.data.len() as u64,
                etag: entry.etag.clone(),
                last_modified_ms: entry.last_modified_ms,
            },
        }))
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let map = self.entries.read();
        let entry = map
            .get(key)
            .ok_or_else(|| BuckliteError::not_found(format!("object not found: {key}")))?;
        let total = entry.data.len() as u64;
        if range.start > range.end || range.end > total {
            return Err(BuckliteError::storage(format!(
                "invalid range {}..{} for object {key} (size {total})",
                range.start, range.end
            )));
        }
        Ok(entry.data.slice(range.start as usize..range.end as usize))
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let map = self.entries.read();
        let entry = map
            .get(key)
            .ok_or_else(|| BuckliteError::not_found(format!("object not found: {key}")))?;
        Ok(ObjectMeta {
            key: key.to_string(),
            size: entry.data.len() as u64,
            etag: entry.etag.clone(),
            last_modified_ms: entry.last_modified_ms,
        })
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let etag = self.next_etag();
        let last_modified_ms = now_unix_ms();
        let size = data.len() as u64;
        self.entries.write().insert(
            key.to_string(),
            Entry {
                data,
                etag: etag.clone(),
                last_modified_ms,
            },
        );
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            etag,
            last_modified_ms,
        })
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let mut map = self.entries.write();
        if map.contains_key(key) {
            return Err(BuckliteError::already_exists(format!(
                "object already exists: {key}"
            )));
        }
        let etag = self.next_etag();
        let last_modified_ms = now_unix_ms();
        let size = data.len() as u64;
        map.insert(
            key.to_string(),
            Entry {
                data,
                etag: etag.clone(),
                last_modified_ms,
            },
        );
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            etag,
            last_modified_ms,
        })
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        let mut map = self.entries.write();
        match map.get(key) {
            Some(existing) if existing.etag == etag => {
                let new_etag = self.next_etag();
                let last_modified_ms = now_unix_ms();
                let size = data.len() as u64;
                map.insert(
                    key.to_string(),
                    Entry {
                        data,
                        etag: new_etag.clone(),
                        last_modified_ms,
                    },
                );
                Ok(ObjectMeta {
                    key: key.to_string(),
                    size,
                    etag: new_etag,
                    last_modified_ms,
                })
            }
            Some(existing) => Err(BuckliteError::fenced(format!(
                "ETag mismatch on {key}: expected {etag}, actual {}",
                existing.etag
            ))),
            None => Err(BuckliteError::fenced(format!(
                "ETag precondition failed on missing object {key}"
            ))),
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.entries.write().remove(key);
        Ok(())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let map = self.entries.read();
        let mut out = Vec::new();
        for (k, v) in map.range(prefix.to_string()..) {
            if !k.starts_with(prefix) {
                break;
            }
            out.push(ObjectMeta {
                key: k.clone(),
                size: v.data.len() as u64,
                etag: v.etag.clone(),
                last_modified_ms: v.last_modified_ms,
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bucklite_core::ErrorCode;

    #[tokio::test]
    async fn memory_store_cas_and_ranges() {
        let store = MemoryStore::new();
        let meta1 = store
            .put_if_not_exists("manifests/head.json", Bytes::from_static(b"v1"))
            .await
            .unwrap();

        let err = store
            .put_if_not_exists("manifests/head.json", Bytes::from_static(b"v2"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::AlreadyExists);

        assert!(matches!(
            store
                .get_if_none_match("manifests/head.json", &meta1.etag)
                .await
                .unwrap(),
            ConditionalGet::NotModified
        ));

        let meta2 = store
            .put_if_match(
                "manifests/head.json",
                Bytes::from_static(b"v2-hello"),
                &meta1.etag,
            )
            .await
            .unwrap();
        assert_ne!(meta1.etag, meta2.etag);

        // Stale ETag must fence.
        let err = store
            .put_if_match(
                "manifests/head.json",
                Bytes::from_static(b"v3"),
                &meta1.etag,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Fenced);

        let slice = store.get_range("manifests/head.json", 3..8).await.unwrap();
        assert_eq!(&slice[..], b"hello");

        let listed = store.list("manifests/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, "manifests/head.json");
    }
}
