//! Transparent client-side encryption wrapper (`BKE1` seekable framed `AES-256-GCM`).
//!
//! `format.json` remains plaintext JSON so clients can detect encryption metadata and
//! return a clear error when a key is missing or mismatched. Every other object is
//! encrypted with a unique BLAKE3-derived subkey bound to its object key path.

use crate::{ConditionalGet, GetOutput, ObjectMeta, ObjectStore};
use async_trait::async_trait;
use bucklite_core::keys::format_key;
use bucklite_core::lru::ByteLruCache;
use bucklite_core::{
    BKE1_HEADER_LEN, Bke1Header, EncryptionKey, Result, bke1_ciphertext_range_for_plaintext_range,
    decrypt_bke1_frames_range, decrypt_object, encrypt_object, parse_bke1_header,
};
use bytes::Bytes;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;

const HEADER_CACHE_BYTES: usize = 512 * 1024;

/// [`ObjectStore`] decorator providing transparent `BKE1` AES-256-GCM encryption at rest.
#[derive(Debug)]
pub struct EncryptedStore {
    inner: Arc<dyn ObjectStore>,
    key: EncryptionKey,
    header_cache: Mutex<ByteLruCache<String, Bke1Header>>,
}

impl EncryptedStore {
    pub fn new(inner: Arc<dyn ObjectStore>, key: EncryptionKey) -> Self {
        Self {
            inner,
            key,
            header_cache: Mutex::new(ByteLruCache::new(HEADER_CACHE_BYTES)),
        }
    }

    fn is_plaintext_key(key: &str) -> bool {
        key == format_key("")
    }

    async fn load_header(&self, key: &str) -> Result<Bke1Header> {
        if let Some(hdr) = self.header_cache.lock().get(&key.to_string()).cloned() {
            return Ok(hdr);
        }
        let raw_hdr = self.inner.get_range(key, 0..BKE1_HEADER_LEN as u64).await?;
        let hdr = parse_bke1_header(&raw_hdr)?;
        self.header_cache.lock().insert(
            key.to_string(),
            hdr.clone(),
            std::mem::size_of::<Bke1Header>() + key.len(),
        );
        Ok(hdr)
    }

    fn cache_header_from_ct(&self, key: &str, ct: &[u8]) {
        if let Ok(hdr) = parse_bke1_header(ct) {
            self.header_cache.lock().insert(
                key.to_string(),
                hdr,
                std::mem::size_of::<Bke1Header>() + key.len(),
            );
        }
    }

    fn drop_cached_header(&self, key: &str) {
        self.header_cache.lock().remove(&key.to_string());
    }
}

#[async_trait]
impl ObjectStore for EncryptedStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        let out = self.inner.get(key).await?;
        if Self::is_plaintext_key(key) {
            return Ok(out);
        }
        let plaintext = decrypt_object(&self.key, key, &out.data)?;
        self.cache_header_from_ct(key, &out.data);
        Ok(GetOutput {
            meta: ObjectMeta {
                size: plaintext.len() as u64,
                ..out.meta
            },
            data: Bytes::from(plaintext),
        })
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        match self.inner.get_if_none_match(key, etag).await? {
            ConditionalGet::NotModified => Ok(ConditionalGet::NotModified),
            ConditionalGet::Modified(out) => {
                if Self::is_plaintext_key(key) {
                    return Ok(ConditionalGet::Modified(out));
                }
                let plaintext = decrypt_object(&self.key, key, &out.data)?;
                self.cache_header_from_ct(key, &out.data);
                Ok(ConditionalGet::Modified(GetOutput {
                    meta: ObjectMeta {
                        size: plaintext.len() as u64,
                        ..out.meta
                    },
                    data: Bytes::from(plaintext),
                }))
            }
        }
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        if Self::is_plaintext_key(key) {
            return self.inner.get_range(key, range).await;
        }
        let hdr = self.load_header(key).await?;
        let Some(span) = bke1_ciphertext_range_for_plaintext_range(&hdr, range)? else {
            return Ok(Bytes::new());
        };
        let frames_ct = self
            .inner
            .get_range(key, span.ciphertext_range.clone())
            .await?;
        let plaintext = decrypt_bke1_frames_range(&self.key, key, &hdr, &span, &frames_ct)?;
        Ok(Bytes::from(plaintext))
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let mut meta = self.inner.head(key).await?;
        if !Self::is_plaintext_key(key) {
            let hdr = self.load_header(key).await?;
            meta.size = hdr.plaintext_len;
        }
        Ok(meta)
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        if Self::is_plaintext_key(key) {
            return self.inner.put(key, data).await;
        }
        let ct = encrypt_object(&self.key, key, &data)?;
        let mut meta = self.inner.put(key, Bytes::from(ct.clone())).await?;
        self.cache_header_from_ct(key, &ct);
        meta.size = data.len() as u64;
        Ok(meta)
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        if Self::is_plaintext_key(key) {
            return self.inner.put_if_not_exists(key, data).await;
        }
        let ct = encrypt_object(&self.key, key, &data)?;
        let mut meta = self
            .inner
            .put_if_not_exists(key, Bytes::from(ct.clone()))
            .await?;
        self.cache_header_from_ct(key, &ct);
        meta.size = data.len() as u64;
        Ok(meta)
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        if Self::is_plaintext_key(key) {
            return self.inner.put_if_match(key, data, etag).await;
        }
        let ct = encrypt_object(&self.key, key, &data)?;
        let mut meta = self
            .inner
            .put_if_match(key, Bytes::from(ct.clone()), etag)
            .await?;
        self.cache_header_from_ct(key, &ct);
        meta.size = data.len() as u64;
        Ok(meta)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.drop_cached_header(key);
        self.inner.delete(key).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;
    use bucklite_core::ErrorCode;

    #[tokio::test]
    async fn encrypted_store_round_trip_and_range_get() {
        let raw = Arc::new(MemoryStore::new());
        let key = EncryptionKey::from_bytes([0xaa; 32]);
        let store = EncryptedStore::new(raw.clone(), key.clone());

        let payload = b"secret SQLite block payload ".repeat(4000);
        store
            .put("db/ltx/00000001/0001.ltx", Bytes::from(payload.clone()))
            .await
            .unwrap();

        // Raw object stored in backing bucket MUST NOT contain plaintext.
        let raw_bytes = raw.get("db/ltx/00000001/0001.ltx").await.unwrap().data;
        assert!(raw_bytes.starts_with(b"BKE1"));
        assert!(!raw_bytes.windows(16).any(|w| w == b"secret SQLite bl"));

        // format.json stays plaintext so clients can detect encryption metadata.
        store
            .put("format.json", Bytes::from_static(b"{\"spec_version\":1}"))
            .await
            .unwrap();
        assert_eq!(
            raw.get("format.json").await.unwrap().data,
            Bytes::from_static(b"{\"spec_version\":1}")
        );

        // Range read across frame boundary returns exact plaintext bytes.
        let slice = store
            .get_range("db/ltx/00000001/0001.ltx", 65_500..65_600)
            .await
            .unwrap();
        assert_eq!(slice.as_ref(), &payload[65_500..65_600]);

        // Head reports plaintext size.
        let meta = store.head("db/ltx/00000001/0001.ltx").await.unwrap();
        assert_eq!(meta.size, payload.len() as u64);

        // Wrong key fails authentication.
        let wrong = EncryptedStore::new(raw, EncryptionKey::from_bytes([0xbb; 32]));
        assert_eq!(
            wrong
                .get("db/ltx/00000001/0001.ltx")
                .await
                .unwrap_err()
                .code(),
            ErrorCode::CorruptChunk
        );
    }
}
