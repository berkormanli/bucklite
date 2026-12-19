use crate::{ConditionalGet, GetOutput, ObjectMeta, ObjectStore};
use async_trait::async_trait;
use bucklite_core::Result;
use bucklite_core::keys::normalize_prefix;
use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;

/// Wraps an `ObjectStore` and transparently scopes all keys under a normalized `<prefix>`.
#[derive(Debug, Clone)]
pub struct PrefixedStore {
    inner: Arc<dyn ObjectStore>,
    prefix: String,
}

impl PrefixedStore {
    pub fn new(inner: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        Self {
            inner,
            prefix: normalize_prefix(prefix),
        }
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    fn full_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_string()
        } else {
            format!("{}{}", self.prefix, key.trim_start_matches('/'))
        }
    }

    fn strip_meta(&self, mut meta: ObjectMeta) -> ObjectMeta {
        if !self.prefix.is_empty()
            && let Some(stripped) = meta.key.strip_prefix(&self.prefix)
        {
            meta.key = stripped.to_string();
        }
        meta
    }
}

#[async_trait]
impl ObjectStore for PrefixedStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        let mut out = self.inner.get(&self.full_key(key)).await?;
        out.meta = self.strip_meta(out.meta);
        Ok(out)
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        match self
            .inner
            .get_if_none_match(&self.full_key(key), etag)
            .await?
        {
            ConditionalGet::NotModified => Ok(ConditionalGet::NotModified),
            ConditionalGet::Modified(mut out) => {
                out.meta = self.strip_meta(out.meta);
                Ok(ConditionalGet::Modified(out))
            }
        }
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(&self.full_key(key), range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let meta = self.inner.head(&self.full_key(key)).await?;
        Ok(self.strip_meta(meta))
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let meta = self.inner.put(&self.full_key(key), data).await?;
        Ok(self.strip_meta(meta))
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let meta = self
            .inner
            .put_if_not_exists(&self.full_key(key), data)
            .await?;
        Ok(self.strip_meta(meta))
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        let meta = self
            .inner
            .put_if_match(&self.full_key(key), data, etag)
            .await?;
        Ok(self.strip_meta(meta))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(&self.full_key(key)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let items = self.inner.list(&self.full_key(prefix)).await?;
        Ok(items.into_iter().map(|m| self.strip_meta(m)).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;

    #[tokio::test]
    async fn prefixed_store_scopes_and_strips_keys() {
        let raw = Arc::new(MemoryStore::new());
        let scoped = PrefixedStore::new(raw.clone(), "/tenants/acme/");
        assert_eq!(scoped.prefix(), "tenants/acme/");

        scoped
            .put("manifests/head.json", Bytes::from_static(b"{}"))
            .await
            .unwrap();
        assert!(raw.head("tenants/acme/manifests/head.json").await.is_ok());

        let got = scoped.get("manifests/head.json").await.unwrap();
        assert_eq!(got.meta.key, "manifests/head.json");

        let listed = scoped.list("manifests/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, "manifests/head.json");

        scoped.delete("manifests/head.json").await.unwrap();
        assert!(raw.list("tenants/acme/").await.unwrap().is_empty());
    }
}
