use crate::{ConditionalGet, GetOutput, ObjectMeta, ObjectStore};
use async_trait::async_trait;
use bucklite_core::Result;
use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Point-in-time snapshot of `MetricsStore` counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub get_count: u64,
    pub get_range_count: u64,
    pub put_count: u64,
    pub head_count: u64,
    pub delete_count: u64,
    pub list_count: u64,
    pub bytes_downloaded: u64,
    pub bytes_uploaded: u64,
}

impl MetricsSnapshot {
    pub fn total_requests(self) -> u64 {
        self.get_count
            + self.get_range_count
            + self.put_count
            + self.head_count
            + self.delete_count
            + self.list_count
    }
}

/// Transparent wrapper recording request counts and bytes transferred against an `ObjectStore`.
#[derive(Debug)]
pub struct MetricsStore {
    inner: Arc<dyn ObjectStore>,
    get_count: AtomicU64,
    get_range_count: AtomicU64,
    put_count: AtomicU64,
    head_count: AtomicU64,
    delete_count: AtomicU64,
    list_count: AtomicU64,
    bytes_downloaded: AtomicU64,
    bytes_uploaded: AtomicU64,
}

impl MetricsStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            get_count: AtomicU64::new(0),
            get_range_count: AtomicU64::new(0),
            put_count: AtomicU64::new(0),
            head_count: AtomicU64::new(0),
            delete_count: AtomicU64::new(0),
            list_count: AtomicU64::new(0),
            bytes_downloaded: AtomicU64::new(0),
            bytes_uploaded: AtomicU64::new(0),
        }
    }

    pub fn inner(&self) -> &Arc<dyn ObjectStore> {
        &self.inner
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            get_count: self.get_count.load(Ordering::Relaxed),
            get_range_count: self.get_range_count.load(Ordering::Relaxed),
            put_count: self.put_count.load(Ordering::Relaxed),
            head_count: self.head_count.load(Ordering::Relaxed),
            delete_count: self.delete_count.load(Ordering::Relaxed),
            list_count: self.list_count.load(Ordering::Relaxed),
            bytes_downloaded: self.bytes_downloaded.load(Ordering::Relaxed),
            bytes_uploaded: self.bytes_uploaded.load(Ordering::Relaxed),
        }
    }

    pub fn reset(&self) {
        self.get_count.store(0, Ordering::Relaxed);
        self.get_range_count.store(0, Ordering::Relaxed);
        self.put_count.store(0, Ordering::Relaxed);
        self.head_count.store(0, Ordering::Relaxed);
        self.delete_count.store(0, Ordering::Relaxed);
        self.list_count.store(0, Ordering::Relaxed);
        self.bytes_downloaded.store(0, Ordering::Relaxed);
        self.bytes_uploaded.store(0, Ordering::Relaxed);
    }
}

#[async_trait]
impl ObjectStore for MetricsStore {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        self.get_count.fetch_add(1, Ordering::Relaxed);
        let out = self.inner.get(key).await?;
        self.bytes_downloaded
            .fetch_add(out.data.len() as u64, Ordering::Relaxed);
        Ok(out)
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        self.get_count.fetch_add(1, Ordering::Relaxed);
        let res = self.inner.get_if_none_match(key, etag).await?;
        if let ConditionalGet::Modified(ref out) = res {
            self.bytes_downloaded
                .fetch_add(out.data.len() as u64, Ordering::Relaxed);
        }
        Ok(res)
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        self.get_range_count.fetch_add(1, Ordering::Relaxed);
        let data = self.inner.get_range(key, range).await?;
        self.bytes_downloaded
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(data)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.head_count.fetch_add(1, Ordering::Relaxed);
        self.inner.head(key).await
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        self.put_count.fetch_add(1, Ordering::Relaxed);
        let len = data.len() as u64;
        let meta = self.inner.put(key, data).await?;
        self.bytes_uploaded.fetch_add(len, Ordering::Relaxed);
        Ok(meta)
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        self.put_count.fetch_add(1, Ordering::Relaxed);
        let len = data.len() as u64;
        let meta = self.inner.put_if_not_exists(key, data).await?;
        self.bytes_uploaded.fetch_add(len, Ordering::Relaxed);
        Ok(meta)
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        self.put_count.fetch_add(1, Ordering::Relaxed);
        let len = data.len() as u64;
        let meta = self.inner.put_if_match(key, data, etag).await?;
        self.bytes_uploaded.fetch_add(len, Ordering::Relaxed);
        Ok(meta)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.delete_count.fetch_add(1, Ordering::Relaxed);
        self.inner.delete(key).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.list_count.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix).await
    }
}
