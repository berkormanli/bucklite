#![forbid(unsafe_code)]

pub mod disk_cache;
pub mod encrypted;
pub mod instrumented;
pub mod local_dir;
pub mod memory;
pub mod prefix;
pub mod s3;

pub use disk_cache::DiskCacheStore;
pub use encrypted::EncryptedStore;
pub use instrumented::{MetricsSnapshot, MetricsStore};
pub use local_dir::{LocalDirStore, parse_file_uri};
pub use memory::MemoryStore;
pub use prefix::PrefixedStore;
pub use s3::{S3Config, S3Credentials, S3Store};

use async_trait::async_trait;
use bucklite_core::Result;
use bytes::Bytes;
use std::fmt::Debug;
use std::ops::Range;
use std::time::{SystemTime, UNIX_EPOCH};

/// Returns the current Unix epoch timestamp in milliseconds.
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Metadata returned for stored objects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub size: u64,
    pub etag: String,
    pub last_modified_ms: u64,
}

/// Output of an object `GET`.
#[derive(Debug, Clone)]
pub struct GetOutput {
    pub data: Bytes,
    pub meta: ObjectMeta,
}

/// Output of a conditional `GET` with `If-None-Match`.
#[derive(Debug, Clone)]
pub enum ConditionalGet {
    NotModified,
    Modified(GetOutput),
}

/// Storage abstraction supporting conditional writes (`If-Match` / `If-None-Match`)
/// and HTTP `Range` GETs.
#[async_trait]
pub trait ObjectStore: Send + Sync + Debug {
    async fn get(&self, key: &str) -> Result<GetOutput>;

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet>;

    /// Reads the byte range `[range.start, range.end)` from `key`.
    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes>;

    async fn head(&self, key: &str) -> Result<ObjectMeta>;

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta>;

    /// Atomically writes `key` only if it does not exist (`If-None-Match: *`).
    /// Returns `BuckliteError::AlreadyExists` if the object already exists.
    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta>;

    /// Atomically writes `key` only if its current ETag matches `etag` (`If-Match`).
    /// Returns `BuckliteError::Fenced` if the ETag does not match or the object is missing.
    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta>;

    async fn delete(&self, key: &str) -> Result<()>;

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>>;
}
