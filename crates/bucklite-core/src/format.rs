use crate::error::{BuckliteError, Result};
use serde::{Deserialize, Serialize};

/// Current Bucklite wire format specification version.
pub const SPEC_VERSION: u32 = 1;
/// Default content hash algorithm name.
pub const HASH_ALGO_BLAKE3: &str = "blake3";
/// Default VFS chunk size (2 MiB).
pub const DEFAULT_FS_CHUNK_SIZE: u32 = 2 * 1024 * 1024;
/// Minimum valid VFS chunk size (64 KiB).
pub const MIN_FS_CHUNK_SIZE: u32 = 64 * 1024;
/// Maximum valid VFS chunk size (16 MiB).
pub const MAX_FS_CHUNK_SIZE: u32 = 16 * 1024 * 1024;
/// Default SQLite page size (4 KiB).
pub const DEFAULT_DB_PAGE_SIZE: u32 = 4096;
/// Default SQLite pages per compressed `.snap` / `.ltx` block.
pub const DEFAULT_DB_BLOCK_PAGES: u32 = 16;
/// Canonical root directory UUIDv7 invariant from `docs/wire-format-v1.md`.
pub const ROOT_NODE_ID: &str = "00000000-0000-7000-8000-000000000000";

/// Compression algorithm stored in `format.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    #[default]
    Zstd,
    None,
}

/// Replication mode stored in `format.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Single-writer LTX replication with CAS fencing (`If-Match` on `manifests/head.json`).
    #[default]
    SingleWriter,
    /// **Experimental:** lock-free multi-writer CRDT/HLC logical change-set replication.
    /// Does not yet support schema-evolution synchronization or `.chg` compaction.
    MultiWriter,
}

/// Write durability mode controlling when local SQLite commits are synced to object storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DurabilityMode {
    /// Default: commits stay in the local pager/oplog until `sync()` is called (or `auto_sync_interval_ms` ticks).
    #[default]
    Manual,
    /// Calls `sync()` automatically after every write statement, batch, or transaction commits.
    /// Eliminates the local uncommitted loss window at the cost of an object-store round trip per commit.
    SyncOnCommit,
}

/// Supported client-side encryption schemes recorded in `format.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EncryptionAlgorithm {
    /// Seekable framed AES-256-GCM (`BKE1`) with per-object BLAKE3-derived subkeys.
    Aes256GcmBke1,
}

/// Client-side encryption metadata stored in plaintext `format.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptionConfig {
    pub algorithm: EncryptionAlgorithm,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
}

/// Conflict resolution policy for concurrent VFS path collisions in Mode B (`multi_writer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VfsConflictPolicy {
    #[default]
    Lww,
    ConflictCopy,
}

/// SQLite page hydration strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HydrationMode {
    Eager,
    #[default]
    Background,
    OnDemand,
}

/// Immutable bucket configuration stored at `<prefix>format.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketFormat {
    pub spec_version: u32,
    pub hash_algo: String,
    pub fs_chunk_size: u32,
    pub db_page_size: u32,
    pub db_block_pages: u32,
    pub compression: Compression,
    pub sync_mode: SyncMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<EncryptionConfig>,
}

impl Default for BucketFormat {
    fn default() -> Self {
        Self {
            spec_version: SPEC_VERSION,
            hash_algo: HASH_ALGO_BLAKE3.to_string(),
            fs_chunk_size: DEFAULT_FS_CHUNK_SIZE,
            db_page_size: DEFAULT_DB_PAGE_SIZE,
            db_block_pages: DEFAULT_DB_BLOCK_PAGES,
            compression: Compression::Zstd,
            sync_mode: SyncMode::SingleWriter,
            encryption: None,
        }
    }
}

impl BucketFormat {
    /// Validates all wire-format constraints defined in `docs/wire-format-v1.md`.
    pub fn validate(&self) -> Result<()> {
        if self.spec_version > SPEC_VERSION {
            return Err(BuckliteError::unsupported_version(format!(
                "bucket spec_version {} is newer than supported version {SPEC_VERSION}",
                self.spec_version
            )));
        }
        if self.spec_version == 0 {
            return Err(BuckliteError::invalid_input("spec_version must be >= 1"));
        }
        if self.hash_algo != HASH_ALGO_BLAKE3 {
            return Err(BuckliteError::unsupported_version(format!(
                "unsupported hash_algo {:?}; expected {HASH_ALGO_BLAKE3:?}",
                self.hash_algo
            )));
        }
        if !(MIN_FS_CHUNK_SIZE..=MAX_FS_CHUNK_SIZE).contains(&self.fs_chunk_size) {
            return Err(BuckliteError::invalid_input(format!(
                "fs_chunk_size {} out of valid range [{MIN_FS_CHUNK_SIZE}, {MAX_FS_CHUNK_SIZE}]",
                self.fs_chunk_size
            )));
        }
        if !self.db_page_size.is_power_of_two() || !(512..=65536).contains(&self.db_page_size) {
            return Err(BuckliteError::invalid_input(format!(
                "db_page_size {} must be a power of two in [512, 65536]",
                self.db_page_size
            )));
        }
        if self.db_block_pages == 0 {
            return Err(BuckliteError::invalid_input("db_block_pages must be >= 1"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_format_validates_and_serializes() {
        let fmt = BucketFormat::default();
        fmt.validate().unwrap();
        let json = serde_json::to_string_pretty(&fmt).unwrap();
        let decoded: BucketFormat = serde_json::from_str(&json).unwrap();
        assert_eq!(fmt, decoded);
    }

    #[test]
    fn rejects_newer_spec_version() {
        let fmt = BucketFormat {
            spec_version: 99,
            ..Default::default()
        };
        let err = fmt.validate().unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::UnsupportedVersion);
    }

    #[test]
    fn rejects_invalid_sizes() {
        assert!(
            BucketFormat {
                fs_chunk_size: 1024,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            BucketFormat {
                db_page_size: 3000,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            BucketFormat {
                db_block_pages: 0,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
}
