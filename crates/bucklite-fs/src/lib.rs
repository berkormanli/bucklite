#![forbid(unsafe_code)]
//! App-level POSIX-like Virtual Filesystem backed by SQLite metadata (`_vfs_nodes`, `_vfs_chunks`)
//! and immutable content-addressed `.chk` objects in S3/R2.

pub mod path;
pub mod schema;
pub mod types;
pub mod vfs;

pub use path::{join_child, normalize_path, path_components, split_parent};
pub use types::{ChunkGcOptions, ChunkGcResult, FileKind, FileStat, WriteOptions};
pub use vfs::{Vfs, VfsReadStream, VfsWriteStream};
