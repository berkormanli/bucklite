//! Bucklite hybrid SQLite engine: custom `sqlite3_vfs`, on-demand LTX pager,
//! background hydrator, and Mode A compaction.

pub mod db;
pub mod mode_b;
pub mod pager;
pub mod types;
pub mod vfs;

pub use db::{SqliteDb, SqliteDbConfig};
pub use mode_b::ModeBState;
pub use pager::PagerState;
pub use types::{
    CompactOptions, CompactResult, ExecuteResult, HydrationStatus, RestorePoint, RestoreResult,
    RestoreTarget, SqlRow, SqlValue, SyncResult,
};
