"""Bucklite Python SDK — S3/R2-backed App-Level VFS and chunked SQLite sync engine."""

from .async_api import (
    AsyncReadStream,
    AsyncVault,
    AsyncVaultDB,
    AsyncVaultFS,
    AsyncWriteStream,
    async_open_vault,
)
from .errors import BuckliteError
from .sqlite_vfs import (
    BuckliteApswFile,
    BuckliteApswVFS,
    BuckliteConnection,
    BuckliteCursor,
    connect_sqlite,
    register_sqlite_vfs,
)
from .sync_api import (
    ReadStream,
    Vault,
    VaultDB,
    VaultFS,
    WriteStream,
    open_vault,
)
from .types import (
    BucketFormat,
    EncryptionConfig,
    ExecuteResult,
    FileStat,
    GcResult,
    HydrationStatus,
    RestorePoint,
    RestoreResult,
    SyncResult,
)

__all__ = [
    "AsyncReadStream",
    "AsyncVault",
    "AsyncVaultDB",
    "AsyncVaultFS",
    "AsyncWriteStream",
    "BucketFormat",
    "BuckliteApswFile",
    "BuckliteApswVFS",
    "BuckliteConnection",
    "BuckliteCursor",
    "BuckliteError",
    "EncryptionConfig",
    "ExecuteResult",
    "FileStat",
    "GcResult",
    "HydrationStatus",
    "ReadStream",
    "RestorePoint",
    "RestoreResult",
    "SyncResult",
    "Vault",
    "VaultDB",
    "VaultFS",
    "WriteStream",
    "async_open_vault",
    "connect_sqlite",
    "open_vault",
    "register_sqlite_vfs",
]
