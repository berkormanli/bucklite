"""Asyncio API wrapping GIL-releasing Rust Bucklite operations."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any

from .sync_api import ReadStream, Vault, WriteStream, open_vault
from .types import (
    BucketFormat,
    ExecuteResult,
    FileStat,
    GcResult,
    HydrationStatus,
    RestorePoint,
    RestoreResult,
    SyncResult,
)


class AsyncReadStream:
    """Async iterator yielding byte chunks sequentially from a VFS file."""

    def __init__(self, stream: ReadStream) -> None:
        self._stream = stream

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        def _next() -> tuple[bool, bytes]:
            try:
                return (True, next(self._stream))
            except StopIteration:
                return (False, b"")

        ok, chunk = await asyncio.to_thread(_next)
        if not ok:
            raise StopAsyncIteration
        return chunk


class AsyncWriteStream:
    """Async context-managed streaming writer to S3/R2."""

    def __init__(self, stream: WriteStream) -> None:
        self._stream = stream
        self.stat: FileStat | None = None

    async def write(self, data: bytes | bytearray | memoryview) -> None:
        await asyncio.to_thread(self._stream.write, data)

    async def finish(self) -> FileStat:
        self.stat = await asyncio.to_thread(self._stream.finish)
        return self.stat

    async def abort(self) -> None:
        await asyncio.to_thread(self._stream.abort)

    async def __aenter__(self) -> AsyncWriteStream:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is not None:
            await self.abort()
        elif self.stat is None:
            await self.finish()


class AsyncVaultFS:
    def __init__(self, sync_vault: Vault) -> None:
        self._fs = sync_vault.fs

    async def write_file(
        self,
        path: str,
        data: bytes | bytearray | memoryview,
        *,
        mime_type: str | None = None,
        meta: dict[str, Any] | None = None,
        create_parents: bool = True,
    ) -> FileStat:
        return await asyncio.to_thread(
            lambda: self._fs.write_file(
                path,
                data,
                mime_type=mime_type,
                meta=meta,
                create_parents=create_parents,
            )
        )

    async def read_file(self, path: str) -> bytes:
        return await asyncio.to_thread(self._fs.read_file, path)

    async def read_range(self, path: str, offset: int, length: int) -> bytes:
        return await asyncio.to_thread(self._fs.read_range, path, offset, length)

    async def open_read_stream(self, path: str) -> AsyncReadStream:
        stream = await asyncio.to_thread(self._fs.open_read_stream, path)
        return AsyncReadStream(stream)

    def open_write_stream(
        self,
        path: str,
        *,
        mime_type: str | None = None,
        meta: dict[str, Any] | None = None,
        create_parents: bool = True,
    ) -> AsyncWriteStream:
        return AsyncWriteStream(
            self._fs.open_write_stream(
                path,
                mime_type=mime_type,
                meta=meta,
                create_parents=create_parents,
            )
        )

    async def stat(self, path: str) -> FileStat | None:
        return await asyncio.to_thread(self._fs.stat, path)

    async def readdir(self, path: str) -> list[FileStat]:
        return await asyncio.to_thread(self._fs.readdir, path)

    async def mkdir(self, path: str, *, recursive: bool = False) -> FileStat:
        return await asyncio.to_thread(lambda: self._fs.mkdir(path, recursive=recursive))

    async def rename(self, old_path: str, new_path: str) -> None:
        await asyncio.to_thread(self._fs.rename, old_path, new_path)

    async def unlink(self, path: str) -> None:
        await asyncio.to_thread(self._fs.unlink, path)

    async def rmdir(self, path: str, *, recursive: bool = False) -> None:
        await asyncio.to_thread(lambda: self._fs.rmdir(path, recursive=recursive))


class AsyncVaultDB:
    def __init__(self, sync_vault: Vault) -> None:
        self._db = sync_vault.db

    async def execute(self, sql: str, params: Sequence[Any] | None = None) -> ExecuteResult:
        return await asyncio.to_thread(self._db.execute, sql, params)

    async def execute_batch(self, sql: str) -> None:
        await asyncio.to_thread(self._db.execute_batch, sql)

    async def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._db.query, sql, params)

    async def query_one(
        self, sql: str, params: Sequence[Any] | None = None
    ) -> dict[str, Any] | None:
        return await asyncio.to_thread(self._db.query_one, sql, params)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncVaultDB]:
        await self.execute("BEGIN IMMEDIATE")
        try:
            yield self
        except BaseException:
            await self.execute("ROLLBACK")
            raise
        else:
            await self.execute("COMMIT")

    async def enable_multi_writer_table(self, table_name: str) -> None:
        """Experimental: enable Mode B CRDT/HLC tracking for ``table_name``."""
        await asyncio.to_thread(self._db.enable_multi_writer_table, table_name)


class AsyncVault:
    """Asyncio-friendly wrapper over a Bucklite Vault."""

    def __init__(self, sync_vault: Vault) -> None:
        self._vault = sync_vault
        self.fs = AsyncVaultFS(sync_vault)
        self.db = AsyncVaultDB(sync_vault)

    @property
    def format(self) -> BucketFormat:
        return self._vault.format

    def hydration_status(self) -> HydrationStatus:
        return self._vault.hydration_status()

    async def wait_for_hydration(self) -> None:
        await asyncio.to_thread(self._vault.wait_for_hydration)

    async def sync(self) -> SyncResult:
        return await asyncio.to_thread(self._vault.sync)

    async def list_restore_points(self) -> list[RestorePoint]:
        """Lists all reconstructable Mode A point-in-time restore points."""
        return await asyncio.to_thread(self._vault.list_restore_points)

    async def restore(
        self, *, txid: int | None = None, timestamp_ms: int | None = None
    ) -> RestoreResult:
        """Restores a Mode A vault to a historical ``txid`` or ``timestamp_ms``."""
        return await asyncio.to_thread(
            lambda: self._vault.restore(txid=txid, timestamp_ms=timestamp_ms)
        )

    async def compact_and_gc(
        self,
        *,
        compaction_threshold: int | None = None,
        force_compaction: bool = False,
        retention_window_ms: int = 86_400_000,
        grace_period_ms: int = 86_400_000,
        write_audit_log: bool = False,
    ) -> GcResult:
        return await asyncio.to_thread(
            lambda: self._vault.compact_and_gc(
                compaction_threshold=compaction_threshold,
                force_compaction=force_compaction,
                retention_window_ms=retention_window_ms,
                grace_period_ms=grace_period_ms,
                write_audit_log=write_audit_log,
            )
        )

    async def close(self) -> None:
        await asyncio.to_thread(self._vault.close)

    async def __aenter__(self) -> AsyncVault:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()


async def async_open_vault(
    bucket: str,
    *,
    endpoint: str | None = None,
    region: str | None = None,
    credentials: dict[str, str] | None = None,
    sync_mode: str | None = None,
    hydration: str | None = None,
    durability: str | None = None,
    encryption_key: str | None = None,
    encryption_key_id: str | None = None,
    local_cache_dir: str | None = None,
    max_cache_bytes: int | None = None,
    read_only: bool = False,
    node_id: str | None = None,
    fs_chunk_size: int | None = None,
    db_page_size: int | None = None,
    db_block_pages: int | None = None,
    compression: str | None = None,
    compaction_threshold: int | None = None,
    vfs_conflict_policy: str | None = None,
    auto_sync_interval_ms: int | None = None,
) -> AsyncVault:
    """Opens (or initializes if empty) a Bucklite vault asynchronously."""
    vault = await asyncio.to_thread(
        lambda: open_vault(
            bucket,
            endpoint=endpoint,
            region=region,
            credentials=credentials,
            sync_mode=sync_mode,
            hydration=hydration,
            durability=durability,
            encryption_key=encryption_key,
            encryption_key_id=encryption_key_id,
            local_cache_dir=local_cache_dir,
            max_cache_bytes=max_cache_bytes,
            read_only=read_only,
            node_id=node_id,
            fs_chunk_size=fs_chunk_size,
            db_page_size=db_page_size,
            db_block_pages=db_block_pages,
            compression=compression,
            compaction_threshold=compaction_threshold,
            vfs_conflict_policy=vfs_conflict_policy,
            auto_sync_interval_ms=auto_sync_interval_ms,
        )
    )
    return AsyncVault(vault)
