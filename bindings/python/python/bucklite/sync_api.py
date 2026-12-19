"""Synchronous Bucklite Vault, VFS, and SQLite DB APIs."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

from . import _native
from .sqlite_vfs import BuckliteConnection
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


def _encode_meta(meta: dict[str, Any] | None) -> str | None:
    if meta is None:
        return None
    return json.dumps(meta)


class ReadStream:
    """Iterator yielding byte chunks sequentially from a VFS file."""

    def __init__(self, inner: _native.NativeReadStream) -> None:
        self._inner = inner

    def __iter__(self) -> Iterator[bytes]:
        return self

    def __next__(self) -> bytes:
        chunk = self._inner.next_chunk()
        if chunk is None:
            raise StopIteration
        return chunk


class WriteStream:
    """Context-managed streaming writer that uploads chunks directly to S3/R2."""

    def __init__(self, inner: _native.NativeWriteStream) -> None:
        self._inner = inner
        self._finished = False
        self.stat: FileStat | None = None

    def write(self, data: bytes | bytearray | memoryview) -> None:
        self._inner.write(data)

    def finish(self) -> FileStat:
        if self._finished:
            assert self.stat is not None
            return self.stat
        raw = self._inner.finish()
        self._finished = True
        self.stat = FileStat.from_dict(raw)
        return self.stat

    def abort(self) -> None:
        if not self._finished:
            self._finished = True
            self._inner.abort()

    def __enter__(self) -> WriteStream:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is not None:
            self.abort()
        elif not self._finished:
            self.finish()


class VaultFS:
    """App-Level Virtual Filesystem backed by `_vfs_nodes` and `.chk` objects."""

    def __init__(self, native: _native.NativeVault) -> None:
        self._native = native

    def write_file(
        self,
        path: str,
        data: bytes | bytearray | memoryview,
        *,
        mime_type: str | None = None,
        meta: dict[str, Any] | None = None,
        create_parents: bool = True,
    ) -> FileStat:
        raw = self._native.fs_write_file(
            path,
            data,
            mime_type=mime_type,
            meta_json=_encode_meta(meta),
            create_parents=create_parents,
        )
        return FileStat.from_dict(raw)

    def read_file(self, path: str) -> bytes:
        return self._native.fs_read_file(path)

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        return self._native.fs_read_range(path, offset, length)

    def open_read_stream(self, path: str) -> ReadStream:
        return ReadStream(self._native.fs_open_read_stream(path))

    def open_write_stream(
        self,
        path: str,
        *,
        mime_type: str | None = None,
        meta: dict[str, Any] | None = None,
        create_parents: bool = True,
    ) -> WriteStream:
        return WriteStream(
            self._native.fs_open_write_stream(
                path,
                mime_type=mime_type,
                meta_json=_encode_meta(meta),
                create_parents=create_parents,
            )
        )

    def stat(self, path: str) -> FileStat | None:
        raw = self._native.fs_stat(path)
        return FileStat.from_dict(raw) if raw is not None else None

    def readdir(self, path: str) -> list[FileStat]:
        return [FileStat.from_dict(item) for item in self._native.fs_readdir(path)]

    def mkdir(self, path: str, *, recursive: bool = False) -> FileStat:
        return FileStat.from_dict(self._native.fs_mkdir(path, recursive=recursive))

    def rename(self, old_path: str, new_path: str) -> None:
        self._native.fs_rename(old_path, new_path)

    def unlink(self, path: str) -> None:
        self._native.fs_unlink(path)

    def rmdir(self, path: str, *, recursive: bool = False) -> None:
        self._native.fs_rmdir(path, recursive=recursive)


class VaultDB:
    """Synced SQLite database interface."""

    def __init__(self, native: _native.NativeVault) -> None:
        self._native = native

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> ExecuteResult:
        raw = self._native.db_execute(sql, params)
        return ExecuteResult.from_dict(raw)

    def execute_batch(self, sql: str) -> None:
        self._native.db_execute_batch(sql)

    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        return self._native.db_query(sql, params)

    def query_raw(
        self, sql: str, params: Sequence[Any] | None = None
    ) -> tuple[list[str], list[list[Any]]]:
        return self._native.db_query_raw(sql, params)

    def query_one(
        self, sql: str, params: Sequence[Any] | None = None
    ) -> dict[str, Any] | None:
        return self._native.db_query_one(sql, params)

    @contextmanager
    def transaction(self) -> Iterator[VaultDB]:
        self._native.db_execute("BEGIN IMMEDIATE")
        try:
            yield self
        except BaseException:
            self._native.db_execute("ROLLBACK")
            raise
        else:
            self._native.db_execute("COMMIT")

    def enable_multi_writer_table(self, table_name: str) -> None:
        """Experimental: enable Mode B CRDT/HLC tracking for ``table_name``."""
        self._native.db_enable_multi_writer_table(table_name)

    def connect(self) -> BuckliteConnection:
        """Returns a PEP 249 (DB-API 2.0) / sqlite3-compatible connection backed by this DB."""
        return BuckliteConnection(self)


class Vault:
    """Unified Bucklite Vault handle exposing `.fs`, `.db`, `.sync()`, and `.compact_and_gc()`."""

    def __init__(self, native: _native.NativeVault) -> None:
        self._native = native
        self.fs = VaultFS(native)
        self.db = VaultDB(native)

    @property
    def format(self) -> BucketFormat:
        return BucketFormat.from_dict(self._native.format())

    def hydration_status(self) -> HydrationStatus:
        return HydrationStatus.from_dict(self._native.hydration_status())

    def wait_for_hydration(self) -> None:
        self._native.wait_for_hydration()

    def sync(self) -> SyncResult:
        return SyncResult.from_dict(self._native.sync())

    def list_restore_points(self) -> list[RestorePoint]:
        """Lists all reconstructable Mode A point-in-time restore points."""
        return [RestorePoint.from_dict(p) for p in self._native.list_restore_points()]

    def restore(
        self, *, txid: int | None = None, timestamp_ms: int | None = None
    ) -> RestoreResult:
        """Restores a Mode A vault to a historical ``txid`` or ``timestamp_ms``."""
        return RestoreResult.from_dict(
            self._native.restore(txid=txid, timestamp_ms=timestamp_ms)
        )

    def compact_and_gc(
        self,
        *,
        compaction_threshold: int | None = None,
        force_compaction: bool = False,
        retention_window_ms: int = 86_400_000,
        grace_period_ms: int = 86_400_000,
        write_audit_log: bool = False,
    ) -> GcResult:
        raw = self._native.compact_and_gc(
            compaction_threshold=compaction_threshold,
            force_compaction=force_compaction,
            retention_window_ms=retention_window_ms,
            grace_period_ms=grace_period_ms,
            write_audit_log=write_audit_log,
        )
        return GcResult.from_dict(raw)

    def close(self) -> None:
        self._native.close()

    def __enter__(self) -> Vault:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def open_vault(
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
) -> Vault:
    """Opens (or initializes if empty) a Bucklite vault."""
    ak = credentials.get("access_key_id") or credentials.get("accessKeyId") if credentials else None
    sk = credentials.get("secret_access_key") or credentials.get("secretAccessKey") if credentials else None
    tok = credentials.get("session_token") or credentials.get("sessionToken") if credentials else None

    native = _native.open_native_vault(
        bucket,
        endpoint=endpoint,
        region=region,
        access_key_id=ak,
        secret_access_key=sk,
        session_token=tok,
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
    return Vault(native)
