"""Typed dataclasses for Bucklite Python SDK."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class FileStat:
    id: str
    path: str
    name: str
    kind: str  # "file" | "dir"
    size: int
    mime_type: str | None
    meta: dict[str, Any] | None
    created_at: int
    updated_at: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FileStat:
        return cls(
            id=data["id"],
            path=data["path"],
            name=data["name"],
            kind=data["kind"],
            size=int(data["size"]),
            mime_type=data.get("mime_type"),
            meta=data.get("meta"),
            created_at=int(data["created_at"]),
            updated_at=int(data["updated_at"]),
        )


@dataclass(frozen=True)
class SyncResult:
    pushed_tx_count: int
    pulled_tx_count: int
    current_tx_id: int
    merged_peer_nodes: list[str]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SyncResult:
        return cls(
            pushed_tx_count=int(data["pushed_tx_count"]),
            pulled_tx_count=int(data["pulled_tx_count"]),
            current_tx_id=int(data["current_tx_id"]),
            merged_peer_nodes=list(data.get("merged_peer_nodes", [])),
        )


@dataclass(frozen=True)
class GcResult:
    compacted: bool
    snapshot_tx_id: int | None
    deleted_segments: int
    scanned_chunks: int
    live_chunks: int
    deleted_chunks: int
    reclaimed_bytes: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> GcResult:
        snap = data.get("snapshot_tx_id")
        return cls(
            compacted=bool(data["compacted"]),
            snapshot_tx_id=int(snap) if snap is not None else None,
            deleted_segments=int(data["deleted_segments"]),
            scanned_chunks=int(data["scanned_chunks"]),
            live_chunks=int(data["live_chunks"]),
            deleted_chunks=int(data["deleted_chunks"]),
            reclaimed_bytes=int(data["reclaimed_bytes"]),
        )


@dataclass(frozen=True)
class ExecuteResult:
    rows_affected: int
    last_insert_rowid: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ExecuteResult:
        return cls(
            rows_affected=int(data["rows_affected"]),
            last_insert_rowid=int(data["last_insert_rowid"]),
        )


@dataclass(frozen=True)
class HydrationStatus:
    total_live_blocks: int
    hydrated_blocks: int
    is_complete: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HydrationStatus:
        return cls(
            total_live_blocks=int(data["total_live_blocks"]),
            hydrated_blocks=int(data["hydrated_blocks"]),
            is_complete=bool(data["is_complete"]),
        )


@dataclass(frozen=True)
class EncryptionConfig:
    algorithm: str
    key_id: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> EncryptionConfig:
        return cls(algorithm=data["algorithm"], key_id=data.get("key_id"))


@dataclass(frozen=True)
class RestorePoint:
    txid: int
    min_tx: int
    timestamp_ms: int
    is_snapshot: bool
    page_count: int
    key: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RestorePoint:
        return cls(
            txid=int(data["txid"]),
            min_tx=int(data["min_tx"]),
            timestamp_ms=int(data["timestamp_ms"]),
            is_snapshot=bool(data["is_snapshot"]),
            page_count=int(data["page_count"]),
            key=data["key"],
        )


@dataclass(frozen=True)
class RestoreResult:
    restored_from_txid: int
    new_txid: int
    epoch: int
    page_count: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RestoreResult:
        return cls(
            restored_from_txid=int(data["restored_from_txid"]),
            new_txid=int(data["new_txid"]),
            epoch=int(data["epoch"]),
            page_count=int(data["page_count"]),
        )


@dataclass(frozen=True)
class BucketFormat:
    spec_version: int
    hash_algo: str
    fs_chunk_size: int
    db_page_size: int
    db_block_pages: int
    compression: str
    sync_mode: str
    encryption: EncryptionConfig | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BucketFormat:
        enc = data.get("encryption")
        return cls(
            spec_version=int(data["spec_version"]),
            hash_algo=data["hash_algo"],
            fs_chunk_size=int(data["fs_chunk_size"]),
            db_page_size=int(data["db_page_size"]),
            db_block_pages=int(data["db_block_pages"]),
            compression=data["compression"],
            sync_mode=data["sync_mode"],
            encryption=EncryptionConfig.from_dict(enc) if isinstance(enc, dict) else None,
        )
