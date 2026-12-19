"""Example RAG store using Bucklite Python SDK: documents in VFS, embeddings in synced SQLite."""

from __future__ import annotations

import math
import struct
from bucklite import open_vault


def embed(text: str, dims: int = 8) -> list[float]:
    """Deterministic toy embedding for self-contained local demonstration."""
    vec = [0.0] * dims
    for token in text.lower().split():
        h = sum(ord(ch) for ch in token)
        vec[h % dims] += 1.0
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


def pack_f32(vec: list[float]) -> bytes:
    return struct.pack(f"<{len(vec)}f", *vec)


def unpack_f32(raw: bytes) -> list[float]:
    count = len(raw) // 4
    return list(struct.unpack(f"<{count}f", raw))


def cosine(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b))


def main() -> None:
    uri = "memory://python-rag-store"
    with open_vault(uri, node_id="rag-writer") as vault:
        vault.db.execute_batch(
            """
            CREATE TABLE IF NOT EXISTS doc_chunks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                vfs_path TEXT NOT NULL,
                byte_offset INTEGER NOT NULL,
                byte_length INTEGER NOT NULL,
                embedding BLOB NOT NULL
            );
            """
        )

        corpus = {
            "/kb/storage.md": (
                "Bucklite stores immutable BLAKE3-addressed file chunks in S3 or Cloudflare R2. "
                "Range reads download only the overlapping chunks for minimal latency."
            ),
            "/kb/sqlite.md": (
                "The hybrid SQLite pager bootstraps Page Directories with tiny Range GET requests "
                "and hydrates 16-page compressed blocks on demand."
            ),
            "/kb/sync.md": (
                "Mode A uses single-writer CAS fencing on head.json while Mode B supports "
                "offline-first multi-writer CRDT and HLC convergence."
            ),
        }

        for path, body in corpus.items():
            raw = body.encode("utf-8")
            vault.fs.write_file(path, raw, mime_type="text/markdown")
            vec = embed(body)
            vault.db.execute(
                "INSERT INTO doc_chunks (vfs_path, byte_offset, byte_length, embedding) VALUES (?, ?, ?, ?)",
                [path, 0, len(raw), pack_f32(vec)],
            )

        sync = vault.sync()
        print(f"Synced RAG store (pushed_tx_count={sync.pushed_tx_count})")

    # Open a stateless on-demand reader and retrieve the top matching passage via range read.
    with open_vault(uri, read_only=True, hydration="on_demand") as reader:
        query_text = "multi-writer offline CRDT HLC sync"
        q_vec = embed(query_text)
        rows = reader.db.query("SELECT vfs_path, byte_offset, byte_length, embedding FROM doc_chunks")
        scored = [
            (cosine(q_vec, unpack_f32(r["embedding"])), r)
            for r in rows
        ]
        scored.sort(key=lambda item: item[0], reverse=True)
        best_score, best = scored[0]
        passage = reader.fs.read_range(
            best["vfs_path"], best["byte_offset"], best["byte_length"]
        ).decode("utf-8")
        print(f"Query: {query_text!r}")
        print(f"Top hit ({best_score:.3f}) -> {best['vfs_path']}: {passage}")


if __name__ == "__main__":
    main()
