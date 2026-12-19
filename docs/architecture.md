# Bucklite System Architecture

This document describes the internal architecture of **Bucklite**, including crate boundaries, data flows, the hybrid local + on-demand SQLite pager, multi-runtime bindings, and Cloudflare Workers execution.

---

## 1. High-Level Component Diagram

```mermaid
flowchart TB
    subgraph Runtimes["Language SDKs & Bindings"]
        TS["TypeScript SDK\n(Node / Bun / Deno)"]
        CFW["Cloudflare Workers\n(WASM + R2 Binding)"]
        PY["Python SDK\n(PyO3 / Maturin)"]
        GO["Go SDK\n(CGO / modernc VFS)"]
        RS["Rust SDK\n(Native Crate)"]
    end

    subgraph Core["Rust Workspace Core"]
        FS["bucklite-fs\nApp-Level VFS (paths, streams, chunks)"]
        SQL["bucklite-sqlite\nHybrid sqlite3_vfs + WAL/LTX + CRDT Sync"]
        CORE["bucklite-core\nWire codecs (.chk, .ltx, .chg), BLAKE3, HLC, LRU"]
        STOR["bucklite-storage\nObjectStore trait (S3, R2, Disk, Memory)"]
    end

    subgraph Infra["Persistence"]
        LOCAL["Local Disk / RAM Cache\n(LRU chunks + local SQLite pages)"]
        S3["S3 / Cloudflare R2\n(Immutable chunks, LTX/CHG, Manifests)"]
    end

    TS & CFW & PY & GO & RS --> FS & SQL
    FS --> SQL
    FS & SQL --> CORE
    CORE --> STOR
    STOR --> LOCAL & S3
```

---

## 2. Crate Responsibilities

| Crate | Responsibility | Key Dependencies |
| :--- | :--- | :--- |
| **`bucklite-core`** | Pure, `#![forbid(unsafe_code)]`, WASM-compatible logic: `.chk` / `.ltx` / `.chg` / `BKE1` binary encoders & decoders, `AES-256-GCM` seekable framed encryption, BLAKE3 hashing, zstd compression, Page Directory index, HLC clock, LWW CRDT merge engine, manifest types. | `blake3`, `aes-gcm`, `zeroize`, `zstd` (or `ruzstd` for WASM), `serde`, `ciborium`, `crc32c`, `uuid` |
| **`bucklite-storage`** | `#![forbid(unsafe_code)]` async `ObjectStore` abstraction with conditional writes (`If-Match` / `If-None-Match`) and HTTP `Range` GETs. Implementations: `S3Store` (`object_store`), `LocalDirStore` (`file://` with `.bucklite-cas.lock`), `EncryptedStore` (`BKE1`), Cloudflare R2 JS bridge (WASM), `DiskCacheStore` (optional encryption), `MemoryStore`. | `object_store`, `tokio` (native), `bytes` |
| **`bucklite-sqlite`** | Custom `sqlite3_vfs` implementation (hybrid local + on-demand pager), WAL frame extractor -> LTX segment builder, durability modes (`Manual` / `SyncOnCommit`), Mode A PITR restore, experimental Mode B `_sync_oplog` trigger generator & merger. | `rusqlite` / `libsqlite3-sys`, `bucklite-core`, `bucklite-storage` |
| **`bucklite-fs`** | `#![forbid(unsafe_code)]` high-level App-Level VFS over `_vfs_nodes` and `_vfs_chunks`: path resolution, streaming read/write, range reads, atomic rename/move, soft deletes, chunk deduplication. | `bucklite-core`, `bucklite-storage`, `bucklite-sqlite` |
| **`bucklite-ffi`** | Stable C-ABI surface (`cbindgen`) exposing opaque handles and async-bridged calls for Go (`cgo`) and other FFI consumers. | `bucklite-fs`, `bucklite-sqlite` |

---

## 3. Data Flows

### 3.1 File Write Path (Upload-Before-Commit)

1. Caller invokes `vault.fs.writeFile("/docs/a.pdf", bytes)` (or streams via `createWriteStream`).
2. `bucklite-fs` slices bytes into `fs_chunk_size` (default 2 MiB) blocks and hashes each with BLAKE3.
3. For each chunk not present in the local known-hash cache:
   * Compress with zstd (skip compression if compressed ≥ raw).
   * Wrap in `BKC1` envelope and upload to `chunks/fs/<h[0..2]>/<h>.chk` in parallel (bounded concurrency, e.g., 8).
4. Once all chunk uploads succeed, open a single SQLite transaction:
   * Upsert `_vfs_nodes` row (UUIDv7 `id`, `size`, `updated_at`).
   * Replace `_vfs_chunks` rows for `node_id`.
5. Commit SQLite transaction. (If process crashes before step 5, orphaned chunks are harmlessly swept by GC after the grace period.)

### 3.2 File Read & Range Read Path

1. Resolve `/docs/a.pdf` via recursive parent lookup on `_vfs_nodes` (indexed on `(parent_id, name)`).
2. Query `_vfs_chunks` where `byte_offset + byte_length > start AND byte_offset < end`.
3. For each required chunk hash:
   * Check local RAM/disk LRU cache.
   * On miss, `GetObject` from S3/R2, verify CRC-32C + BLAKE3, decompress, and populate cache.
4. Slice and concatenate the exact requested byte range.

### 3.3 Hybrid Pager & On-Demand Page Fetching

When `bucklite-sqlite` opens a database in **Mode A**:

1. **Bootstrap:** Fetch `manifests/head.json` + the Page Directories of `snapshot` and `segments[]` (each via a single small `Range` GET using `dir_offset` / `dir_len`).
2. **Build In-Memory Page Map:** Merge directories from oldest (`snapshot`) to newest (`segments[last]`) into a compact `page_num → (segment_idx, block_idx, offset_in_block)` lookup table.
3. **On `xRead(page_num)`:**
   * **Cache Hit:** Return 4 KiB page directly from local disk/RAM cache (<0.1 ms).
   * **Cache Miss:** Fetch the 16-page compressed block (`Range: bytes=file_offset..(file_offset+comp_len-1)`), decompress all 16 pages, store all 16 in local cache (spatial prefetching), and return `page_num`.
4. **Hydration Modes:**
   * `"eager"`: Download all blocks in parallel before returning from `openVault()`.
   * `"background"` *(default for servers/desktops)*: Return immediately using on-demand fetching while a background task downloads remaining blocks until the full DB is local.
   * `"on_demand"` *(default for Cloudflare Workers)*: Never hydrate eagerly; keep only the hot working set within `maxCacheBytes`.

### 3.4 Remote Sync (`vault.sync()`)

* **Mode A (Single-Writer):**
  * **Push:** Collect dirty pages since `last_synced_txid`, encode `.ltx` segment, upload to `db/ltx/`, CAS-update `manifests/head.json` with `If-Match`.
  * **Pull:** `GET manifests/head.json` (with `If-None-Match` for cheap 304 checks). If `remote.txid > local.txid`, fetch new segment directories, invalidate affected pages in local cache (or apply directly to local DB file), and update page map.
* **Mode B (Multi-Writer — Experimental):**
  * **Push:** Drain local `_sync_oplog`, encode `.chg` batch, upload to `db/changes/<node_id>/`, update `manifests/nodes/<node_id>.json`.
  * **Pull:** List `manifests/nodes/*.json`, fetch unseen peer `.chg` files, and apply cell-level LWW updates inside a single local SQLite transaction.

### 3.5 Client-Side Encryption (`BKE1`) & Point-in-Time Restore

* **`BKE1` framed AEAD:** Every object except plaintext `format.json` (plus optional `DiskCacheStore` blobs) is encrypted in independent 64 KiB `AES-256-GCM` frames with a 44-byte header and per-object BLAKE3-keyed subkey derived from `salt || 0x00 || object_key`. `get_range` maps plaintext spans to the minimal overlapping encrypted frames for O(1) range reads.
* **Forward PITR (`restore`):** `list_restore_points()` discovers intact snapshot/segment chains in `db/snapshots/` and `db/ltx/`. `restore(target)` materializes pages at the historical `txid` or `timestamp_ms` and writes a new forward `.snap` at `head.txid + 1` via CAS so concurrent readers never see rewritten history.

---

## 4. Cloudflare Workers Execution Strategy

Cloudflare Workers have no persistent local filesystem and strict CPU/memory limits (128 MiB RAM). Bucklite handles Workers cleanly via two patterns:

1. **Stateless Worker (Read-Heavy / On-Demand):**
   * Uses `@bucklite/wasm` + `wa-sqlite` in-memory with `hydration: "on_demand"` and `maxCacheBytes: 32 MiB`.
   * Reads directly from the native Cloudflare `R2Bucket` binding (`env.BUCKET.get(key, { range: { offset, length } })`)—zero S3 signing overhead and sub-10ms R2 reads.
   * For **Mode B (Multi-Writer)**, a stateless Worker can also emit `.chg` files directly to R2 under its own ephemeral/region `node_id`.
2. **Stateful Primary Writer (Durable Object + R2):**
   * For **Mode A (Single-Writer)** writes on Cloudflare, route mutations to a single **Cloudflare Durable Object** (which has native persistent SQLite) that flushes `.ltx` segments and file chunks to R2, while stateless Workers read on-demand from R2.

---

## 5. Compaction & Garbage Collection

Run periodically via `vault.compactAndGC()` (CLI, cron, or background worker):

1. **LTX Compaction (Mode A):** When `segments.length > compactionThreshold` (default 32), merge `snapshot + segments` into a new `.snap` file and CAS-swap `manifests/head.json`. Retain old `.snap`/`.ltx` files for `retentionWindow` (default 24h) so active readers never see 404s.
2. **Change-Set Compaction (Mode B):** Periodically snapshot the converged SQLite state with a peer watermark vector so new nodes don't replay historical `.chg` files.
3. **Chunk GC (Mark & Sweep):**
   * **Mark:** Collect all `chunk_hash` values referenced in `_vfs_chunks` (including active snapshots within `retentionWindow`).
   * **Sweep:** List `chunks/fs/` and delete objects that are unreferenced **and** have `LastModified < now - gracePeriod` (default 24h).
