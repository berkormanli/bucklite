# Bucklite: S3/R2 App-Level VFS & Synced SQLite — Wire Format & Monorepo Specification

This specification defines a cross-runtime **App-Level Virtual Filesystem (VFS)** and **chunked SQLite sync protocol** backed by S3-compatible object storage (AWS S3, Cloudflare R2, MinIO, Tigris).

---

## 1. Design Principles

1. **One Wire Format, All Runtimes:** Any SDK (Rust, Node/Bun/Deno, Cloudflare Workers, Python, Go) can read and write the same S3/R2 bucket concurrently without translation layers.
2. **Immutable Data Plane:** Every file chunk, SQLite page segment, and logical change-set in S3/R2 is immutable once written. This eliminates partial-write corruption and enables safe parallel uploads, CDN/edge caching, and point-in-time snapshots.
3. **Zero External Coordinator Required (by Default):** Atomic commits rely on S3/R2 native conditional writes (`If-Match` / `If-None-Match`). An optional lease/coordinator (e.g., Cloudflare Durable Object) can be plugged in for high-frequency write workloads.
4. **Unified Storage for Local-First & On-Demand Paging:** The same indexed page-segment format powers both full local SQLite hydration and zero-download HTTP `Range` page fetching.

---

## 2. S3 / R2 Bucket Key Layout

All objects live under a configurable bucket `<prefix>` (e.g., `tenants/acme/` or root `""`):

```text
<prefix>/
├── format.json                                  # Wire format version & DB sync mode config
├── chunks/
│   └── fs/
│       └── <hash_prefix_2>/<blake3_hex>.chk     # Immutable content-addressed file chunks
├── db/
│   ├── snapshots/
│   │   └── <txid_hex>.snap                      # Compacted base SQLite page-indexed snapshot
│   ├── ltx/                                     # [Mode A: Single-Writer] Page-level deltas
│   │   └── <epoch_hex>/<min_tx>-<max_tx>.ltx    # Indexed, zstd-compressed page segments
│   └── changes/                                 # [Mode B: Multi-Writer] Logical CRDT/HLC deltas
│       └── <node_id>/<hlc_max>-<seq>.chg        # Per-node immutable logical change-sets
├── manifests/
│   ├── head.json                                # [Mode A] Atomic CAS pointer (If-Match ETag)
│   └── nodes/
│       └── <node_id>.json                       # [Mode B] Per-node watermark & latest change key
└── gc/
    └── tombstone-<timestamp>.json               # Optional GC sweep logs
```

### `format.json` (Written once on bucket init with `If-None-Match: *`)

```json
{
  "spec_version": 1,
  "hash_algo": "blake3",
  "fs_chunk_size": 2097152,
  "db_page_size": 4096,
  "db_block_pages": 16,
  "compression": "zstd",
  "sync_mode": "single_writer"
}
```
> `sync_mode` is either `"single_writer"` (Mode A: LTX page sync) or `"multi_writer"` (Mode B: logical CRDT/HLC sync).

---

## 3. File Chunk Format (`chunks/fs/`)

Files are split into fixed-size chunks (default **2 MiB**; configurable per bucket, stored per chunk in SQLite so future versions can adopt Content-Defined Chunking / FastCDC without breaking compatibility).

### Binary Envelope (`.chk`)

```text
+-------------------+-------------------+-------------------+-------------------+
| **Magic (4B)** | "BKC1" | Flags (1B) | Raw Length (4B) | Payload (N bytes) |
| "BKC1"            | bit0: zstd        | uint32 LE         | raw or zstd bytes |
+-------------------+-------------------+-------------------+-------------------+
```

* **Keying:** Keyed by `blake3(raw_uncompressed_bytes)` in lowercase hex, sharded by the first 2 hex chars (`chunks/fs/a3/a39f...chk`).
* **Upload-before-Commit:** Chunks are uploaded before committing SQLite metadata. If a chunk already exists in the local known-set cache (or `HEAD` / conditional `If-None-Match: *` returns `412`), upload is skipped.

---

## 4. VFS Metadata Schema (Stored Inside SQLite)

Filesystem metadata lives inside the synced SQLite database so `stat`, `readdir`, `mkdir`, and `rename` are instant local SQL operations and automatically sync with relational data.

```sql
CREATE TABLE _vfs_nodes (
  id          TEXT PRIMARY KEY,          -- UUIDv7 (safe for both single & multi-writer)
  parent_id   TEXT,                      -- NULL for root "/"
  name        TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('file', 'dir')),
  size        INTEGER NOT NULL DEFAULT 0,
  mime_type   TEXT,
  meta_json   TEXT,                      -- arbitrary user metadata / permissions
  created_at  INTEGER NOT NULL,          -- unix ms
  updated_at  INTEGER NOT NULL,          -- unix ms
  deleted_at  INTEGER                    -- NULL if active; tombstone for GC & multi-writer
);

CREATE UNIQUE INDEX _vfs_nodes_path_idx
  ON _vfs_nodes (parent_id, name)
  WHERE deleted_at IS NULL;

CREATE TABLE _vfs_chunks (
  node_id     TEXT NOT NULL,
  chunk_index INTEGER NOT NULL,
  chunk_hash  TEXT NOT NULL,             -- BLAKE3 hex -> chunks/fs/<h[0:2]>/<h>.chk
  byte_offset INTEGER NOT NULL,          -- offset within the virtual file
  byte_length INTEGER NOT NULL,          -- uncompressed length of this chunk
  PRIMARY KEY (node_id, chunk_index)
);
```

> [!TIP]
> Using **UUIDv7** for `id` and soft-delete tombstones (`deleted_at`) allows the exact same VFS schema to work seamlessly in **both** Single-Writer and Multi-Writer modes without primary-key collisions.

---

## 5. SQLite Sync Wire Formats

### Mode A: Single-Writer, Multi-Reader (LTX Page Segments)

Optimized for full SQLite compatibility (FTS5, triggers, arbitrary schemas) and **on-demand HTTP Range page fetching**.

#### Binary Layout (`.snap` and `.ltx`)

Pages are sorted by `page_num` and grouped into compressed **blocks** (default: 16 pages × 4 KiB = 64 KiB uncompressed per block). A fixed-size trailer points to the **Page Directory** at the end of the file, enabling single-request `Range` lookups.

```text
+---------------------------------------------------------------+
| Header (32B): Magic "BLTX", version, page_size, min_tx, max_tx|
+---------------------------------------------------------------+
| Block 0 (zstd compressed pages [p0..p15])                     |
| Block 1 (zstd compressed pages [p16..p31])                    |
| ...                                                           |
+---------------------------------------------------------------+
| Page Directory (zstd):                                        |
|   Array of { page_num: u32, block_idx: u32, offset_in_blk: u32}|
|   Array of { block_idx: u32, file_offset: u64, comp_len: u32 }|
+---------------------------------------------------------------+
| Trailer (16B): dir_offset (u64), dir_len (u32), crc32 (u32)   |
+---------------------------------------------------------------+
```

#### Atomic Manifest (`manifests/head.json`)

```json
{
  "epoch": 1,
  "txid": 42,
  "page_size": 4096,
  "page_count": 1024,
  "writer_id": "node-us-east-1",
  "updated_at": 1766130000000,
  "snapshot": {
    "txid": 30,
    "key": "db/snapshots/0000001e.snap",
    "dir_offset": 4192000,
    "dir_len": 2304
  },
  "segments": [
    {
      "min_tx": 31,
      "max_tx": 40,
      "key": "db/ltx/00000001/0000001f-00000028.ltx",
      "dir_offset": 84200,
      "dir_len": 412
    },
    {
      "min_tx": 41,
      "max_tx": 42,
      "key": "db/ltx/00000001/00000029-0000002a.ltx",
      "dir_offset": 12400,
      "dir_len": 128
    }
  ]
}
```

#### Commit & Fencing Protocol
1. Writer captures dirty pages on SQLite commit (via WAL reader or custom VFS `xSync`).
2. Uploads new `.ltx` segment to `db/ltx/<epoch>/<min_tx>-<max_tx>.ltx`.
3. Executes `PUT manifests/head.json` with HTTP header **`If-Match: <last_known_etag>`**.
   * **200 OK:** Commit durable; store new ETag.
   * **412 Precondition Failed:** Another writer advanced the head! Abort/fence, re-fetch `head.json`, and either fail the write (`ERR_FENCED`) or rebase if configured.

---

### Mode B: Multi-Writer / Offline-First (Logical CRDT / HLC Change-Sets)

When multiple nodes write concurrently (offline or multi-region), raw page merges are impossible. Instead, each node syncs **logical cell-level mutations**.

#### Change-Set Format (`db/changes/<node_id>/<hlc_max>-<seq>.chg`)

Zstd-compressed CBOR (or MessagePack/Protobuf) array of mutations:

```json
{
  "node_id": "node-berlin-02",
  "seq": 108,
  "hlc_min": "1766130000100:0000:node-berlin-02",
  "hlc_max": "1766130000450:0002:node-berlin-02",
  "changes": [
    {
      "table": "tasks",
      "pk": ["019b3c4a-7e21-7000-8000-000000000001"],
      "col": "status",
      "val": "done",
      "hlc": "1766130000450:0001:node-berlin-02",
      "deleted": false
    }
  ]
}
```

#### Sync Protocol (Zero S3 Contention)
1. **Local Tracking:** Mutations are recorded in a local `_sync_oplog` table (via `cr-sqlite` or lightweight generated triggers using Hybrid Logical Clocks).
2. **Push:** Each node flushes its local `_sync_oplog` batch to its **own prefix** (`db/changes/<node_id>/...`) and updates `manifests/nodes/<node_id>.json`. Because each node owns its prefix, **writers never contend on S3/R2**.
3. **Pull & Merge:** Periodically (or on trigger), a node lists `manifests/nodes/*.json`, fetches any unseen `.chg` files from peer nodes, and applies them deterministically using **Last-Write-Wins (LWW) per `(table, pk, col)` ordered by `(hlc_ts, hlc_counter, node_id)`**.
4. **Compaction:** Any node can periodically upload a compacted snapshot + watermark vector (`{ node_a: seq_10, node_b: seq_42 }`) so new nodes bootstrap fast.

---

## 6. Hybrid Pager & On-Demand Page Fetching Flow

Both **Local-First** and **On-Demand** modes share the same Rust pager core:

```mermaid
flowchart TD
    Q["SQLite xRead(page_num)"] --> L1{"Local RAM / Disk\nLRU Cache?"}
    L1 -- "Hit" --> R["Return 4 KiB Page"]
    L1 -- "Miss" --> IDX["Lookup page_num in\nIn-Memory Page Index"]
    IDX --> RNG["HTTP Range GET Block\nfrom S3 / R2 (.ltx or .snap)"]
    RNG --> DEC["Zstd Decompress Block\n(16 Pages / 64 KiB)"]
    DEC --> POP["Insert All 16 Pages into\nLocal Cache (Spatial Prefetch)"]
    POP --> R

    BG["Optional Background Hydrator\n(Local-First Mode)"] -. "Streams remaining blocks\nin background" .-> POP
```

* **Why 16-page blocks (64 KiB)?** Fetching a single 4 KiB page per S3/R2 request wastes RTT latency. Fetching 64 KiB takes virtually the same RTT on S3/R2 while prefetching neighboring B-tree leaf pages.
* **Cold Start:** On open, the client downloads `manifests/head.json` + the small Page Directories (1–2 tiny `Range` GETs using `dir_offset` / `dir_len`), then immediately serves queries.
* **Local-First Hydration:** When `hydration: "background"` is enabled (default on Node/Bun/Deno/Python/Go/Rust), a background worker downloads all remaining blocks until 100% of the DB is local. On **Cloudflare Workers**, set `hydration: "none"` with a bounded in-memory LRU cache (e.g., 32 MiB).

---

## 7. Monorepo Structure

A single **Cargo workspace + `pnpm` workspace** keeps the Rust core canonical while shipping zero-friction native/WASM packages for every ecosystem.

```text
bucklite/
├── Cargo.toml                        # Rust workspace root
├── pnpm-workspace.yaml               # JS/TS workspace root (Node/Bun/Deno/Workers)
├── docs/
│   ├── wire-format-v1.md             # Canonical binary & JSON wire specification
│   ├── architecture.md               # System & hybrid pager architecture
│   ├── api-reference.md              # Unified cross-language API contract
│   ├── implementation-roadmap.md     # Phased milestones & acceptance criteria
│   └── development-guide.md          # Local toolchain, testing & release workflow
├── conformance/                      # Golden test vectors (cross-language interop)
│
├── crates/
│   ├── bucklite-core/                # Pure Rust: chunker, BLAKE3, zstd, manifests,
│   │                                 #   LTX encoder/decoder, HLC/CRDT merger, LRU cache
│   ├── bucklite-storage/             # Storage trait + impls (object_store S3/R2,
│   │                                 #   local disk cache, in-memory mock for tests)
│   ├── bucklite-sqlite/              # Custom sqlite3_vfs (hybrid pager + WAL/LTX
│   │                                 #   capture + loadable extension entrypoints)
│   ├── bucklite-fs/                  # High-level App-Level VFS (read/write/stat/readdir/
│   │                                 #   rename/stream backed by _vfs_nodes + chunks)
│   └── bucklite-ffi/                 # C-ABI exports (cbindgen) for Go & C consumers
│
├── bindings/
│   ├── js-native/                    # NAPI-RS native addon (Node, Bun, Deno via npm:)
│   │   ├── Cargo.toml
│   │   ├── package.json              # @bucklite/native
│   │   └── src/lib.rs
│   ├── js-wasm/                      # wasm-bindgen build for Cloudflare Workers & browsers
│   │   ├── Cargo.toml
│   │   ├── package.json              # @bucklite/wasm
│   │   └── src/lib.rs
│   ├── js-sdk/                       # Ergonomic TypeScript wrapper (auto-picks native vs WASM
│   │   ├── package.json              #   vs CF R2 binding; package: bucklite)
│   │   └── src/
│   ├── python/                       # PyO3 + Maturin bindings (wheels on PyPI)
│   │   ├── Cargo.toml
│   │   ├── pyproject.toml            # bucklite (Python package + sqlite3/apsw VFS loader)
│   │   └── src/lib.rs
│   └── go/                           # Go module wrapping bucklite-ffi (CGO) + optional
│       ├── go.mod                    #   pure-Go modernc.org/sqlite VFS adapter
│       └── bucklite.go
│
├── examples/
│   ├── node-bun-deno/
│   ├── cloudflare-worker/            # Worker + R2 binding (+ optional Durable Object writer)
│   ├── python-rag-store/
│   ├── go-service/
│   └── rust-cli/
│
└── .github/workflows/
    ├── ci.yml                        # Rust + pnpm + pytest + go test + conformance suite
    └── release.yml                   # Cross-compile NAPI, WASM, Maturin wheels, Go tags
```

---

## 8. Unified Ergonomic API Surface

Every language exposes the same conceptual API so developers (and AI coding assistants) can switch runtimes effortlessly:

```typescript
// TypeScript (Node / Bun / Deno / Cloudflare Workers)
import { openVault } from "bucklite";

const vault = await openVault({
  bucket: "s3://my-bucket/app-data", // or Cloudflare R2Bucket binding
  syncMode: "single_writer",         // or "multi_writer"
  hydration: "background",           // "eager" | "background" | "on_demand"
  localCacheDir: "./.bucklite-cache", // omitted on Cloudflare Workers
});

// 1. App-Level VFS (chunked to S3/R2, metadata in synced SQLite)
await vault.fs.writeFile("/reports/q4.pdf", pdfBytes);
const files = await vault.fs.readdir("/reports");
const slice = await vault.fs.readRange("/reports/q4.pdf", 0, 4096);

// 2. Synced SQLite (same DB, shares local cache & S3/R2 sync)
await vault.db.execute(
  "INSERT INTO documents (id, path, title) VALUES (?, ?, ?)",
  [id, "/reports/q4.pdf", "Q4 Report"]
);
await vault.sync(); // flushes LTX or CRDT change-set chunks to S3/R2
```

---

## 9. Garbage Collection & Compaction

Because S3/R2 chunks are immutable, old chunks accumulate over time. A periodic background or CLI `vault.compactAndGC()` job handles cleanup safely:

1. **DB Compaction:** Merge `snapshot + N ltx segments` (or old `.chg` files) into a new `.snap` file and atomically swap `manifests/head.json`.
2. **File Chunk GC (Mark & Sweep with Grace Period):**
   * **Mark:** Query `SELECT DISTINCT chunk_hash FROM _vfs_chunks` (plus any retained snapshot manifests).
   * **Sweep:** List `chunks/fs/`, and delete any object that is **both** unreferenced **and** older than `grace_period` (e.g., 24 hours) so in-flight uploads from active clients are never deleted.

---

## 10. Open Decisions Before Scaffolding

1. **Project Name:** Locked in as **`bucklite`**.
2. **First Vertical Slice Scope:** Should we start by scaffolding the full Rust workspace (`bucklite-core`, `bucklite-storage`, `bucklite-sqlite`, `bucklite-fs`) with **Mode A (Single-Writer LTX + Hybrid Pager)** and a **TypeScript (`pnpm`) binding** first, then layer in Mode B (Multi-Writer CRDT) and Python/Go?
3. **Cloudflare Workers Write Path:** On Workers (which have no local disk), do you want Workers to be **on-demand readers** (with writes going to a remote primary / Durable Object), or also support **Mode B multi-writer** directly from a Worker?
