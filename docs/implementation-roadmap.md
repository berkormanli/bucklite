# Bucklite Implementation Roadmap

> **Status:** All 6 milestones (**M0–M5**) are implemented and verified.  
> Verify locally with `cargo test --workspace`, `pnpm test:node && pnpm test:bun && pnpm test:deno && pnpm test:worker && pnpm test:conformance`, `bindings/python/.venv/bin/pytest`, `(cd bindings/go && go test -v ./...)`, and `pnpm minio:up && pnpm test:minio && pnpm minio:down`.

This roadmap breaks Bucklite into **6 incremental milestones (M0–M5)**. Each milestone produces a working, testable vertical slice before adding complexity.

---

## Milestone 0: Workspace & Wire Codecs (`bucklite-core`, `bucklite-storage`)
**Goal:** Establish the Rust workspace, golden conformance fixtures, and zero-I/O binary codecs.

- [x] Initialize Cargo workspace (`crates/bucklite-{core,storage,sqlite,fs,ffi}`) and `pnpm` workspace (`bindings/js-*`).
- [x] Implement `.chk` (file chunk) encoder/decoder with BLAKE3, zstd, and CRC-32C verification.
- [x] Implement `.ltx` / `.snap` (page-indexed segment) encoder/decoder + Page Directory binary search.
- [x] Implement `format.json` and `manifests/head.json` serde models.
- [x] Implement `ObjectStore` trait + `MemoryStore`, `DiskCacheStore`, and S3/R2 `object_store` backend (with `If-Match` / `If-None-Match` and `Range` GET support).
- [x] **Acceptance Criteria:** Round-trip codec tests, golden conformance vectors (`conformance/vectors/`), corruption detection (`ERR_CORRUPT_CHUNK`), and CAS `412` fencing verified against `MemoryStore` and local MinIO.

---

## Milestone 1: Mode A Single-Writer SQLite & Hybrid Pager (`bucklite-sqlite`)
**Goal:** Working local-first SQLite with LTX sync to S3/R2 and on-demand HTTP `Range` page fetching.

- [x] Implement custom `sqlite3_vfs` with RAM + disk LRU page cache.
- [x] Implement dirty-page capture on SQLite commit -> `.ltx` segment upload -> CAS `manifests/head.json` update.
- [x] Implement `on_demand` page fetcher (Page Directory bootstrap + 16-page block `Range` GETs).
- [x] Implement `background` hydrator that streams remaining blocks into local cache without blocking queries.
- [x] Implement `compactAndGC()` for merging `snapshot + ltx[]` into a new `.snap`.
- [x] **Acceptance Criteria:** Node A inserts 50k rows and syncs; Node B opens in `on_demand` mode and runs an indexed `SELECT` downloading < 2% of total DB bytes, then hydrates to 100% local in the background (`m1_50k_rows_on_demand_under_2_percent_and_background_hydration`).

---

## Milestone 2: App-Level VFS (`bucklite-fs`)
**Goal:** Full POSIX-like App-Level VFS backed by `_vfs_nodes` / `_vfs_chunks` and S3/R2 `.chk` objects.

- [x] Initialize `_vfs_nodes` and `_vfs_chunks` schema + root node automatically on `openVault()`.
- [x] Implement `writeFile`, `readFile`, `readRange`, `openReadStream`, `openWriteStream`.
- [x] Implement `stat`, `readdir`, `mkdir`, `rename`, `unlink`, `rmdir`.
- [x] Implement parallel chunk uploads with local known-hash deduplication and upload-before-commit atomicity.
- [x] Implement mark-and-sweep chunk GC with configurable grace period.
- [x] **Acceptance Criteria:** Upload a 50 MiB file, read a 4 KiB middle byte range (fetching only 1 chunk), atomically rename across directories with zero S3 copies, sync to a second node, and verify `unlink` + GC cleans orphaned chunks (`m2_50mib_full_flow`).

---

## Milestone 3: TypeScript SDK (Node / Bun / Deno) & Cloudflare Workers
**Goal:** First-class JS/TS developer experience across all 4 JS runtimes.

- [x] Build `bindings/js-native` (`@bucklite/native`) via **NAPI-RS** with native addon support.
- [x] Build `bindings/js-wasm` (`@bucklite/wasm`) via **wasm-bindgen** + `wa-sqlite` in-memory pager + Cloudflare `R2Bucket` JS bridge.
- [x] Build `bindings/js-sdk` (`bucklite`) auto-selecting native vs WASM vs R2 binding (`"workerd"` conditional export).
- [x] Ship `examples/node-bun-deno` and `examples/cloudflare-worker` (Durable Object writer + stateless Worker on-demand reader).
- [x] **Acceptance Criteria:** Identical integration test suite passes on **Node 22+**, **Bun**, **Deno**, and **Wrangler (`wrangler dev --local`)**.

---

## Milestone 4: Mode B Multi-Writer CRDT / HLC Sync
**Goal:** Offline-first and multi-region concurrent writes without S3/R2 contention.

- [x] Implement Hybrid Logical Clock (`HLC`) and `.chg` (CBOR + zstd) codec in `bucklite-core`.
- [x] Implement `_sync_oplog` change tracking (trigger generator) for user tables and `_vfs_nodes` / `_vfs_chunks`.
- [x] Implement per-node prefix push (`db/changes/<node_id>/`) and peer manifest merge (`manifests/nodes/*.json`).
- [x] Add VFS path conflict resolution policies (`lww` or `conflict_copy`).
- [x] **Acceptance Criteria:** Two offline nodes concurrently edit overlapping rows and VFS directories, reconnect to storage, sync in any order, and converge to byte-identical logical state (`mode_b_multi_writer.rs`).

---

## Milestone 5: Python & Go SDKs + Cross-Language Conformance Suite
**Goal:** Complete multi-language coverage and automated cross-runtime interop verification.

- [x] Build `bindings/python` via **PyO3 + Maturin** (sync + `asyncio` API, PEP 249 DB-API 2.0 adapter, and APSW VFS extension).
- [x] Build `bindings/go` wrapping `bucklite-ffi` (CGO) + `database/sql/driver` + `modernc.org/sqlite/vfs` integration.
- [x] Create `conformance/` CI suite: Rust writes -> Python reads -> Bun/Node appends -> Cloudflare Worker queries on-demand -> Go compacts & GCs (`pnpm test:conformance`).
- [x] Ship remaining examples (`examples/rust-cli`, `examples/python-rag-store`, `examples/go-service`, `examples/minio-smoke`) and CI/release workflows (`.github/workflows/ci.yml`, `.github/workflows/release.yml` for crates.io, npm via `pnpm`, PyPI wheels, Go module tags).
