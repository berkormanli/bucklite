# Changelog

All notable changes to Bucklite are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Write durability modes:** Added `durability: "manual" | "sync_on_commit"` (`DurabilityMode::Manual` default, `DurabilityMode::SyncOnCommit`). `sync_on_commit` automatically flushes committed SQLite/VFS changes to object storage on every autocommit statement, batch, or transaction `COMMIT` (without flushing mid-transaction).
- **Client-side encryption at rest (`BKE1`):** Added seekable framed `AES-256-GCM` encryption with per-object BLAKE3-derived subkeys (`EncryptionKey`, `EncryptedStore`, `EncryptedObjectStore` in WASM) and encrypted local disk cache (`DiskCacheStore::open_encrypted`). Keeps `format.json` plaintext so missing/wrong keys fail immediately and supports O(1) HTTP `Range` decryption.
- **Point-in-time restore (PITR):** Added `list_restore_points()` and `restore(TxId | TimestampMs)` across Rust, C FFI, Go, Python, Node/Bun/Deno, WASM/Workers, and `bucklite-cli`. Restores publish a new forward snapshot at `head.txid + 1` via CAS so history stays immutable and both SQLite tables and VFS files roll back together.
- **Local directory backend (`file://`):** Added `LocalDirStore` (`VaultConfig::local_dir()` / `file:///path` URIs) with crash-safe atomic writes (`temp -> sync_data -> rename`), seek-based range reads, BLAKE3 ETags, and cross-process CAS locking via `.bucklite-cas.lock` for self-hosting without S3.
- **Fuzzing & property-based testing:** Added `proptest` suites (`crates/bucklite-core/tests/proptest_decoders.rs`) and `cargo-fuzz` libFuzzer targets (`fuzz/`) for chunk, LTX, CHG, and BKE1 decoders. Hardened Zstd decompression (`64 MiB` cap) and LTX directory decoding against overflow/OOM inputs.
- **Safety & CI hardening:** Added `#![forbid(unsafe_code)]` on `bucklite-core`, `bucklite-storage`, `bucklite-fs`, and `bucklite`. Added CI jobs for Miri (`bucklite-core` pure-Rust modules), AddressSanitizer (`bucklite-ffi` + `bucklite-sqlite`), `fuzz` compile check, and live MinIO crash/concurrency/encryption/PITR integration tests under both Node and Bun.
- **Licenses & prebuilt packaging:** Added `LICENSE-MIT` and `LICENSE-APACHE`. Expanded release workflow to build and publish all 6 NAPI-RS prebuilt platform packages (`darwin-arm64`, `darwin-x64`, `linux-x64-gnu`, `linux-arm64-gnu`, `linux-x64-musl`, `win32-x64-msvc`) and switched `@bucklite/native` to `optionalDependencies` in `bucklite` with a portable WASM fallback message.

### Changed
- **Go module path:** Fixed module path from `github.com/bucklite/bucklite-go` to `github.com/berkormanli/bucklite/bindings/go` across `bindings/go`, `examples/go-service`, and `conformance/steps/step_go`.
- **Mode B labeled experimental:** Explicitly marked `multi_writer` / `enable_multi_writer_table` as **Experimental** in code doc comments, SDK types, README, docs, and website.
- **WASM tooling:** Pinned CI and release workflows to `wasm-bindgen-cli 0.2.130` matching `bindings/js-wasm/Cargo.lock`.

## [0.1.0] - 2026-12-19

### Added
- Initial Bucklite implementation (Milestones 0–5):
  - `bucklite-core`: canonical wire format v1 (`.chk`, `.snap`, `.ltx`, `.chg`, `format.json`, `head.json`, node manifests, HLC, key layout).
  - `bucklite-storage`: `ObjectStore` trait with `S3Store`, `MemoryStore`, `PrefixedStore`, `DiskCacheStore`, and `MetricsStore`.
  - `bucklite-sqlite`: custom `sqlite3_vfs`, on-demand LTX block pager, background hydration, Mode A compaction, and experimental Mode B CRDT/HLC replication.
  - `bucklite-fs`: App-Level VFS with content-addressed chunking, deduplication, streaming read/write, and mark-and-sweep GC.
  - Multi-runtime bindings: NAPI-RS (`@bucklite/native`), WASM + `wa-sqlite` (`@bucklite/wasm`), unified TS SDK (`bucklite`), C FFI (`bucklite-ffi`), Go (`bindings/go`), Python (`bindings/python`), and Cloudflare Workers adapter.
  - Cross-runtime conformance harness, MinIO smoke tests, `branding-pack/`, and documentation site (`site/`).
