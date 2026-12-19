<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="branding-pack/lockup/svg/bucklite-lockup-color-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="branding-pack/lockup/svg/bucklite-lockup-color.svg">
    <img alt="Bucklite" src="branding-pack/lockup/svg/bucklite-lockup-color.svg" width="360">
  </picture>
</p>

<p align="center">
  <strong>S3/R2-backed App-Level VFS &amp; chunked SQLite sync engine</strong><br>
  Rust · Node / Bun / Deno · Cloudflare Workers · Python · Go
</p>

**Bucklite** is an S3/R2-backed **App-Level Virtual Filesystem (VFS)** and **chunked SQLite sync engine** built on a single Rust core with idiomatic SDKs for **Node / Bun / Deno**, **Cloudflare Workers**, **Python**, **Go**, and **Rust**.

Bucklite unifies object storage and relational data:
- **Files** are split into immutable, content-addressed, zstd-compressed chunks in S3/R2 (`chunks/fs/`), while directory trees and file metadata live inside SQLite (`_vfs_nodes`, `_vfs_chunks`).
- **SQLite** syncs incrementally with S3/R2 using either **Single-Writer LTX page segments** (with HTTP `Range` on-demand page fetching + background local hydration) or **Multi-Writer CRDT/HLC logical change-sets**.
- **Zero external coordinator required** by default—atomic commits use S3/R2 native conditional writes (`If-Match` / `If-None-Match`).

---

## Documentation Index

| Document | Purpose |
| :--- | :--- |
| [Wire Format v1](docs/wire-format-v1.md) | Canonical S3/R2 bucket layout, binary `.chk` / `.ltx` / `.chg` encodings, manifest schemas, and CAS fencing rules. |
| [Architecture](docs/architecture.md) | Crate/package boundaries, read/write pipelines, hybrid local + on-demand pager, Cloudflare Workers design, and GC/compaction. |
| [API Reference](docs/api-reference.md) | Unified cross-language API contract (`openVault`, `fs`, `db`, `sync`, errors) for TypeScript, Rust, Python, and Go. |
| [Implementation Roadmap](docs/implementation-roadmap.md) | Phased engineering milestones (M0–M5), completed deliverables, and acceptance criteria. |
| [Development Guide](docs/development-guide.md) | Toolchain setup (`cargo`, `pnpm`, `napi-rs`, `wasm-bindgen-cli`, `maturin`, `go`), local S3/R2 dev, and testing workflow. |
| [Conformance Suite](conformance/README.md) | Golden Wire Format v1 vectors and the live 5-runtime cross-language interop suite. |
| [Changelog](CHANGELOG.md) | Release history and unreleased production-hardening changes. |

---

## Install

| Runtime | Install |
| :--- | :--- |
| **Node / Bun / Deno** | `pnpm add bucklite` (includes `@bucklite/wasm` and optional prebuilt `@bucklite/native` binaries for `darwin-arm64`, `darwin-x64`, `linux-x64-gnu`, `linux-arm64-gnu`, `linux-x64-musl`, `win32-x64-msvc`) |
| **Cloudflare Workers** | `pnpm add @bucklite/wasm` (zero S3 signing; uses native `R2Bucket` binding) |
| **Rust** | `cargo add bucklite` (or path dep `crates/bucklite` until published) |
| **Python** | `pip install bucklite` (or build locally with `maturin develop --release --manifest-path bindings/python/Cargo.toml`) |
| **Go** | `go get github.com/berkormanli/bucklite/bindings/go` (requires `libbucklite_ffi` from release artifacts or `cargo build --release -p bucklite-ffi`) |

> **Stability Statement:** Mode A (`single_writer` LTX replication) is **Beta** and recommended for production evaluation with `durability: "sync_on_commit"` when zero uncommitted loss window is required. Mode B (`multi_writer` CRDT/HLC) is **Experimental** — it does not yet support schema-evolution sync or `.chg` compaction.

---

## Quickstart

```typescript
import { openVault } from "bucklite";

const vault = await openVault({
  bucket: "s3://my-bucket/app-data", // or "file:///var/lib/bucklite" or Cloudflare R2Bucket
  syncMode: "single_writer",         // "single_writer" | "multi_writer" (experimental)
  durability: "manual",              // "manual" (default) | "sync_on_commit"
  hydration: "background",           // "eager" | "background" | "on_demand"
  encryptionKey: process.env.BUCKLITE_KEY, // optional 64-hex / 44-b64 BKE1 AES-256-GCM key
  localCacheDir: "./.bucklite-cache",
});

// 1. App-Level VFS (immutable chunks in S3/R2/local dir, metadata in synced SQLite)
await vault.fs.writeFile("/reports/q4.pdf", pdfBytes);
const entries = await vault.fs.readdir("/reports");

// 2. Relational SQLite (same DB, synced via S3/R2/local dir)
await vault.db.execute(
  "INSERT INTO reports (id, path, title) VALUES (?, ?, ?)",
  [id, "/reports/q4.pdf", "Q4 Report"],
);

await vault.sync();

// 3. Point-in-time restore (Mode A)
const points = await vault.listRestorePoints();
// await vault.restore({ txid: points[0].txid });
// await vault.restore({ timestampMs: Date.now() - 3_600_000 });

await vault.close();
```

---

## Durability, Encryption, Local Store & Restore

- **Durability & loss window:** `durability: "manual"` (default) keeps commits local until `sync()` is called (or `autoSyncIntervalMs` fires). If the process crashes before `sync()`, uncommitted local writes are lost. Set `durability: "sync_on_commit"` to flush automatically after every autocommit write, batch, or transaction `COMMIT`.
- **Client-side encryption at rest (`BKE1`):** Pass a 32-byte key (64-char hex or 44-char base64) via `encryptionKey`. Every object except plaintext `format.json` (and every local disk cache entry) is encrypted with seekable framed `AES-256-GCM` using per-object BLAKE3-derived subkeys, preserving O(1) HTTP `Range` reads.
- **Self-hosted local directory store:** Pass `file:///abs/path` (or `VaultConfig::local_dir(path)` in Rust) to run Bucklite on a plain directory with atomic temp-file + `sync_data` + `rename` writes and cross-process CAS locking via `.bucklite-cas.lock`.
- **Point-in-time restore (PITR):** In Mode A, `listRestorePoints()` discovers reconstructable `.snap`/`.ltx` history and `restore(txid | timestampMs)` publishes a new forward snapshot at `head.txid + 1` via CAS so history stays immutable and both SQL rows and VFS files roll back together.

---

## Known Limits

- **Mode B (`multi_writer`) is experimental:** Does not yet support schema-evolution synchronization across nodes, `.chg` compaction, or point-in-time restore.
- **No automatic key rotation yet:** `BKE1` supports a single master key per vault with optional `key_id` metadata; rotating keys requires re-writing objects to a new vault prefix.
- **Unsafe code scope:** `bucklite-core`, `bucklite-storage`, `bucklite-fs`, and `bucklite` enforce `#![forbid(unsafe_code)]`. `unsafe` is confined to `bucklite-ffi` (C ABI) and `bucklite-sqlite/src/vfs.rs` (`sqlite3_vfs`), verified with AddressSanitizer in CI.
- **Miri coverage:** Pure-Rust `bucklite-core` modules (`crypto`, `format`, `hlc`, `keys`, `lru`, `manifest`) run under Miri; `zstd-sys` (C FFI) and `half` (aarch64 inline asm in `ciborium`) are excluded from Miri.
- **Single-writer throughput:** Mode A `sync_on_commit` performs an object-store round trip on every commit; batch writes inside transactions or use `manual` + `autoSyncIntervalMs` for high write throughput.

---

## Supported Runtimes

| Runtime | Package / Path | Transport / Binding |
| :--- | :--- | :--- |
| **Rust** | [`crates/bucklite`](crates/bucklite) | Native (`object_store` + custom `sqlite3_vfs`) |
| **Node / Bun / Deno** | [`bindings/js-sdk`](bindings/js-sdk) (`@bucklite/native`) | NAPI-RS native addon |
| **Cloudflare Workers** | [`bindings/js-sdk`](bindings/js-sdk) (`@bucklite/wasm`) | WASM + `wa-sqlite` + native `R2Bucket` binding |
| **Python** | [`bindings/python`](bindings/python) | PyO3 0.30 / Maturin + sync & `asyncio` + DB-API 2.0 / APSW VFS |
| **Go** | [`bindings/go`](bindings/go) | CGO (`bucklite-ffi`) + `database/sql` + `modernc.org/sqlite/vfs` |

---

## Repository Layout

| Directory | Contents |
| :--- | :--- |
| `crates/` | `bucklite-core` (WASM-safe codecs/HLC), `bucklite-storage`, `bucklite-sqlite`, `bucklite-fs`, `bucklite`, `bucklite-ffi` (+ `include/bucklite.h`) |
| `bindings/` | `js-native`, `js-wasm`, `js-sdk`, `python`, `go` |
| `examples/` | [`rust-cli`](examples/rust-cli), [`node-bun-deno`](examples/node-bun-deno), [`cloudflare-worker`](examples/cloudflare-worker), [`python-rag-store`](examples/python-rag-store), [`go-service`](examples/go-service), [`minio-smoke`](examples/minio-smoke) |
| `conformance/` | 9 golden Wire Format v1 vectors + live 5-runtime interop suite (`run_conformance.mjs`) |
| `branding-pack/` | Production brand kit: SVG/PNG symbols, lockups, wordmarks, favicon/PWA pack, app icons, and GitHub social previews ([Brand Guide](branding-pack/README.md)) |
| `.github/workflows/` | [`ci.yml`](.github/workflows/ci.yml) and [`release.yml`](.github/workflows/release.yml) |

---

## Local MinIO S3 Environment

Run Bucklite end-to-end against a real local MinIO S3 server (Docker Compose required):

```bash
pnpm minio:up          # Starts MinIO (:9000 API, :9001 Console) and creates bucket "bucklite-dev"
pnpm test:minio        # Runs Mode A write/sync, on-demand range read, CAS fencing, GC, and Mode B tests
pnpm test:minio:crash  # Runs 5-writer CAS race, manual vs sync_on_commit crash, BKE1 encryption, and PITR tests
pnpm test:minio:bun    # Runs both MinIO suites under Bun
pnpm minio:down        # Stops MinIO and removes temporary volumes
```

See [`examples/minio-smoke/README.md`](examples/minio-smoke/README.md) for environment variables and `bucklite-cli` commands against MinIO.

---

## Running Tests & Conformance

```bash
# Rust workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo check -p bucklite-core --target wasm32-unknown-unknown
cargo test --workspace

# JS / TS / Cloudflare Workers (always use pnpm)
pnpm build:native && pnpm build:wasm && pnpm build:sdk
pnpm test:node && pnpm test:bun && pnpm test:deno && pnpm test:worker

# Python SDK
bindings/python/.venv/bin/pytest -v bindings/python/tests
bindings/python/.venv/bin/python examples/python-rag-store/rag_store.py

# Go SDK
cargo build --release -p bucklite-ffi
(cd bindings/go && go test -v ./...)
(cd examples/go-service && go run .)

# Live 5-runtime conformance: Rust -> Python -> Node/Bun -> Cloudflare Worker -> Go
pnpm test:conformance
```

---

## Brand Assets

| Symbol | Horizontal Lockup |
| :---: | :---: |
| <picture><source media="(prefers-color-scheme: dark)" srcset="branding-pack/symbol/svg/bucklite-symbol-color-dark.svg"><source media="(prefers-color-scheme: light)" srcset="branding-pack/symbol/svg/bucklite-symbol-color.svg"><img alt="Bucklite symbol" src="branding-pack/symbol/svg/bucklite-symbol-color.svg" width="56"></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="branding-pack/lockup/svg/bucklite-lockup-color-dark.svg"><source media="(prefers-color-scheme: light)" srcset="branding-pack/lockup/svg/bucklite-lockup-color.svg"><img alt="Bucklite lockup" src="branding-pack/lockup/svg/bucklite-lockup-color.svg" width="200"></picture> |

All SVG/PNG variants (colour, dark mode, mono cobalt, black, reversed white), the web/PWA [`favicon-pack/`](branding-pack/favicon-pack/), and GitHub Social Preview cards in [`social/`](branding-pack/social/) are documented in [`branding-pack/README.md`](branding-pack/README.md).

---

## License

Dual-licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option. See [CHANGELOG.md](CHANGELOG.md) for release notes.
