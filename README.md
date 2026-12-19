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
| [Development Guide](docs/development-guide.md) | Toolchain setup (`cargo`, `pnpm`, `napi-rs`, `wasm-pack`, `maturin`, `go`), local S3/R2 dev, and testing workflow. |
| [Conformance Suite](conformance/README.md) | Golden Wire Format v1 vectors and the live 5-runtime cross-language interop suite. |

---

## Quickstart

```typescript
import { openVault } from "bucklite";

const vault = await openVault({
  bucket: "s3://my-bucket/app-data", // or Cloudflare R2Bucket binding
  syncMode: "single_writer",         // "single_writer" | "multi_writer"
  hydration: "background",           // "eager" | "background" | "on_demand"
  localCacheDir: "./.bucklite-cache",
});

// 1. App-Level VFS (immutable chunks in S3/R2, metadata in synced SQLite)
await vault.fs.writeFile("/reports/q4.pdf", pdfBytes);
const entries = await vault.fs.readdir("/reports");

// 2. Relational SQLite (same DB, synced via S3/R2)
await vault.db.execute(
  "INSERT INTO reports (id, path, title) VALUES (?, ?, ?)",
  [id, "/reports/q4.pdf", "Q4 Report"],
);

await vault.sync();
await vault.close();
```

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
pnpm minio:up     # Starts MinIO (:9000 API, :9001 Console) and creates bucket "bucklite-dev"
pnpm test:minio   # Runs Mode A write/sync, on-demand range read, CAS fencing, GC, and Mode B tests
pnpm minio:down   # Stops MinIO and removes temporary volumes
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
