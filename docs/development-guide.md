# Bucklite Development Guide

This guide covers local toolchain setup, running S3/R2 locally, building all language targets, and running the test suite.

---

## 1. Prerequisites

| Tool | Minimum Version | Purpose |
| :--- | :--- | :--- |
| **Rust (`rustup`)** | 1.82+ | Core crates (`bucklite-*`), NAPI, PyO3, WASM |
| **`wasm32-unknown-unknown` target** | Latest | `rustup target add wasm32-unknown-unknown` |
| **`wasm-bindgen-cli`** | 0.2.130 | Building `@bucklite/wasm` for Cloudflare Workers |
| **Node.js + `pnpm`** | Node 22+, `pnpm` 9+ | JS/TS workspace & NAPI-RS builds (always use `pnpm`, not `npm`) |
| **Bun & Deno** *(optional)* | Latest | Multi-runtime JS integration tests |
| **Python + `uv` / `maturin`** | Python 3.10+ | Python wheel builds and `pytest` |
| **Go** | 1.23+ | Go bindings and `go test` |
| **Docker** *(optional)* | Latest | Local MinIO instance for S3 integration tests |

---

## 2. Local S3 / R2 Testing Environment

Unit tests run against `MemoryStore` (zero external dependencies). For end-to-end S3/R2 integration tests:

### Option A: Local MinIO (S3-compatible, supports `If-Match` & `Range`)
```bash
docker run -d --name bucklite-minio \
  -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin \
  quay.io/minio/minio server /data --console-address ":9001"
```

Export test environment variables:
```bash
export BUCKLITE_TEST_ENDPOINT="http://127.0.0.1:9000"
export BUCKLITE_TEST_BUCKET="bucklite-dev"
export AWS_ACCESS_KEY_ID="minioadmin"
export AWS_SECRET_ACCESS_KEY="minioadmin"
export AWS_REGION="us-east-1"
```

### Option B: Local Cloudflare R2 (via Wrangler)
For Cloudflare Workers development, `examples/cloudflare-worker` uses Wrangler's built-in local R2 emulator:
```bash
cd examples/cloudflare-worker
pnpm wrangler dev
```

---

## 3. Common Build & Test Commands

### Rust Core
```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

### TypeScript / Node / Bun / Deno (`pnpm`)
```bash
pnpm install
pnpm --filter @bucklite/native build
pnpm --filter @bucklite/wasm build
pnpm --filter bucklite test
```

### Python (`maturin`)
```bash
cd bindings/python
maturin develop --release
pytest
```

### Go
```bash
cargo build --release -p bucklite-ffi
cd bindings/go
go test ./...
```

---

## 4. Coding & Wire-Format Conventions

1. **Wire Compatibility First:** Any change to binary layouts (`.chk`, `.ltx`, `.chg`) or manifest JSON schemas MUST be updated in `docs/wire-format-v1.md` and verified against `conformance/` golden fixtures before merging.
2. **Never Mutate Immutable Keys:** Never issue an unconditional `PUT` to an existing chunk/segment key. Use content-addressed or monotonic keys only.
3. **WASM Compatibility in `bucklite-core`:** Keep `bucklite-core` free of OS/filesystem/Tokio dependencies so it compiles cleanly to `wasm32-unknown-unknown` for Cloudflare Workers.
4. **Structured Errors:** All public errors must map to a code defined in `docs/api-reference.md` (`ERR_FENCED`, `ERR_NOT_FOUND`, `ERR_CORRUPT_CHUNK`, etc.).
5. **No `unsafe` Outside FFI/SQLite VFS:** Confine `unsafe` blocks strictly to `bucklite-sqlite` (`sqlite3_vfs` callbacks) and `bucklite-ffi` (C-ABI boundaries), with safety invariants documented on every block.
