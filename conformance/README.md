# Bucklite Conformance Vectors & Cross-Language Suite (v1)

This directory contains:
1. Canonical golden test vectors (`vectors/`) for the Bucklite Wire Format v1 (`docs/wire-format-v1.md`).
2. The live 5-runtime cross-language interoperability suite (`run_conformance.mjs`):
   **Rust (`bucklite-cli`) -> Python (`bindings/python`) -> Node & Bun (`bindings/js-sdk`) -> Cloudflare Worker (`@bucklite/wasm` + R2) -> Go (`bindings/go`)**.

## Running the 5-Runtime Conformance Suite

```bash
cargo build --release -p bucklite-ffi
pnpm test:conformance
```

`run_conformance.mjs` starts a zero-Docker, path-style S3 mock HTTP server (`s3_mock_server.mjs`) with full `If-Match`, `If-None-Match`, `Range`, and `ListObjectsV2` XML semantics, mirrors the exact wire-format bytes into a local Cloudflare R2 binding via `wrangler dev --local`, and verifies end-to-end reads, writes, compaction, and chunk GC across every runtime.

## Golden Vectors (`vectors/`)

| File | Description |
| :--- | :--- |
| `format_v1.json` | Canonical `format.json` bucket configuration |
| `head_manifest_v1.json` | Mode A `manifests/head.json` manifest |
| `node_manifest_v1.json` | Mode B `manifests/nodes/<node_id>.json` manifest |
| `chunk_raw.chk` | Uncompressed `BKC1` chunk (incompressible pseudo-random payload) |
| `chunk_zstd.chk` | Zstd-compressed `BKC1` chunk (compressible repeating text) |
| `segment_delta.ltx` | Multi-block zstd-compressed `BLTX` delta segment |
| `snapshot_base.snap` | Base `BLTX` snapshot segment (`LTX_FLAG_SNAPSHOT`) |
| `change_batch.chg` | Zstd-compressed CBOR `BCHG` Mode B change batch |
| `manifest_vectors.json` | Expected BLAKE3 hashes, lengths, page counts, and txids |

To regenerate vectors from `bucklite-core`:

```bash
cargo test -p bucklite-core --test conformance generate_golden_vectors -- --ignored
```
