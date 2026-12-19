# Bucklite Local MinIO Smoke Environment

A Docker Compose environment and end-to-end smoke test verifying Bucklite against a real local **MinIO** S3-compatible server (including `If-Match` / `If-None-Match` conditional writes, HTTP `Range` GETs, compaction/GC, and Mode B multi-writer convergence).

## Quickstart

From the repository root:

```bash
pnpm minio:up     # Starts MinIO (:9000 API, :9001 Console) and creates bucket "bucklite-dev"
pnpm test:minio   # Runs all 5 live MinIO smoke checks
```

Open the MinIO Console at `http://127.0.0.1:9001` (`minioadmin` / `minioadmin`) to inspect the `chunks/fs/`, `db/ltx/`, `db/snapshots/`, `db/changes/`, and `manifests/` objects created under `smoke-modea-*` and `smoke-modeb-*`.

## Testing With `bucklite-cli`

```bash
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_REGION=us-east-1

cargo run -p bucklite-cli -- write-file \
  --bucket s3://bucklite-dev/rust-minio-smoke \
  --endpoint http://127.0.0.1:9000 \
  --path /hello.txt \
  --text "hello-minio-from-rust"

cargo run -p bucklite-cli -- read-file \
  --bucket s3://bucklite-dev/rust-minio-smoke \
  --endpoint http://127.0.0.1:9000 \
  --path /hello.txt
```

## Configuration

Copy `.env.example` or export environment variables to point at a different endpoint or bucket:

| Variable | Default |
| :--- | :--- |
| `BUCKLITE_TEST_ENDPOINT` | `http://127.0.0.1:9000` |
| `BUCKLITE_TEST_BUCKET` | `bucklite-dev` |
| `AWS_ACCESS_KEY_ID` | `minioadmin` |
| `AWS_SECRET_ACCESS_KEY` | `minioadmin` |
| `AWS_REGION` | `us-east-1` |
| `MINIO_API_PORT` | `9000` |
| `MINIO_CONSOLE_PORT` | `9001` |

## Cleanup

```bash
pnpm minio:down   # Stops containers and removes the temporary MinIO volume
```
