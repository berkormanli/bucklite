# Bucklite Rust CLI Example

Standalone CLI demonstrating `bucklite` against `MemoryStore` (`demo`) or any S3/R2-compatible endpoint.

```bash
cargo run -p bucklite-cli -- demo
cargo run -p bucklite-cli -- write-file --bucket s3://my-bucket/app --endpoint http://127.0.0.1:9000 --path /docs/hello.txt --text "hello"
cargo run -p bucklite-cli -- query --bucket s3://my-bucket/app --endpoint http://127.0.0.1:9000 --sql "SELECT * FROM _vfs_nodes"
```
