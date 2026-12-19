# Bucklite API Reference (Unified Cross-Language Contract)

All Bucklite SDKs (**TypeScript**, **Rust**, **Python**, **Go**) implement the same conceptual API, configuration options, and error taxonomy, adapted to each language's idioms.

---

## 1. Configuration (`VaultConfig`)

| Option | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `bucket` | `string \| R2Bucket` | *(required)* | S3 URI (`s3://bucket/prefix`), local directory URI (`file:///path`), or Cloudflare `R2Bucket` binding. |
| `endpoint` | `string?` | `undefined` | Custom S3-compatible endpoint (e.g., `https://<account>.r2.cloudflarestorage.com` or `http://localhost:9000`). |
| `region` | `string?` | `"auto"` | AWS region (`"auto"` for Cloudflare R2). |
| `credentials` | `{ accessKeyId, secretAccessKey, sessionToken? }?` | Env vars | Optional explicit credentials; falls back to standard AWS/R2 env vars. |
| `syncMode` | `"single_writer" \| "multi_writer"` | `"single_writer"` | Replication protocol (`"multi_writer"` is **experimental**). Must match `format.json` if bucket is already initialized. |
| `durability` | `"manual" \| "sync_on_commit"` | `"manual"` | `"manual"` keeps commits local until `sync()`; `"sync_on_commit"` flushes after every autocommit write/transaction commit. |
| `encryptionKey` | `string?` | `undefined` | 32-byte key (64-char hex or 44-char base64) enabling client-side `BKE1` `AES-256-GCM` encryption at rest. |
| `encryptionKeyId` | `string?` | `undefined` | Optional non-secret key identifier stored in plaintext `format.json`. |
| `hydration` | `"eager" \| "background" \| "on_demand"` | `"background"` (`"on_demand"` on Workers) | Controls how SQLite pages are fetched from S3/R2. |
| `localCacheDir` | `string?` | OS temp / none on Workers | Local directory for persistent LRU chunk & page cache. |
| `maxCacheBytes` | `number` | `536870912` (512 MiB) / `33554432` (32 MiB on Workers) | Upper bound on local cache size. |
| `readOnly` | `boolean` | `false` | Disables all write operations and CAS fencing checks. |
| `nodeId` | `string?` | Auto UUIDv7 | Stable identifier for this node (recommended to persist in `multi_writer` mode). |
| `autoSyncIntervalMs` | `number?` | `undefined` (manual) | Optional periodic background sync interval. |

---

## 2. Core Vault Operations

### `openVault(config) -> Vault`
Opens (or initializes if empty) a Bucklite vault, validates `format.json`, loads manifests/page directories, and starts background hydration if enabled.

### `vault.sync() -> SyncResult`
Synchronizes local state with S3/R2 (pushes local dirty LTX segments or CRDT change-sets, and pulls remote updates).
```typescript
interface SyncResult {
  pushedTxCount: number;
  pulledTxCount: number;
  currentTxId?: number;        // Mode A
  mergedPeerNodes?: string[];  // Mode B
}
```

### `vault.listRestorePoints() -> RestorePoint[]`
*(Mode A only)* Scans `.snap` and `.ltx` objects in storage and returns all reconstructable point-in-time targets ordered by `txid`.

### `vault.restore(target: { txid } | { timestampMs }) -> RestoreResult`
*(Mode A only)* Reconstructs the historical database state (including VFS metadata), writes a new forward snapshot at `head.txid + 1`, CAS-updates `manifests/head.json`, and reopens the local SQLite handle.

### `vault.compactAndGC(options?) -> GCResult`
Compacts LTX/change segments into a fresh snapshot and sweeps unreferenced file chunks older than `gracePeriodMs` (default `86_400_000` / 24h).

### `vault.close() -> void`
Flushes pending writes (if configured), stops background tasks, and closes SQLite handles cleanly.

---

## 3. App-Level VFS (`vault.fs`)

All paths are POSIX-style normalized strings starting with `/` (e.g., `"/reports/2026/q4.pdf"`).

| Method | Signature | Description |
| :--- | :--- | :--- |
| `writeFile` | `(path, data, opts?) -> FileStat` | Writes/overwrites a file (chunks -> S3/R2 -> atomic SQLite metadata commit). |
| `readFile` | `(path) -> Uint8Array` | Reads the entire file into memory. |
| `readRange` | `(path, offset, length) -> Uint8Array` | Reads only the overlapping S3/R2 chunks for `[offset, offset + length)`. |
| `openReadStream` | `(path, opts?) -> AsyncIterable<Uint8Array>` | Streams chunks sequentially without buffering the full file. |
| `openWriteStream` | `(path, opts?) -> WritableStream` | Streams chunks directly to S3/R2 as each `fs_chunk_size` boundary fills; commits metadata on close. |
| `stat` | `(path) -> FileStat \| null` | Instant local SQLite lookup returning size, kind, timestamps, mimeType, meta. |
| `readdir` | `(path) -> FileStat[]` | Lists direct children of a directory from local SQLite. |
| `mkdir` | `(path, { recursive? }) -> void` | Creates directory node(s) in `_vfs_nodes`. |
| `rename` | `(oldPath, newPath) -> void` | Atomic SQLite metadata move (zero S3/R2 data copies). |
| `unlink` | `(path) -> void` | Soft-deletes a file (marks `deleted_at`; chunks swept later by GC). |
| `rmdir` | `(path, { recursive? }) -> void` | Soft-deletes an empty (or recursive) directory tree. |

```typescript
interface FileStat {
  id: string;
  path: string;
  name: string;
  kind: "file" | "dir";
  size: number;
  mimeType?: string;
  meta?: Record<string, unknown>;
  createdAt: number;
  updatedAt: number;
}
```

---

## 4. Synced SQLite (`vault.db`)

| Method | Signature | Description |
| :--- | :--- | :--- |
| `execute` | `(sql, params?) -> { rowsAffected, lastInsertRowid }` | Executes DDL/DML statements. |
| `query` | `<T>(sql, params?) -> T[]` | Executes a `SELECT` and returns typed rows. |
| `queryOne` | `<T>(sql, params?) -> T \| null` | Returns first matching row or `null`. |
| `transaction` | `(fn: (tx) => Promise<T>) -> Promise<T>` | Runs an atomic SQLite transaction (rolls back on throw). |
| `enableMultiWriterTable` | `(tableName) -> void` | **Experimental** *(Mode B)* Installs HLC change-tracking triggers on a user table. |

---

## 5. Error Taxonomy

All SDKs map core Rust errors to typed, structured error codes:

| Code | Meaning | Recommended Handling |
| :--- | :--- | :--- |
| `ERR_FENCED` | Mode A CAS `If-Match` failed because another writer updated `head.json`. | Reload/pull remote state or route writes to the active primary. |
| `ERR_NOT_FOUND` | VFS path or object does not exist. | Handle as missing file (`ENOENT`). |
| `ERR_ALREADY_EXISTS` | Path collision on non-overwrite create/mkdir. | Handle as `EEXIST`. |
| `ERR_READ_ONLY` | Write attempted on a `readOnly: true` vault. | Switch to writer instance or route to primary. |
| `ERR_CORRUPT_CHUNK` | CRC-32C or BLAKE3 verification failed on a fetched chunk/block. | Retry fetch; alert if persistent. |
| `ERR_UNSUPPORTED_VERSION` | `format.json` `spec_version` is newer than this SDK supports. | Upgrade Bucklite SDK. |
| `ERR_STORAGE` | Underlying S3/R2 network, auth, or throttling error. | Retry with exponential backoff. |

---

## 6. Multi-Language Ergonomics

### Rust
```rust
let vault = bucklite::open_vault(VaultConfig::s3("s3://my-bucket/app")
    .sync_mode(SyncMode::SingleWriter)
    .hydration(Hydration::Background))
    .await?;

vault.fs().write_file("/hello.txt", b"hello world").await?;
let rows = vault.db().query("SELECT * FROM _vfs_nodes", ()).await?;
vault.sync().await?;
```

### Python
```python
from bucklite import open_vault

vault = open_vault(bucket="s3://my-bucket/app", sync_mode="single_writer")
vault.fs.write_file("/hello.txt", b"hello world")
rows = vault.db.query("SELECT id, name FROM _vfs_nodes")
vault.sync()
```

### Go
Module: `go get github.com/berkormanli/bucklite/bindings/go`
```go
vault, err := bucklite.OpenVault(ctx, bucklite.Config{
    Bucket:     "s3://my-bucket/app", // or "file:///var/lib/bucklite"
    SyncMode:   bucklite.SingleWriter,
    Durability: bucklite.DurabilitySyncOnCommit,
    Hydration:  bucklite.Background,
})
defer vault.Close()

_, err = vault.FS.WriteFile(ctx, "/hello.txt", []byte("hello world"))
err = vault.Sync(ctx)
```
