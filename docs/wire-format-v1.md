# Bucklite Wire Format Specification (v1)

**Status:** Draft v1.0  
**Scope:** Canonical object storage layout, binary encodings, manifest schemas, and concurrency protocols shared by all Bucklite SDKs (Rust, TypeScript/JS, Cloudflare Workers, Python, Go).

---

## 1. Compatibility & Invariants

1. **Immutability:** Objects under `chunks/fs/`, `db/snapshots/`, `db/ltx/`, and `db/changes/` are **write-once**. Clients MUST never overwrite an existing object key under these prefixes.
2. **Endianness:** All fixed-width integers in binary envelopes are **Little-Endian (LE)** unless explicitly noted.
3. **Hashing:** All content hashes use **BLAKE3** (256-bit, encoded as 64 lowercase hexadecimal characters).
4. **Compression:** Default compression is **Zstandard (zstd)** (level 3 by default; decoders must accept any valid zstd frame).
5. **Conditional Writes:** Atomic pointer updates rely on S3/R2 `If-Match` (ETag) and `If-None-Match: *`.

---

## 2. Bucket Key Layout

All keys are rooted at an optional user-configured `<prefix>` (normalized with no leading `/` and a single trailing `/` when non-empty):

```text
<prefix>
├── format.json                                  # Immutable bucket configuration
├── chunks/
│   └── fs/
│       └── <h[0..2]>/<blake3_64>.chk            # Content-addressed file chunks
├── db/
│   ├── snapshots/
│   │   └── <txid_16hex>.snap                    # Compacted page-indexed base snapshot
│   ├── ltx/                                     # [Mode A: Single-Writer]
│   │   └── <epoch_8hex>/<min_tx_16hex>-<max_tx_16hex>.ltx
│   └── changes/                                 # [Mode B: Multi-Writer]
│       └── <node_id>/<hlc_ms_16hex>-<seq_8hex>.chg
├── manifests/
│   ├── head.json                                # [Mode A] CAS-guarded DB head
│   └── nodes/
│       └── <node_id>.json                       # [Mode B] Per-node watermark
└── gc/
    └── sweep-<unix_ms>.json                     # Optional GC audit log
```

---

## 3. Bucket Initialization (`format.json`)

Created once using `PUT <prefix>format.json` with `If-None-Match: *`. If `412 Precondition Failed` is returned, the client MUST read the existing `format.json` and validate compatibility.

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

| Field | Type | Constraints |
| :--- | :--- | :--- |
| `spec_version` | `u32` | Must be `1`. Readers MUST reject unknown higher versions. |
| `hash_algo` | `string` | `"blake3"`. |
| `fs_chunk_size` | `u32` | Default `2097152` (2 MiB). Range: 64 KiB – 16 MiB. |
| `db_page_size` | `u32` | Valid SQLite page size (power of 2, 512–65536). Default `4096`. |
| `db_block_pages` | `u32` | Pages per compressed block in `.snap`/`.ltx`. Default `16` (64 KiB). |
| `compression` | `string` | `"zstd"` or `"none"`. |
| `sync_mode` | `string` | `"single_writer"` or `"multi_writer"`. |

---

## 4. File Chunk Format (`.chk`)

Key: `<prefix>chunks/fs/<hash[0..2]>/<hash>.chk` where `<hash> = blake3(raw_bytes)`.

### Binary Layout

| Offset | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0` | 4 B | `magic` | ASCII `"BKC1"` (`0x42 0x4B 0x43 0x31`) |
| `4` | 1 B | `flags` | `bit 0`: `1` = zstd compressed, `0` = raw uncompressed. Bits 1–7 reserved (`0`). |
| `5` | 4 B | `raw_len` | `u32` LE uncompressed payload length in bytes. |
| `9` | 4 B | `crc32` | `u32` LE CRC-32C (Castagnoli) of the **payload bytes** (offset `13..`). |
| `13` | `N` B | `payload` | Raw or zstd-compressed chunk bytes. |

**Compression heuristic:** If compressed size ≥ `raw_len` (e.g., already-compressed JPEGs/PDFs/zips), writers SHOULD store uncompressed bytes with `flags = 0` to avoid wasted CPU on decode.

---

## 5. VFS Metadata Tables (Inside SQLite)

All Bucklite vaults reserve the `_vfs_*` and `_bucklite_*` table prefixes.

```sql
CREATE TABLE IF NOT EXISTS _vfs_nodes (
  id          TEXT PRIMARY KEY,          -- UUIDv7
  parent_id   TEXT,                      -- NULL for root "/"
  name        TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('file', 'dir')),
  size        INTEGER NOT NULL DEFAULT 0,
  mime_type   TEXT,
  meta_json   TEXT,                      -- JSON object for custom attributes/mode
  created_at  INTEGER NOT NULL,          -- Unix epoch ms
  updated_at  INTEGER NOT NULL,          -- Unix epoch ms
  deleted_at  INTEGER                    -- NULL when active; Unix ms when soft-deleted
);

CREATE UNIQUE INDEX IF NOT EXISTS _vfs_nodes_active_path
  ON _vfs_nodes (COALESCE(parent_id, ''), name)
  WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS _vfs_chunks (
  node_id     TEXT NOT NULL,
  chunk_index INTEGER NOT NULL,
  chunk_hash  TEXT NOT NULL,             -- 64-char BLAKE3 hex
  byte_offset INTEGER NOT NULL,          -- Starting byte offset in virtual file
  byte_length INTEGER NOT NULL,          -- Uncompressed byte length of chunk
  PRIMARY KEY (node_id, chunk_index)
);
```

### Root Directory Invariant
Every initialized vault contains a root directory node with `id = "00000000-0000-7000-8000-000000000000"`, `parent_id = NULL`, `name = ""`, `kind = "dir"`.

---

## 6. Mode A: Single-Writer Page-Indexed Segments (`.snap` / `.ltx`)

Both `.snap` (full base snapshot) and `.ltx` (incremental transaction delta) share the exact same binary format, enabling uniform on-demand HTTP `Range` page reads.

### Binary Layout

```text
+------------------------------------------------------------------+
| Header (48 bytes)                                                |
+------------------------------------------------------------------+
| Block 0 .. Block (K-1)   (zstd-compressed page groups)           |
+------------------------------------------------------------------+
| Page Directory           (zstd-compressed index)                 |
+------------------------------------------------------------------+
| Trailer (20 bytes)       (fixed offset from EOF)                 |
+------------------------------------------------------------------+
```

#### Header (48 bytes)
| Offset | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0` | 4 B | `magic` | ASCII `"BLTX"` (`0x42 0x4C 0x54 0x58`) |
| `4` | 2 B | `version` | `u16` LE (`1`) |
| `6` | 2 B | `flags` | `u16` LE (`bit 0`: `1` = snapshot, `0` = delta; `bit 1`: zstd blocks) |
| `8` | 4 B | `page_size` | `u32` LE (e.g., `4096`) |
| `12` | 4 B | `page_count` | `u32` LE total DB page count at `max_tx` |
| `16` | 8 B | `min_tx` | `u64` LE first transaction ID included (`1` for snapshots) |
| `24` | 8 B | `max_tx` | `u64` LE last transaction ID included |
| `32` | 8 B | `timestamp_ms` | `u64` LE Unix epoch ms |
| `40` | 8 B | `reserved` | Zero-filled (`0`) |

#### Blocks (`Block 0 .. Block K-1`)
Pages in the segment are sorted ascending by `page_num` (1-indexed, matching SQLite) and partitioned into blocks of up to `db_block_pages` (default 16) pages. Each block is independently zstd-compressed so any single block can be fetched via a single HTTP `Range: bytes=start-end` request.

#### Page Directory (zstd-compressed binary)
Decompressed layout:
- `block_count: u32`
- `block_entries[block_count]`: each `{ file_offset: u64, comp_len: u32, raw_len: u32, first_page: u32, page_cnt: u16, _pad: u16 }`
- `page_count_in_seg: u32`
- `page_entries[page_count_in_seg]`: sorted by `page_num`, each `{ page_num: u32, block_idx: u32, offset_in_block: u32 }`

#### Trailer (20 bytes, always the last 20 bytes of the object)
| Offset (from EOF-20) | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0` | 8 B | `dir_offset` | `u64` LE byte offset of Page Directory |
| `8` | 4 B | `dir_len` | `u32` LE compressed byte length of Page Directory |
| `12` | 4 B | `dir_crc32` | `u32` LE CRC-32C of compressed Page Directory |
| `16` | 4 B | `magic_end` | ASCII `"XTLB"` |

### Manifest Schema (`manifests/head.json`)

```json
{
  "spec_version": 1,
  "epoch": 1,
  "txid": 42,
  "page_size": 4096,
  "page_count": 1024,
  "writer_id": "node-us-east-1",
  "updated_at": 1766130000000,
  "snapshot": {
    "txid": 30,
    "key": "db/snapshots/000000000000001e.snap",
    "dir_offset": 4192000,
    "dir_len": 2304
  },
  "segments": [
    {
      "min_tx": 31,
      "max_tx": 40,
      "key": "db/ltx/00000001/000000000000001f-0000000000000028.ltx",
      "dir_offset": 84200,
      "dir_len": 412
    }
  ]
}
```

### CAS Commit & Fencing Rules
1. Writer reads `manifests/head.json` and records its HTTP `ETag`.
2. On commit, writer uploads `.ltx` segment (`min_tx = prev_txid + 1`, `max_tx = new_txid`).
3. Writer issues `PUT manifests/head.json` with `If-Match: <prev_etag>` (or `If-None-Match: *` for txid `1`).
4. On `412 Precondition Failed`, the writer is **fenced**: it MUST NOT retry blindly; it returns `ErrFenced` (or reloads remote state if configured for auto-rebase).

---

## 7. Mode B: Multi-Writer Logical Change-Sets (`.chg`)

Key: `<prefix>db/changes/<node_id>/<hlc_ms_16hex>-<seq_8hex>.chg`

### Binary Envelope
| Offset | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0` | 4 B | `magic` | ASCII `"BCHG"` |
| `4` | 1 B | `flags` | `bit 0`: zstd compressed |
| `5` | 4 B | `raw_len` | `u32` LE uncompressed CBOR length |
| `9` | 4 B | `crc32` | `u32` LE CRC-32C of payload |
| `13` | `N` B | `payload` | CBOR-encoded `ChangeBatch` |

### `ChangeBatch` Payload Schema (CBOR / JSON-equivalent)

```json
{
  "node_id": "node-berlin-02",
  "seq": 108,
  "hlc_min": "1766130000100:0000:node-berlin-02",
  "hlc_max": "1766130000450:0002:node-berlin-02",
  "ops": [
    {
      "table": "reports",
      "pk": ["019b3c4a-7e21-7000-8000-000000000001"],
      "col": "title",
      "val": "Q4 Final Report",
      "hlc": "1766130000450:0001:node-berlin-02",
      "tombstone": false
    }
  ]
}
```

### Per-Node Manifest (`manifests/nodes/<node_id>.json`)

```json
{
  "node_id": "node-berlin-02",
  "latest_seq": 108,
  "hlc_max": "1766130000450:0002:node-berlin-02",
  "updated_at": 1766130000455,
  "changes": [
    { "seq": 107, "key": "db/changes/node-berlin-02/0000019b3c4a0000-0000006b.chg" },
    { "seq": 108, "key": "db/changes/node-berlin-02/0000019b3c4a015e-0000006c.chg" }
  ]
}
```

### Deterministic Conflict Resolution
Every `(table, pk, col)` cell carries a Hybrid Logical Clock tuple `(wall_ms, logical_counter, node_id)`. When applying remote ops, the higher tuple wins lexicographically. Row deletion sets `tombstone = true` on a reserved `__deleted` sentinel column with an HLC timestamp.
