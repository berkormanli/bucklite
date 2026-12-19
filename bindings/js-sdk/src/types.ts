export { BuckliteError, type ErrorCode } from "@bucklite/wasm/errors";

/** Replication protocol mode stored in `format.json`. Note: `"multi_writer"` is **experimental**. */
export type SyncMode = "single_writer" | "multi_writer";
export type VfsConflictPolicy = "lww" | "conflict_copy";
export type HydrationMode = "eager" | "background" | "on_demand";
/** Write durability mode (`"manual"` by default, or `"sync_on_commit"`). */
export type DurabilityMode = "manual" | "sync_on_commit";
export type Compression = "zstd" | "none";
export type BackendMode = "auto" | "native" | "wasm";

export interface EncryptionConfig {
  algorithm: "aes256_gcm_bke1";
  key_id?: string;
}

export type RestoreTarget = { txid: number } | { timestampMs: number };

export interface RestorePoint {
  txid: number;
  minTx: number;
  timestampMs: number;
  isSnapshot: boolean;
  pageCount: number;
  key: string;
}

export interface RestoreResult {
  restoredFromTxId: number;
  newTxId: number;
  epoch: number;
  pageCount: number;
}

export interface R2ObjectLike {
  key: string;
  size: number;
  etag: string;
  uploaded: Date;
}

export interface R2ObjectBodyLike extends R2ObjectLike {
  arrayBuffer(): Promise<ArrayBuffer>;
}

export interface R2ObjectsLike {
  objects: R2ObjectLike[];
  truncated: boolean;
  cursor?: string;
}

export interface R2BucketLike {
  get(
    key: string,
    options?: {
      onlyIf?: { etagMatches?: string; etagDoesNotMatch?: string };
      range?: { offset?: number; length?: number; suffix?: number };
    },
  ): Promise<R2ObjectLike | R2ObjectBodyLike | null>;
  head(key: string): Promise<R2ObjectLike | null>;
  put(
    key: string,
    value: Uint8Array | ArrayBuffer | ArrayBufferView | string | ReadableStream | Blob | null,
    options?: {
      onlyIf?: { etagMatches?: string; etagDoesNotMatch?: string };
    },
  ): Promise<R2ObjectLike | null>;
  delete(keys: string | string[]): Promise<void>;
  list(options?: { prefix?: string; cursor?: string; limit?: number }): Promise<R2ObjectsLike>;
}

export interface BucketCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
}

export type SqlParam = string | number | boolean | bigint | Uint8Array | null | undefined;

export interface BucketFormat {
  spec_version: number;
  hash_algo: string;
  fs_chunk_size: number;
  db_page_size: number;
  db_block_pages: number;
  compression: Compression;
  sync_mode: SyncMode;
  encryption?: EncryptionConfig;
}

export interface VaultConfig {
  bucket: string | R2BucketLike | object;
  prefix?: string;
  backend?: BackendMode;
  endpoint?: string;
  region?: string;
  credentials?: BucketCredentials;
  syncMode?: SyncMode;
  vfsConflictPolicy?: VfsConflictPolicy;
  hydration?: HydrationMode;
  /** Write durability mode: `"manual"` (default) or `"sync_on_commit"`. */
  durability?: DurabilityMode;
  /** 32-byte encryption key encoded as 64-char hex or 44-char base64 for client-side BKE1 AES-256-GCM. */
  encryptionKey?: string;
  /** Optional non-secret key identifier recorded in plaintext `format.json`. */
  encryptionKeyId?: string;
  localCacheDir?: string;
  maxCacheBytes?: number;
  readOnly?: boolean;
  nodeId?: string;
  fsChunkSize?: number;
  dbPageSize?: number;
  dbBlockPages?: number;
  compression?: Compression;
  compactionThreshold?: number;
  autoSyncIntervalMs?: number;
}

export interface FileStat {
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

export interface WriteOptions {
  mimeType?: string;
  meta?: Record<string, unknown>;
  createParents?: boolean;
}

export interface SyncResult {
  pushedTxCount: number;
  pulledTxCount: number;
  currentTxId?: number;
  mergedPeerNodes?: string[];
}

export interface GcOptions {
  compactionThreshold?: number;
  forceCompaction?: boolean;
  retentionWindowMs?: number;
  gracePeriodMs?: number;
  writeAuditLog?: boolean;
}

export interface GcResult {
  compacted: boolean;
  snapshotTxId?: number;
  deletedSegments: number;
  scannedChunks: number;
  liveChunks: number;
  deletedChunks: number;
  reclaimedBytes: number;
}

export interface ExecuteResult {
  rowsAffected: number;
  lastInsertRowid: number;
}

export interface VaultFS {
  writeFile(path: string, data: Uint8Array, opts?: WriteOptions): Promise<FileStat>;
  readFile(path: string): Promise<Uint8Array>;
  readRange(path: string, offset: number, length: number): Promise<Uint8Array>;
  openReadStream(path: string): AsyncIterable<Uint8Array>;
  openWriteStream(path: string, opts?: WriteOptions): WritableStream<Uint8Array>;
  stat(path: string): Promise<FileStat | null>;
  readdir(path: string): Promise<FileStat[]>;
  mkdir(path: string, opts?: { recursive?: boolean }): Promise<FileStat>;
  rename(oldPath: string, newPath: string): Promise<void>;
  unlink(path: string): Promise<void>;
  rmdir(path: string, opts?: { recursive?: boolean }): Promise<void>;
}

export interface VaultTx {
  execute(sql: string, params?: SqlParam[]): Promise<ExecuteResult>;
  query<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T[]>;
  queryOne<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T | null>;
}

export interface VaultDB {
  execute(sql: string, params?: SqlParam[]): Promise<ExecuteResult>;
  executeBatch(sql: string): Promise<void>;
  query<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T[]>;
  queryOne<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T | null>;
  transaction<T>(fn: (tx: VaultTx) => Promise<T>): Promise<T>;
  /** @experimental Enables Mode B CRDT/HLC tracking for `tableName`. */
  enableMultiWriterTable(tableName: string): Promise<void>;
}

export interface Vault {
  readonly format: BucketFormat;
  readonly fs: VaultFS;
  readonly db: VaultDB;
  sync(): Promise<SyncResult>;
  listRestorePoints(): Promise<RestorePoint[]>;
  restore(target: RestoreTarget): Promise<RestoreResult>;
  compactAndGC(opts?: GcOptions): Promise<GcResult>;
  close(): Promise<void>;
}
