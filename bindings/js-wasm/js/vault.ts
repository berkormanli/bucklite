import SQLiteESMFactory from "@journeyapps/wa-sqlite/dist/wa-sqlite-async.mjs";
import * as SQLiteApi from "@journeyapps/wa-sqlite/src/sqlite-api.js";
import * as SQLITE from "@journeyapps/wa-sqlite/src/sqlite-constants.js";
import type { BucketFormatDto, CodecBindings } from "./codec.js";
import { BuckliteError } from "./errors.js";
import { ByteLruCache } from "./lru.js";
import { ModeBController } from "./mode_b.js";
import { BuckliteWaSqliteVfs, type RestorePoint, type RestoreResult, type RestoreTarget } from "./pager.js";
import {
  EncryptedObjectStore,
  isR2BucketLike,
  PrefixedObjectStore,
  R2ObjectStore,
  type R2BucketLike,
  type WasmObjectStore,
} from "./storage.js";

const FORMAT_KEY = "format.json";
const ROOT_NODE_ID = "00000000-0000-7000-8000-000000000000";
const DEFAULT_WORKERS_CACHE_BYTES = 32 * 1024 * 1024;
const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder();

const VFS_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS _vfs_nodes (
  id          TEXT PRIMARY KEY,
  parent_id   TEXT,
  name        TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('file', 'dir')),
  size        INTEGER NOT NULL DEFAULT 0,
  mime_type   TEXT,
  meta_json   TEXT,
  created_at  INTEGER NOT NULL,
  updated_at  INTEGER NOT NULL,
  deleted_at  INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS _vfs_nodes_active_path
  ON _vfs_nodes (COALESCE(parent_id, ''), name)
  WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS _vfs_chunks (
  node_id     TEXT NOT NULL,
  chunk_index INTEGER NOT NULL,
  chunk_hash  TEXT NOT NULL,
  byte_offset INTEGER NOT NULL,
  byte_length INTEGER NOT NULL,
  PRIMARY KEY (node_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS _vfs_chunks_hash_idx
  ON _vfs_chunks (chunk_hash);
`;

export type SqlParam = string | number | boolean | bigint | Uint8Array | null | undefined;

export interface WasmVaultConfig {
  bucket: R2BucketLike | WasmObjectStore;
  prefix?: string;
  syncMode?: "single_writer" | "multi_writer";
  vfsConflictPolicy?: "lww" | "conflict_copy";
  hydration?: "eager" | "background" | "on_demand";
  durability?: "manual" | "sync_on_commit";
  encryptionKey?: string;
  encryptionKeyId?: string;
  maxCacheBytes?: number;
  readOnly?: boolean;
  nodeId?: string;
  fsChunkSize?: number;
  dbPageSize?: number;
  dbBlockPages?: number;
  compression?: "zstd" | "none";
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

export interface ExecuteResult {
  rowsAffected: number;
  lastInsertRowid: number;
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

export interface WasmVaultTx {
  execute(sql: string, params?: SqlParam[]): Promise<ExecuteResult>;
  query<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T[]>;
  queryOne<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T | null>;
}

export interface WasmVault {
  readonly format: BucketFormatDto;
  readonly fs: {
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
  };
  readonly db: {
    execute(sql: string, params?: SqlParam[]): Promise<ExecuteResult>;
    executeBatch(sql: string): Promise<void>;
    query<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T[]>;
    queryOne<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): Promise<T | null>;
    transaction<T>(fn: (tx: WasmVaultTx) => Promise<T>): Promise<T>;
    enableMultiWriterTable(tableName: string): Promise<void>;
  };
  sync(): Promise<SyncResult>;
  listRestorePoints(): Promise<RestorePoint[]>;
  restore(target: RestoreTarget): Promise<RestoreResult>;
  compactAndGC(opts?: GcOptions): Promise<GcResult>;
  close(): Promise<void>;
}

export type { RestorePoint, RestoreResult, RestoreTarget };

function uuidV7(): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  const ts = BigInt(Date.now());
  bytes[0] = Number((ts >> 40n) & 0xffn);
  bytes[1] = Number((ts >> 32n) & 0xffn);
  bytes[2] = Number((ts >> 24n) & 0xffn);
  bytes[3] = Number((ts >> 16n) & 0xffn);
  bytes[4] = Number((ts >> 8n) & 0xffn);
  bytes[5] = Number(ts & 0xffn);
  bytes[6] = (bytes[6] & 0x0f) | 0x70;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function normalizePath(path: string): string {
  if (!path || !path.startsWith("/")) {
    throw new BuckliteError("ERR_INVALID_INPUT", `VFS path must start with '/': ${path}`);
  }
  if (path.includes("\0")) {
    throw new BuckliteError("ERR_INVALID_INPUT", "VFS path must not contain NUL bytes");
  }
  const parts: string[] = [];
  for (const seg of path.split("/")) {
    if (seg === "") continue;
    if (seg === "." || seg === "..") {
      throw new BuckliteError("ERR_INVALID_INPUT", `VFS path must not contain '.' or '..': ${path}`);
    }
    parts.push(seg);
  }
  return parts.length === 0 ? "/" : `/${parts.join("/")}`;
}

function splitParent(norm: string): [string, string] {
  if (norm === "/") {
    throw new BuckliteError("ERR_INVALID_INPUT", "root '/' has no parent");
  }
  const idx = norm.lastIndexOf("/");
  const parent = idx === 0 ? "/" : norm.slice(0, idx);
  return [parent, norm.slice(idx + 1)];
}

function pathComponents(norm: string): string[] {
  return norm === "/" ? [] : norm.slice(1).split("/");
}

function joinChild(parent: string, name: string): string {
  return parent === "/" ? `/${name}` : `${parent}/${name}`;
}

function normalizeParams(params?: SqlParam[]): Array<number | string | Uint8Array | null> {
  if (!params) return [];
  return params.map((p) => {
    if (p === null || p === undefined) return null;
    if (typeof p === "boolean") return p ? 1 : 0;
    if (typeof p === "bigint") return Number(p);
    return p;
  });
}

async function ensureOrValidateFormat(
  store: WasmObjectStore,
  codec: CodecBindings,
  desired: BucketFormatDto,
  readOnly: boolean,
): Promise<BucketFormatDto> {
  try {
    const out = await store.get(FORMAT_KEY);
    const existing = codec.validateBucketFormat(TEXT_DECODER.decode(out.data));
    if (existing.sync_mode !== desired.sync_mode) {
      throw new BuckliteError(
        "ERR_INVALID_INPUT",
        `bucket sync_mode ${existing.sync_mode} does not match requested ${desired.sync_mode}`,
      );
    }
    return existing;
  } catch (e) {
    if (!(e instanceof BuckliteError && e.code === "ERR_NOT_FOUND")) {
      throw e;
    }
  }

  if (readOnly) {
    throw new BuckliteError(
      "ERR_NOT_FOUND",
      "bucket is not initialized (missing format.json) and vault is read-only",
    );
  }

  const encoded = TEXT_ENCODER.encode(JSON.stringify(desired, null, 2));
  try {
    await store.putIfNotExists(FORMAT_KEY, encoded);
    return desired;
  } catch (e) {
    if (e instanceof BuckliteError && e.code === "ERR_ALREADY_EXISTS") {
      const out = await store.get(FORMAT_KEY);
      return codec.validateBucketFormat(TEXT_DECODER.decode(out.data));
    }
    throw e;
  }
}

let vfsCounter = 0;

export interface WasmRuntimeModules {
  codec: CodecBindings;
  waSqliteWasm?: WebAssembly.Module;
  waSqliteBinary?: Uint8Array;
}

export async function openWasmVault(
  config: WasmVaultConfig,
  modules: WasmRuntimeModules,
): Promise<WasmVault> {
  const { codec } = modules;
  const rawStore: WasmObjectStore = isR2BucketLike(config.bucket)
    ? new R2ObjectStore(config.bucket)
    : config.bucket;
  const rawPrefixedStore =
    config.prefix && config.prefix.length > 0
      ? new PrefixedObjectStore(rawStore, config.prefix)
      : rawStore;

  const readOnly = config.readOnly ?? false;
  const durability = config.durability ?? "manual";
  const maxCacheBytes = config.maxCacheBytes ?? DEFAULT_WORKERS_CACHE_BYTES;
  const compactionThreshold = config.compactionThreshold ?? 32;

  const desiredFormat: BucketFormatDto = {
    spec_version: 1,
    hash_algo: "blake3",
    fs_chunk_size: config.fsChunkSize ?? 2 * 1024 * 1024,
    db_page_size: config.dbPageSize ?? 4096,
    db_block_pages: config.dbBlockPages ?? 16,
    compression: config.compression ?? "zstd",
    sync_mode: config.syncMode ?? "single_writer",
    ...(config.encryptionKey
      ? {
          encryption: {
            algorithm: "aes256_gcm_bke1" as const,
            ...(config.encryptionKeyId ? { key_id: config.encryptionKeyId } : {}),
          },
        }
      : {}),
  };
  codec.validateBucketFormat(JSON.stringify(desiredFormat));

  // Always read/write plaintext format.json on rawPrefixedStore BEFORE wrapping with EncryptedObjectStore.
  const format = await ensureOrValidateFormat(rawPrefixedStore, codec, desiredFormat, readOnly);
  const isMultiWriter = format.sync_mode === "multi_writer";

  let store: WasmObjectStore = rawPrefixedStore;
  if (format.encryption) {
    if (!config.encryptionKey) {
      throw new BuckliteError(
        "ERR_INVALID_INPUT",
        "bucket is encrypted (AES-256-GCM BKE1); encryptionKey is required",
      );
    }
    store = new EncryptedObjectStore(rawPrefixedStore, codec, config.encryptionKey);
  } else if (config.encryptionKey) {
    throw new BuckliteError(
      "ERR_INVALID_INPUT",
      "bucket is not encrypted; omit encryptionKey when opening it",
    );
  }

  const factoryOpts = modules.waSqliteWasm
    ? {
        instantiateWasm: (
          imports: WebAssembly.Imports,
          successCallback: (instance: WebAssembly.Instance, module: WebAssembly.Module) => void,
        ) => {
          WebAssembly.instantiate(modules.waSqliteWasm!, imports).then((instance) => {
            successCallback(instance, modules.waSqliteWasm!);
          });
          return {};
        },
      }
    : modules.waSqliteBinary
      ? {
          instantiateWasm: (
            imports: WebAssembly.Imports,
            successCallback: (instance: WebAssembly.Instance, module: WebAssembly.Module) => void,
          ) => {
            const bin = modules.waSqliteBinary!;
            const buf = bin.buffer.slice(bin.byteOffset, bin.byteOffset + bin.byteLength) as ArrayBuffer;
            WebAssembly.instantiate(buf, imports).then(({ instance, module }) => {
              successCallback(instance, module);
            });
            return {};
          },
        }
      : undefined;

  const sqliteModule = await SQLiteESMFactory(factoryOpts);
  const sqlite3 = SQLiteApi.Factory(sqliteModule);

  vfsCounter += 1;
  const vfsName = `bucklite-wasm-${vfsCounter}`;
  const mainDbPath = `/bucklite/wasm-${vfsCounter}.db`;
  const writerId = config.nodeId ?? uuidV7();
  const dbCacheBudget = Math.floor(maxCacheBytes / 2);
  const chunkCacheBudget = maxCacheBytes - dbCacheBudget;

  const vfs = new BuckliteWaSqliteVfs(
    vfsName,
    sqliteModule,
    mainDbPath,
    store,
    codec,
    format,
    isMultiWriter ? false : readOnly,
    writerId,
    dbCacheBudget,
  );
  if (!isMultiWriter) {
    await vfs.bootstrap();
    if (config.hydration === "eager") {
      await vfs.hydrateAll();
    }
  }

  sqlite3.vfs_register(vfs, false);

  const openFlags =
    readOnly && !isMultiWriter
      ? SQLITE.SQLITE_OPEN_READONLY
      : SQLITE.SQLITE_OPEN_READWRITE | SQLITE.SQLITE_OPEN_CREATE;

  let dbHandle = await sqlite3.open_v2(mainDbPath, openFlags, vfsName);
  let closed = false;

  if (!readOnly || isMultiWriter) {
    if (vfs.dbFileSize === 0) {
      await sqlite3.exec(dbHandle, `PRAGMA page_size = ${format.db_page_size};`);
    }
    await sqlite3.exec(dbHandle, "PRAGMA journal_mode = DELETE;\nPRAGMA foreign_keys = ON;");
  }

  let modeB: ModeBController | null = null;
  if (isMultiWriter) {
    modeB = new ModeBController(
      sqlite3,
      dbHandle,
      store,
      codec,
      format,
      writerId,
      config.vfsConflictPolicy ?? "lww",
      readOnly,
    );
    await modeB.init();
  }

  // Serializes all SQLite operations on this single connection.
  let opChain: Promise<unknown> = Promise.resolve();
  function runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const next = opChain.then(fn, fn);
    opChain = next.catch(() => undefined);
    return next;
  }

  async function rawExecute(sql: string, params?: SqlParam[]): Promise<ExecuteResult> {
    if (closed) throw new BuckliteError("ERR_INTERNAL", "vault is closed");
    const bound = normalizeParams(params);
    let lastRowId = 0;
    for await (const stmt of sqlite3.statements(dbHandle, sql)) {
      if (bound.length > 0) {
        sqlite3.bind_collection(stmt, bound);
      }
      await sqlite3.step(stmt);
    }
    const rowsAffected = sqlite3.changes(dbHandle);
    for await (const stmt of sqlite3.statements(dbHandle, "SELECT last_insert_rowid()")) {
      if ((await sqlite3.step(stmt)) === SQLITE.SQLITE_ROW) {
        lastRowId = Number(sqlite3.column(stmt, 0) ?? 0);
      }
    }
    return { rowsAffected, lastInsertRowid: lastRowId };
  }

  async function rawQuery<T>(sql: string, params?: SqlParam[]): Promise<T[]> {
    if (closed) throw new BuckliteError("ERR_INTERNAL", "vault is closed");
    const bound = normalizeParams(params);
    const out: T[] = [];
    for await (const stmt of sqlite3.statements(dbHandle, sql)) {
      if (bound.length > 0) {
        sqlite3.bind_collection(stmt, bound);
      }
      const cols = sqlite3.column_names(stmt);
      while ((await sqlite3.step(stmt)) === SQLITE.SQLITE_ROW) {
        const row: Record<string, unknown> = {};
        for (let i = 0; i < cols.length; i += 1) {
          const v = sqlite3.column(stmt, i);
          row[cols[i]] = v instanceof Uint8Array ? v.slice() : v;
        }
        out.push(row as T);
      }
    }
    return out;
  }

  async function rawQueryOne<T>(sql: string, params?: SqlParam[]): Promise<T | null> {
    const rows = await rawQuery<T>(sql, params);
    return rows.length > 0 ? rows[0] : null;
  }

  async function rawExecuteBatch(sql: string): Promise<void> {
    if (closed) throw new BuckliteError("ERR_INTERNAL", "vault is closed");
    if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot execute DDL on read-only vault");
    await sqlite3.exec(dbHandle, sql);
  }

  async function initVfsSchema(): Promise<void> {
    if (isMultiWriter) {
      await sqlite3.exec(
        dbHandle,
        `${VFS_SCHEMA_SQL}\nINSERT OR IGNORE INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) VALUES ('${ROOT_NODE_ID}', NULL, '', 'dir', 0, 0, 0);`,
      );
      await modeB!.enableMultiWriterTable("_vfs_nodes");
      await modeB!.enableMultiWriterTable("_vfs_chunks");
      return;
    }
    const hasNodes = await rawQueryOne<{ ok: number }>(
      "SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name='_vfs_nodes'",
    );
    const hasChunks = await rawQueryOne<{ ok: number }>(
      "SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name='_vfs_chunks'",
    );
    if (hasNodes && hasChunks) {
      const hasRoot = await rawQueryOne<{ ok: number }>(
        "SELECT 1 AS ok FROM _vfs_nodes WHERE id = ? AND deleted_at IS NULL",
        [ROOT_NODE_ID],
      );
      if (hasRoot) return;
    }
    if (readOnly) {
      throw new BuckliteError("ERR_READ_ONLY", "VFS schema is not initialized and vault is read-only");
    }
    await rawExecuteBatch(
      `${VFS_SCHEMA_SQL}\nINSERT OR IGNORE INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) VALUES ('${ROOT_NODE_ID}', NULL, '', 'dir', 0, 0, 0);`,
    );
  }

  if (!readOnly || isMultiWriter) {
    await runExclusive(initVfsSchema);
  }
  if (isMultiWriter && readOnly) {
    await runExclusive(() => modeB!.sync());
  }

  const chunkCache = new ByteLruCache<string, Uint8Array>(chunkCacheBudget);
  const knownChunks = new Set<string>();

  async function uploadChunkIfNeeded(hash: string, raw: Uint8Array): Promise<void> {
    if (knownChunks.has(hash)) return;
    const encoded = codec.encodeChunk(raw, format.compression);
    const key = codec.fsChunkKey("", encoded.hash);
    try {
      await store.putIfNotExists(key, encoded.bytes);
    } catch (e) {
      if (!(e instanceof BuckliteError && e.code === "ERR_ALREADY_EXISTS")) {
        throw e;
      }
    }
    knownChunks.add(encoded.hash);
    chunkCache.set(encoded.hash, raw.slice(), raw.byteLength);
  }

  async function fetchChunk(hash: string): Promise<Uint8Array> {
    const cached = chunkCache.get(hash);
    if (cached) return cached;
    const key = codec.fsChunkKey("", hash);
    const out = await store.get(key);
    const raw = codec.decodeChunk(out.data, hash);
    chunkCache.set(hash, raw, raw.byteLength);
    knownChunks.add(hash);
    return raw;
  }

  interface NodeRow {
    id: string;
    name: string;
    kind: "file" | "dir";
    size: number;
    mime_type: string | null;
    meta_json: string | null;
    created_at: number;
    updated_at: number;
  }

  function rowToStat(row: NodeRow, fullPath: string): FileStat {
    return {
      id: row.id,
      path: fullPath,
      name: row.name,
      kind: row.kind,
      size: row.size,
      mimeType: row.mime_type ?? undefined,
      meta: row.meta_json ? (JSON.parse(row.meta_json) as Record<string, unknown>) : undefined,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  async function resolveRootRaw(): Promise<FileStat | null> {
    const row = await rawQueryOne<{ id: string; created_at: number; updated_at: number }>(
      "SELECT id, created_at, updated_at FROM _vfs_nodes WHERE id = ? AND deleted_at IS NULL",
      [ROOT_NODE_ID],
    );
    if (!row) return null;
    return {
      id: row.id,
      path: "/",
      name: "",
      kind: "dir",
      size: 0,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  async function resolveChildRaw(parentId: string, parentPath: string, name: string): Promise<FileStat | null> {
    const row = await rawQueryOne<NodeRow>(
      "SELECT id, name, kind, size, mime_type, meta_json, created_at, updated_at FROM _vfs_nodes WHERE parent_id = ? AND name = ? AND deleted_at IS NULL",
      [parentId, name],
    );
    return row ? rowToStat(row, joinChild(parentPath, name)) : null;
  }

  async function resolvePathRaw(norm: string): Promise<FileStat | null> {
    if (norm === "/") return resolveRootRaw();
    let parentId = ROOT_NODE_ID;
    let curPath = "/";
    let last: FileStat | null = null;
    for (const comp of pathComponents(norm)) {
      const child = await resolveChildRaw(parentId, curPath, comp);
      if (!child) return null;
      parentId = child.id;
      curPath = child.path;
      last = child;
    }
    return last;
  }

  async function ensureDirRaw(norm: string, nowMs: number): Promise<FileStat> {
    if (norm === "/") {
      const root = await resolveRootRaw();
      if (!root) throw new BuckliteError("ERR_NOT_FOUND", "root directory missing");
      return root;
    }
    let current = await resolveRootRaw();
    if (!current) throw new BuckliteError("ERR_NOT_FOUND", "root directory missing");
    for (const comp of pathComponents(norm)) {
      const existing = await resolveChildRaw(current.id, current.path, comp);
      if (existing) {
        if (existing.kind !== "dir") {
          throw new BuckliteError("ERR_ALREADY_EXISTS", `file exists at directory path: ${existing.path}`);
        }
        current = existing;
      } else {
        const id = uuidV7();
        const nextPath = joinChild(current.path, comp);
        await rawExecute(
          "INSERT INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) VALUES (?, ?, ?, 'dir', 0, ?, ?)",
          [id, current.id, comp, nowMs, nowMs],
        );
        current = {
          id,
          path: nextPath,
          name: comp,
          kind: "dir",
          size: 0,
          createdAt: nowMs,
          updatedAt: nowMs,
        };
      }
    }
    return current;
  }

  interface ChunkRef {
    chunk_index: number;
    chunk_hash: string;
    byte_offset: number;
    byte_length: number;
  }

  async function commitFileMetadata(
    norm: string,
    totalSize: number,
    chunkRefs: ChunkRef[],
    opts: WriteOptions,
  ): Promise<FileStat> {
    return runExclusive(async () => {
      const nowMs = Date.now();
      await sqlite3.exec(dbHandle, "BEGIN IMMEDIATE;");
      try {
        const [parentPath, name] = splitParent(norm);
        const parent =
          opts.createParents !== false
            ? await ensureDirRaw(parentPath, nowMs)
            : await resolvePathRaw(parentPath);
        if (!parent) {
          throw new BuckliteError("ERR_NOT_FOUND", `parent directory not found: ${parentPath}`);
        }
        if (parent.kind !== "dir") {
          throw new BuckliteError("ERR_INVALID_INPUT", `parent path is not a directory: ${parentPath}`);
        }

        const existing = await resolveChildRaw(parent.id, parentPath, name);
        const metaJson = opts.meta ? JSON.stringify(opts.meta) : null;
        let nodeId: string;
        let createdAt: number;

        if (existing) {
          if (existing.kind !== "file") {
            throw new BuckliteError("ERR_ALREADY_EXISTS", `directory already exists at: ${norm}`);
          }
          await rawExecute(
            "UPDATE _vfs_nodes SET size = ?, mime_type = ?, meta_json = ?, updated_at = ? WHERE id = ?",
            [totalSize, opts.mimeType ?? null, metaJson, nowMs, existing.id],
          );
          await rawExecute("DELETE FROM _vfs_chunks WHERE node_id = ?", [existing.id]);
          nodeId = existing.id;
          createdAt = existing.createdAt;
        } else {
          nodeId = uuidV7();
          createdAt = nowMs;
          await rawExecute(
            "INSERT INTO _vfs_nodes (id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at) VALUES (?, ?, ?, 'file', ?, ?, ?, ?, ?)",
            [nodeId, parent.id, name, totalSize, opts.mimeType ?? null, metaJson, nowMs, nowMs],
          );
        }

        for (const cref of chunkRefs) {
          await rawExecute(
            "INSERT INTO _vfs_chunks (node_id, chunk_index, chunk_hash, byte_offset, byte_length) VALUES (?, ?, ?, ?, ?)",
            [nodeId, cref.chunk_index, cref.chunk_hash, cref.byte_offset, cref.byte_length],
          );
        }

        await sqlite3.exec(dbHandle, "COMMIT;");
        await maybeSyncOnCommit();
        return {
          id: nodeId,
          path: norm,
          name,
          kind: "file",
          size: totalSize,
          mimeType: opts.mimeType,
          meta: opts.meta,
          createdAt,
          updatedAt: nowMs,
        };
      } catch (e) {
        await sqlite3.exec(dbHandle, "ROLLBACK;");
        throw e;
      }
    });
  }

  async function readRangeByNode(nodeId: string, offset: number, length: number): Promise<Uint8Array> {
    const end = offset + length;
    const chunks = await runExclusive(() =>
      rawQuery<ChunkRef>(
        "SELECT chunk_index, chunk_hash, byte_offset, byte_length FROM _vfs_chunks WHERE node_id = ? AND (byte_offset + byte_length) > ? AND byte_offset < ? ORDER BY chunk_index ASC",
        [nodeId, offset, end],
      ),
    );
    const out = new Uint8Array(length);
    let cursor = 0;
    for (const cref of chunks) {
      const data = await fetchChunk(cref.chunk_hash);
      const cStart = cref.byte_offset;
      const cEnd = cref.byte_offset + cref.byte_length;
      const copyStart = Math.max(offset, cStart) - cStart;
      const copyEnd = Math.min(end, cEnd) - cStart;
      if (copyEnd > copyStart) {
        out.set(data.subarray(copyStart, copyEnd), cursor);
        cursor += copyEnd - copyStart;
      }
    }
    return cursor === out.byteLength ? out : out.subarray(0, cursor);
  }

  async function reopenDb(): Promise<void> {
    await sqlite3.close(dbHandle);
    dbHandle = await sqlite3.open_v2(mainDbPath, openFlags, vfsName);
  }

  let txDepth = 0;

  async function maybeSyncOnCommit(): Promise<void> {
    if (durability !== "sync_on_commit" || readOnly || txDepth > 0) return;
    if (sqlite3.get_autocommit(dbHandle) === 0) return;
    if (isMultiWriter && modeB) {
      await modeB.sync();
    } else if (vfs.hasDirtyPages) {
      const res = await vfs.sync();
      if (res.pulledTxCount > 0) {
        await reopenDb();
      }
    }
  }

  const vault: WasmVault = {
    format,
    fs: {
      async writeFile(path, data, opts = {}) {
        if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot write to read-only vault");
        const norm = normalizePath(path);
        if (norm === "/") throw new BuckliteError("ERR_INVALID_INPUT", "cannot overwrite root '/'");

        const chunkSize = format.fs_chunk_size;
        const refs: ChunkRef[] = [];
        for (let offset = 0, idx = 0; offset < data.byteLength; offset += chunkSize, idx += 1) {
          const slice = data.subarray(offset, Math.min(offset + chunkSize, data.byteLength));
          const hash = codec.hashBytes(slice);
          await uploadChunkIfNeeded(hash, slice);
          refs.push({
            chunk_index: idx,
            chunk_hash: hash,
            byte_offset: offset,
            byte_length: slice.byteLength,
          });
        }
        return commitFileMetadata(norm, data.byteLength, refs, opts);
      },

      async readFile(path) {
        const st = await vault.fs.stat(path);
        if (!st) throw new BuckliteError("ERR_NOT_FOUND", `file not found: ${path}`);
        if (st.kind !== "file") throw new BuckliteError("ERR_INVALID_INPUT", `path is a directory: ${path}`);
        if (st.size === 0) return new Uint8Array(0);
        return readRangeByNode(st.id, 0, st.size);
      },

      async readRange(path, offset, length) {
        const st = await vault.fs.stat(path);
        if (!st) throw new BuckliteError("ERR_NOT_FOUND", `file not found: ${path}`);
        if (st.kind !== "file") throw new BuckliteError("ERR_INVALID_INPUT", `path is a directory: ${path}`);
        if (length <= 0 || offset >= st.size) return new Uint8Array(0);
        return readRangeByNode(st.id, offset, Math.min(length, st.size - offset));
      },

      async *openReadStream(path) {
        const st = await vault.fs.stat(path);
        if (!st) throw new BuckliteError("ERR_NOT_FOUND", `file not found: ${path}`);
        if (st.kind !== "file") throw new BuckliteError("ERR_INVALID_INPUT", `path is a directory: ${path}`);
        const chunks = await runExclusive(() =>
          rawQuery<ChunkRef>(
            "SELECT chunk_index, chunk_hash, byte_offset, byte_length FROM _vfs_chunks WHERE node_id = ? ORDER BY chunk_index ASC",
            [st.id],
          ),
        );
        for (const cref of chunks) {
          yield await fetchChunk(cref.chunk_hash);
        }
      },

      openWriteStream(path, opts = {}) {
        if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot write to read-only vault");
        const norm = normalizePath(path);
        if (norm === "/") throw new BuckliteError("ERR_INVALID_INPUT", "cannot overwrite root '/'");

        let pending: Uint8Array = new Uint8Array(0);
        const refs: ChunkRef[] = [];
        let totalSize = 0;

        async function flushFull(): Promise<void> {
          const chunkSize = format.fs_chunk_size;
          while (pending.byteLength >= chunkSize) {
            const block = pending.slice(0, chunkSize);
            pending = pending.slice(chunkSize);
            const hash = codec.hashBytes(block);
            await uploadChunkIfNeeded(hash, block);
            refs.push({
              chunk_index: refs.length,
              chunk_hash: hash,
              byte_offset: totalSize,
              byte_length: block.byteLength,
            });
            totalSize += block.byteLength;
          }
        }

        return new WritableStream<Uint8Array>({
          async write(chunk) {
            const merged = new Uint8Array(pending.byteLength + chunk.byteLength);
            merged.set(pending, 0);
            merged.set(chunk, pending.byteLength);
            pending = merged;
            await flushFull();
          },
          async close() {
            if (pending.byteLength > 0) {
              const hash = codec.hashBytes(pending);
              await uploadChunkIfNeeded(hash, pending);
              refs.push({
                chunk_index: refs.length,
                chunk_hash: hash,
                byte_offset: totalSize,
                byte_length: pending.byteLength,
              });
              totalSize += pending.byteLength;
              pending = new Uint8Array(0);
            }
            await commitFileMetadata(norm, totalSize, refs, opts);
          },
        });
      },

      async stat(path) {
        const norm = normalizePath(path);
        return runExclusive(() => resolvePathRaw(norm));
      },

      async readdir(path) {
        const norm = normalizePath(path);
        return runExclusive(async () => {
          const dir = await resolvePathRaw(norm);
          if (!dir) throw new BuckliteError("ERR_NOT_FOUND", `directory not found: ${norm}`);
          if (dir.kind !== "dir") throw new BuckliteError("ERR_INVALID_INPUT", `not a directory: ${norm}`);
          const rows = await rawQuery<NodeRow>(
            "SELECT id, name, kind, size, mime_type, meta_json, created_at, updated_at FROM _vfs_nodes WHERE parent_id = ? AND deleted_at IS NULL ORDER BY name ASC",
            [dir.id],
          );
          return rows.map((r) => rowToStat(r, joinChild(norm, r.name)));
        });
      },

      async mkdir(path, opts = {}) {
        if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot mkdir on read-only vault");
        const norm = normalizePath(path);
        const nowMs = Date.now();
        return runExclusive(async () => {
          await sqlite3.exec(dbHandle, "BEGIN IMMEDIATE;");
          try {
            let result: FileStat;
            if (norm === "/") {
              const root = await resolveRootRaw();
              if (!root) throw new BuckliteError("ERR_NOT_FOUND", "root missing");
              result = root;
            } else if (opts.recursive) {
              result = await ensureDirRaw(norm, nowMs);
            } else {
              const [parentPath, name] = splitParent(norm);
              const parent = await resolvePathRaw(parentPath);
              if (!parent) throw new BuckliteError("ERR_NOT_FOUND", `parent not found: ${parentPath}`);
              if (parent.kind !== "dir") throw new BuckliteError("ERR_INVALID_INPUT", `parent not a dir: ${parentPath}`);
              if (await resolveChildRaw(parent.id, parentPath, name)) {
                throw new BuckliteError("ERR_ALREADY_EXISTS", `path already exists: ${norm}`);
              }
              const id = uuidV7();
              await rawExecute(
                "INSERT INTO _vfs_nodes (id, parent_id, name, kind, size, created_at, updated_at) VALUES (?, ?, ?, 'dir', 0, ?, ?)",
                [id, parent.id, name, nowMs, nowMs],
              );
              result = { id, path: norm, name, kind: "dir", size: 0, createdAt: nowMs, updatedAt: nowMs };
            }
            await sqlite3.exec(dbHandle, "COMMIT;");
            await maybeSyncOnCommit();
            return result;
          } catch (e) {
            await sqlite3.exec(dbHandle, "ROLLBACK;");
            throw e;
          }
        });
      },

      async rename(oldPath, newPath) {
        if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot rename on read-only vault");
        const oldNorm = normalizePath(oldPath);
        const newNorm = normalizePath(newPath);
        if (oldNorm === "/" || newNorm === "/") {
          throw new BuckliteError("ERR_INVALID_INPUT", "cannot rename root '/'");
        }
        if (oldNorm === newNorm) return;
        if (newNorm.startsWith(`${oldNorm}/`)) {
          throw new BuckliteError("ERR_INVALID_INPUT", `cannot move ${oldNorm} into itself`);
        }
        const nowMs = Date.now();
        await runExclusive(async () => {
          await sqlite3.exec(dbHandle, "BEGIN IMMEDIATE;");
          try {
            const src = await resolvePathRaw(oldNorm);
            if (!src) throw new BuckliteError("ERR_NOT_FOUND", `path not found: ${oldNorm}`);
            const [dstParentPath, dstName] = splitParent(newNorm);
            const dstParent = await resolvePathRaw(dstParentPath);
            if (!dstParent) throw new BuckliteError("ERR_NOT_FOUND", `destination parent not found: ${dstParentPath}`);
            if (dstParent.kind !== "dir") throw new BuckliteError("ERR_INVALID_INPUT", `destination parent not a dir: ${dstParentPath}`);
            const existing = await resolveChildRaw(dstParent.id, dstParentPath, dstName);
            if (existing) {
              if (existing.kind === "dir") {
                throw new BuckliteError("ERR_ALREADY_EXISTS", `destination directory exists: ${newNorm}`);
              }
              await rawExecute("UPDATE _vfs_nodes SET deleted_at = ?, updated_at = ? WHERE id = ?", [
                nowMs,
                nowMs,
                existing.id,
              ]);
            }
            await rawExecute("UPDATE _vfs_nodes SET parent_id = ?, name = ?, updated_at = ? WHERE id = ?", [
              dstParent.id,
              dstName,
              nowMs,
              src.id,
            ]);
            await sqlite3.exec(dbHandle, "COMMIT;");
            await maybeSyncOnCommit();
          } catch (e) {
            await sqlite3.exec(dbHandle, "ROLLBACK;");
            throw e;
          }
        });
      },

      async unlink(path) {
        if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot unlink on read-only vault");
        const norm = normalizePath(path);
        const nowMs = Date.now();
        await runExclusive(async () => {
          const node = await resolvePathRaw(norm);
          if (!node) throw new BuckliteError("ERR_NOT_FOUND", `file not found: ${norm}`);
          if (node.kind !== "file") throw new BuckliteError("ERR_INVALID_INPUT", `cannot unlink directory: ${norm}`);
          await rawExecute("UPDATE _vfs_nodes SET deleted_at = ?, updated_at = ? WHERE id = ?", [nowMs, nowMs, node.id]);
          await maybeSyncOnCommit();
        });
      },

      async rmdir(path, opts = {}) {
        if (readOnly) throw new BuckliteError("ERR_READ_ONLY", "cannot rmdir on read-only vault");
        const norm = normalizePath(path);
        if (norm === "/") throw new BuckliteError("ERR_INVALID_INPUT", "cannot remove root '/'");
        const nowMs = Date.now();
        await runExclusive(async () => {
          const node = await resolvePathRaw(norm);
          if (!node) throw new BuckliteError("ERR_NOT_FOUND", `directory not found: ${norm}`);
          if (node.kind !== "dir") throw new BuckliteError("ERR_INVALID_INPUT", `not a directory: ${norm}`);
          if (!opts.recursive) {
            const cnt = await rawQueryOne<{ c: number }>(
              "SELECT COUNT(*) AS c FROM _vfs_nodes WHERE parent_id = ? AND deleted_at IS NULL",
              [node.id],
            );
            if ((cnt?.c ?? 0) > 0) {
              throw new BuckliteError("ERR_INVALID_INPUT", `directory is not empty: ${norm}`);
            }
            await rawExecute("UPDATE _vfs_nodes SET deleted_at = ?, updated_at = ? WHERE id = ?", [nowMs, nowMs, node.id]);
          } else {
            await rawExecute(
              `WITH RECURSIVE subtree(id) AS (
                 SELECT ?
                 UNION ALL
                 SELECT n.id FROM _vfs_nodes n INNER JOIN subtree s ON n.parent_id = s.id WHERE n.deleted_at IS NULL
               )
               UPDATE _vfs_nodes SET deleted_at = ?, updated_at = ? WHERE id IN (SELECT id FROM subtree)`,
              [node.id, nowMs, nowMs],
            );
          }
          await maybeSyncOnCommit();
        });
      },
    },

    db: {
      execute(sql, params) {
        if (readOnly) {
          return Promise.reject(new BuckliteError("ERR_READ_ONLY", "cannot execute write SQL on read-only vault"));
        }
        return runExclusive(async () => {
          const res = await rawExecute(sql, params);
          await maybeSyncOnCommit();
          return res;
        });
      },
      executeBatch(sql) {
        return runExclusive(async () => {
          await rawExecuteBatch(sql);
          await maybeSyncOnCommit();
        });
      },
      query<T = Record<string, unknown>>(sql: string, params?: SqlParam[]) {
        return runExclusive(() => rawQuery<T>(sql, params));
      },
      queryOne<T = Record<string, unknown>>(sql: string, params?: SqlParam[]) {
        return runExclusive(() => rawQueryOne<T>(sql, params));
      },
      enableMultiWriterTable(tableName) {
        if (!isMultiWriter || !modeB) {
          return Promise.reject(
            new BuckliteError(
              "ERR_INVALID_INPUT",
              "enableMultiWriterTable requires syncMode: 'multi_writer'",
            ),
          );
        }
        if (readOnly) {
          return Promise.reject(
            new BuckliteError("ERR_READ_ONLY", "cannot enable multi-writer table on read-only vault"),
          );
        }
        return runExclusive(() => modeB!.enableMultiWriterTable(tableName));
      },
      transaction<T>(fn: (tx: WasmVaultTx) => Promise<T>): Promise<T> {
        if (readOnly) {
          return Promise.reject(new BuckliteError("ERR_READ_ONLY", "cannot run write transaction on read-only vault"));
        }
        return runExclusive(async () => {
          txDepth += 1;
          await sqlite3.exec(dbHandle, "BEGIN IMMEDIATE;");
          const tx: WasmVaultTx = {
            execute: (sql, params) => rawExecute(sql, params),
            query: <R = Record<string, unknown>>(sql: string, params?: SqlParam[]) => rawQuery<R>(sql, params),
            queryOne: <R = Record<string, unknown>>(sql: string, params?: SqlParam[]) => rawQueryOne<R>(sql, params),
          };
          try {
            const res = await fn(tx);
            await sqlite3.exec(dbHandle, "COMMIT;");
            txDepth -= 1;
            await maybeSyncOnCommit();
            return res;
          } catch (e) {
            try {
              await sqlite3.exec(dbHandle, "ROLLBACK;");
            } finally {
              txDepth -= 1;
            }
            throw e;
          }
        });
      },
    },

    sync() {
      return runExclusive(async () => {
        if (isMultiWriter && modeB) {
          return modeB.sync();
        }
        const res = await vfs.sync();
        if (res.pulledTxCount > 0) {
          await reopenDb();
        }
        return res;
      });
    },

    listRestorePoints() {
      return runExclusive(async () => {
        if (isMultiWriter) {
          throw new BuckliteError(
            "ERR_INVALID_INPUT",
            "listRestorePoints is supported only in single_writer mode",
          );
        }
        return vfs.listRestorePoints();
      });
    },

    restore(target) {
      return runExclusive(async () => {
        if (isMultiWriter) {
          throw new BuckliteError(
            "ERR_INVALID_INPUT",
            "restore is supported only in single_writer mode",
          );
        }
        const res = await vfs.restore(target);
        await reopenDb();
        return res;
      });
    },

    compactAndGC(opts = {}) {
      return runExclusive(async () => {
        const compact = isMultiWriter
          ? { compacted: false, snapshotTxId: undefined, deletedSegments: 0 }
          : await vfs.compact({
              threshold: Math.max(1, opts.compactionThreshold ?? compactionThreshold),
              force: opts.forceCompaction ?? false,
              retentionWindowMs: opts.retentionWindowMs ?? 86_400_000,
            });

        // Mark phase: collect all live chunk hashes.
        const liveRows = await rawQuery<{ chunk_hash: string }>(
          `SELECT DISTINCT c.chunk_hash
           FROM _vfs_chunks c
           INNER JOIN _vfs_nodes n ON c.node_id = n.id
           WHERE n.deleted_at IS NULL`,
        );
        const liveSet = new Set(liveRows.map((r) => r.chunk_hash));

        // Sweep phase.
        const objects = await store.list("chunks/fs/");
        const nowMs = Date.now();
        const graceMs = opts.gracePeriodMs ?? 86_400_000;
        let deletedChunks = 0;
        let reclaimedBytes = 0;
        for (const obj of objects) {
          const hash = codec.parseChunkHashFromKey(obj.key);
          if (!hash || liveSet.has(hash)) continue;
          if (obj.lastModifiedMs + graceMs <= nowMs) {
            await store.delete(obj.key);
            chunkCache.delete(hash);
            knownChunks.delete(hash);
            deletedChunks += 1;
            reclaimedBytes += obj.size;
          }
        }

        const result: GcResult = {
          compacted: compact.compacted,
          snapshotTxId: compact.snapshotTxId,
          deletedSegments: compact.deletedSegments,
          scannedChunks: objects.length,
          liveChunks: liveSet.size,
          deletedChunks,
          reclaimedBytes,
        };

        if (opts.writeAuditLog) {
          await store.put(
            `gc/sweep-${nowMs}.json`,
            TEXT_ENCODER.encode(JSON.stringify(result, null, 2)),
          );
        }
        return result;
      });
    },

    close() {
      if (autoSyncTimer !== null) {
        clearInterval(autoSyncTimer);
        autoSyncTimer = null;
      }
      return runExclusive(async () => {
        if (closed) return;
        closed = true;
        await sqlite3.close(dbHandle);
      });
    },
  };

  let autoSyncTimer: ReturnType<typeof setInterval> | null = null;
  let syncInFlight = false;
  if (config.autoSyncIntervalMs && config.autoSyncIntervalMs > 0 && !readOnly) {
    autoSyncTimer = setInterval(() => {
      if (closed || syncInFlight) return;
      syncInFlight = true;
      vault
        .sync()
        .catch(() => undefined)
        .finally(() => {
          syncInFlight = false;
        });
    }, config.autoSyncIntervalMs);
    (autoSyncTimer as { unref?: () => void }).unref?.();
  }

  return vault;
}
