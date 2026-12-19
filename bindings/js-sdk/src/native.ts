import { createRequire } from "node:module";
import {
  BuckliteError,
  type ErrorCode,
  type FileStat,
  type SqlParam,
  type Vault,
  type VaultConfig,
  type VaultTx,
  type WriteOptions,
} from "./types.js";

const BLOB_TAG = "$bucklite_blob_b64";
const require = createRequire(import.meta.url);

interface NativeFileStat {
  id: string;
  path: string;
  name: string;
  kind: string;
  size: number;
  mimeType?: string | null;
  metaJson?: string | null;
  createdAt: number;
  updatedAt: number;
}

interface NativeReadStream {
  nextChunk(): Promise<Buffer | null>;
}

interface NativeWriteStream {
  write(data: Buffer): Promise<void>;
  finish(): Promise<NativeFileStat>;
}

interface NativeVault {
  format(): {
    specVersion: number;
    hashAlgo: string;
    fsChunkSize: number;
    dbPageSize: number;
    dbBlockPages: number;
    compression: "zstd" | "none";
    syncMode: "single_writer" | "multi_writer";
    encryption?: { algorithm: "aes256_gcm_bke1"; keyId?: string | null } | null;
  };
  sync(): Promise<{
    pushedTxCount: number;
    pulledTxCount: number;
    currentTxId: number;
    mergedPeerNodes: string[];
  }>;
  listRestorePoints(): Promise<Array<{
    txid: number;
    minTx: number;
    timestampMs: number;
    isSnapshot: boolean;
    pageCount: number;
    key: string;
  }>>;
  restore(target: { txid?: number; timestampMs?: number }): Promise<{
    restoredFromTxid: number;
    newTxid: number;
    epoch: number;
    pageCount: number;
  }>;
  compactAndGc(options?: {
    compactionThreshold?: number;
    forceCompaction?: boolean;
    retentionWindowMs?: number;
    gracePeriodMs?: number;
    writeAuditLog?: boolean;
  }): Promise<{
    compacted: boolean;
    snapshotTxId?: number | null;
    deletedSegments: number;
    scannedChunks: number;
    liveChunks: number;
    deletedChunks: number;
    reclaimedBytes: number;
  }>;
  close(): void;
  fsWriteFile(
    path: string,
    data: Buffer,
    options?: { mimeType?: string; metaJson?: string; createParents?: boolean },
  ): Promise<NativeFileStat>;
  fsReadFile(path: string): Promise<Buffer>;
  fsReadRange(path: string, offset: number, length: number): Promise<Buffer>;
  fsOpenReadStream(path: string): Promise<NativeReadStream>;
  fsOpenWriteStream(
    path: string,
    options?: { mimeType?: string; metaJson?: string; createParents?: boolean },
  ): NativeWriteStream;
  fsStat(path: string): Promise<NativeFileStat | null>;
  fsReaddir(path: string): Promise<NativeFileStat[]>;
  fsMkdir(path: string, recursive?: boolean): Promise<NativeFileStat>;
  fsRename(oldPath: string, newPath: string): Promise<void>;
  fsUnlink(path: string): Promise<void>;
  fsRmdir(path: string, recursive?: boolean): Promise<void>;
  dbExecute(sql: string, paramsJson?: string): Promise<{ rowsAffected: number; lastInsertRowid: number }>;
  dbEnableMultiWriterTable(tableName: string): Promise<void>;
  dbExecuteBatch(sql: string): Promise<void>;
  dbQuery(sql: string, paramsJson?: string): Promise<string>;
  dbQueryOne(sql: string, paramsJson?: string): Promise<string | null>;
}

interface NativeAddon {
  openNativeVault(config: Record<string, unknown>): Promise<NativeVault>;
  memoryListObjects(bucket: string, prefix: string): Promise<Array<{ key: string; size: number; etag: string; lastModifiedMs: number }>>;
  memoryGetObject(bucket: string, key: string): Promise<Buffer>;
  memoryPutObject(bucket: string, key: string, data: Buffer): Promise<void>;
  memoryBackdateObjects(bucket: string, prefix: string, tsMs: number): Promise<number>;
  memoryReset(bucket: string): void;
}

const KNOWN_CODES: ReadonlySet<string> = new Set([
  "ERR_FENCED",
  "ERR_NOT_FOUND",
  "ERR_ALREADY_EXISTS",
  "ERR_READ_ONLY",
  "ERR_CORRUPT_CHUNK",
  "ERR_UNSUPPORTED_VERSION",
  "ERR_STORAGE",
  "ERR_INVALID_INPUT",
  "ERR_SQLITE",
  "ERR_INTERNAL",
]);

function mapNativeError(err: unknown): BuckliteError {
  if (err instanceof BuckliteError) return err;
  const msg = err instanceof Error ? err.message : String(err);
  const match = msg.match(/\[(ERR_[A-Z_]+)\]\s*(.*)$/s);
  if (match && KNOWN_CODES.has(match[1])) {
    return new BuckliteError(match[1] as ErrorCode, match[2] || msg);
  }
  return new BuckliteError("ERR_INTERNAL", msg);
}

async function wrapCall<T>(fn: () => Promise<T>): Promise<T> {
  try {
    return await fn();
  } catch (err) {
    throw mapNativeError(err);
  }
}

function loadAddon(): NativeAddon {
  try {
    return require("@bucklite/native") as NativeAddon;
  } catch (err) {
    const cause = err instanceof Error ? err.message : String(err);
    throw new BuckliteError(
      "ERR_INTERNAL",
      `Failed to load native addon @bucklite/native for ${process.platform}-${process.arch}. ` +
        `Prebuilt binaries cover darwin-arm64, darwin-x64, linux-x64-gnu, linux-arm64-gnu, ` +
        `linux-x64-musl, and win32-x64-msvc. Use backend: "wasm" as a portable fallback. ` +
        `Underlying error: ${cause}`,
    );
  }
}

function toStat(raw: NativeFileStat): FileStat {
  return {
    id: raw.id,
    path: raw.path,
    name: raw.name,
    kind: raw.kind === "dir" ? "dir" : "file",
    size: raw.size,
    mimeType: raw.mimeType ?? undefined,
    meta: raw.metaJson ? (JSON.parse(raw.metaJson) as Record<string, unknown>) : undefined,
    createdAt: raw.createdAt,
    updatedAt: raw.updatedAt,
  };
}

function toNativeWriteOpts(opts?: WriteOptions) {
  if (!opts) return undefined;
  return {
    mimeType: opts.mimeType,
    metaJson: opts.meta ? JSON.stringify(opts.meta) : undefined,
    createParents: opts.createParents,
  };
}

function encodeParams(params?: SqlParam[]): string | undefined {
  if (!params || params.length === 0) return undefined;
  const encoded = params.map((p) => {
    if (p === null || p === undefined) return null;
    if (p instanceof Uint8Array) {
      return { [BLOB_TAG]: Buffer.from(p).toString("base64") };
    }
    if (typeof p === "bigint") {
      return Number(p);
    }
    return p;
  });
  return JSON.stringify(encoded);
}

function decodeRowValue(value: unknown): unknown {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    const keys = Object.keys(value);
    if (keys.length === 1 && keys[0] === BLOB_TAG) {
      const b64 = (value as Record<string, unknown>)[BLOB_TAG];
      if (typeof b64 === "string") {
        return new Uint8Array(Buffer.from(b64, "base64"));
      }
    }
  }
  return value;
}

function decodeRow<T>(row: Record<string, unknown>): T {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(row)) {
    out[k] = decodeRowValue(v);
  }
  return out as T;
}

export async function openNativeVault(config: VaultConfig): Promise<Vault> {
  if (typeof config.bucket !== "string") {
    throw new BuckliteError("ERR_INVALID_INPUT", "native backend requires a string bucket URI");
  }
  const addon = loadAddon();
  const bucketUri = config.prefix
    ? `${config.bucket.replace(/\/+$/, "")}/${config.prefix.replace(/^\/+|\/+$/g, "")}`
    : config.bucket;

  const native = await wrapCall(() =>
    addon.openNativeVault({
      bucket: bucketUri,
      endpoint: config.endpoint,
      region: config.region,
      credentials: config.credentials,
      syncMode: config.syncMode,
      vfsConflictPolicy: config.vfsConflictPolicy,
      hydration: config.hydration ?? "background",
      durability: config.durability,
      encryptionKey: config.encryptionKey,
      encryptionKeyId: config.encryptionKeyId,
      localCacheDir: config.localCacheDir,
      maxCacheBytes: config.maxCacheBytes,
      readOnly: config.readOnly,
      nodeId: config.nodeId,
      fsChunkSize: config.fsChunkSize,
      dbPageSize: config.dbPageSize,
      dbBlockPages: config.dbBlockPages,
      compression: config.compression,
      compactionThreshold: config.compactionThreshold,
      autoSyncIntervalMs: config.autoSyncIntervalMs,
    }),
  );

  const fmt = native.format();

  let txChain: Promise<unknown> = Promise.resolve();
  function runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const next = txChain.then(fn, fn);
    txChain = next.catch(() => undefined);
    return next;
  }

  return {
    format: {
      spec_version: fmt.specVersion,
      hash_algo: fmt.hashAlgo,
      fs_chunk_size: fmt.fsChunkSize,
      db_page_size: fmt.dbPageSize,
      db_block_pages: fmt.dbBlockPages,
      compression: fmt.compression,
      sync_mode: fmt.syncMode,
      ...(fmt.encryption
        ? {
            encryption: {
              algorithm: fmt.encryption.algorithm,
              ...(fmt.encryption.keyId ? { key_id: fmt.encryption.keyId } : {}),
            },
          }
        : {}),
    },
    fs: {
      async writeFile(path, data, opts) {
        const res = await wrapCall(() =>
          native.fsWriteFile(path, Buffer.from(data), toNativeWriteOpts(opts)),
        );
        return toStat(res);
      },
      async readFile(path) {
        const buf = await wrapCall(() => native.fsReadFile(path));
        return new Uint8Array(buf);
      },
      async readRange(path, offset, length) {
        const buf = await wrapCall(() => native.fsReadRange(path, offset, length));
        return new Uint8Array(buf);
      },
      async *openReadStream(path) {
        const stream = await wrapCall(() => native.fsOpenReadStream(path));
        while (true) {
          const chunk = await wrapCall(() => stream.nextChunk());
          if (chunk === null) break;
          yield new Uint8Array(chunk);
        }
      },
      openWriteStream(path, opts) {
        const stream = native.fsOpenWriteStream(path, toNativeWriteOpts(opts));
        return new WritableStream<Uint8Array>({
          async write(chunk) {
            await wrapCall(() => stream.write(Buffer.from(chunk)));
          },
          async close() {
            await wrapCall(() => stream.finish());
          },
        });
      },
      async stat(path) {
        const res = await wrapCall(() => native.fsStat(path));
        return res ? toStat(res) : null;
      },
      async readdir(path) {
        const list = await wrapCall(() => native.fsReaddir(path));
        return list.map(toStat);
      },
      async mkdir(path, opts) {
        const res = await wrapCall(() => native.fsMkdir(path, opts?.recursive));
        return toStat(res);
      },
      async rename(oldPath, newPath) {
        await wrapCall(() => native.fsRename(oldPath, newPath));
      },
      async unlink(path) {
        await wrapCall(() => native.fsUnlink(path));
      },
      async rmdir(path, opts) {
        await wrapCall(() => native.fsRmdir(path, opts?.recursive));
      },
    },
    db: {
      execute(sql, params) {
        return runExclusive(() => wrapCall(() => native.dbExecute(sql, encodeParams(params))));
      },
      executeBatch(sql) {
        return runExclusive(() => wrapCall(() => native.dbExecuteBatch(sql)));
      },
      async query<T = Record<string, unknown>>(sql: string, params?: SqlParam[]) {
        const raw = await runExclusive(() =>
          wrapCall(() => native.dbQuery(sql, encodeParams(params))),
        );
        return (JSON.parse(raw) as Array<Record<string, unknown>>).map((r) => decodeRow<T>(r));
      },
      async queryOne<T = Record<string, unknown>>(sql: string, params?: SqlParam[]) {
        const raw = await runExclusive(() =>
          wrapCall(() => native.dbQueryOne(sql, encodeParams(params))),
        );
        return raw ? decodeRow<T>(JSON.parse(raw) as Record<string, unknown>) : null;
      },
      enableMultiWriterTable(tableName) {
        return runExclusive(() => wrapCall(() => native.dbEnableMultiWriterTable(tableName)));
      },
      transaction<T>(fn: (tx: VaultTx) => Promise<T>): Promise<T> {
        return runExclusive(async () => {
          await wrapCall(() => native.dbExecuteBatch("BEGIN IMMEDIATE;"));
          const tx: VaultTx = {
            execute: (sql, params) => wrapCall(() => native.dbExecute(sql, encodeParams(params))),
            async query<R = Record<string, unknown>>(sql: string, params?: SqlParam[]) {
              const raw = await wrapCall(() => native.dbQuery(sql, encodeParams(params)));
              return (JSON.parse(raw) as Array<Record<string, unknown>>).map((r) => decodeRow<R>(r));
            },
            async queryOne<R = Record<string, unknown>>(sql: string, params?: SqlParam[]) {
              const raw = await wrapCall(() => native.dbQueryOne(sql, encodeParams(params)));
              return raw ? decodeRow<R>(JSON.parse(raw) as Record<string, unknown>) : null;
            },
          };
          try {
            const result = await fn(tx);
            await wrapCall(() => native.dbExecuteBatch("COMMIT;"));
            return result;
          } catch (err) {
            await native.dbExecuteBatch("ROLLBACK;").catch(() => undefined);
            throw err;
          }
        });
      },
    },
    sync() {
      return runExclusive(() => wrapCall(() => native.sync()));
    },
    listRestorePoints() {
      return runExclusive(() => wrapCall(() => native.listRestorePoints()));
    },
    restore(target) {
      return runExclusive(async () => {
        const res = await wrapCall(() =>
          native.restore(
            "txid" in target ? { txid: target.txid } : { timestampMs: target.timestampMs },
          ),
        );
        return {
          restoredFromTxId: res.restoredFromTxid,
          newTxId: res.newTxid,
          epoch: res.epoch,
          pageCount: res.pageCount,
        };
      });
    },
    async compactAndGC(opts) {
      const r = await runExclusive(() => wrapCall(() => native.compactAndGc(opts)));
      return {
        compacted: r.compacted,
        snapshotTxId: r.snapshotTxId ?? undefined,
        deletedSegments: r.deletedSegments,
        scannedChunks: r.scannedChunks,
        liveChunks: r.liveChunks,
        deletedChunks: r.deletedChunks,
        reclaimedBytes: r.reclaimedBytes,
      };
    },
    async close() {
      native.close();
    },
  };
}

export const nativeMemoryHelpers = {
  listObjects: (bucket: string, prefix = "") => loadAddon().memoryListObjects(bucket, prefix),
  getObject: async (bucket: string, key: string) =>
    new Uint8Array(await loadAddon().memoryGetObject(bucket, key)),
  putObject: (bucket: string, key: string, data: Uint8Array) =>
    loadAddon().memoryPutObject(bucket, key, Buffer.from(data)),
  backdateObjects: (bucket: string, prefix: string, tsMs: number) =>
    loadAddon().memoryBackdateObjects(bucket, prefix, tsMs),
  reset: (bucket: string) => loadAddon().memoryReset(bucket),
};
