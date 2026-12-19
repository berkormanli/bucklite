import {
  EncryptedObjectStore,
  isR2BucketLike,
  MemoryObjectStore,
  MetricsObjectStore,
  openWasmVault,
  R2ObjectStore,
  type WasmObjectStore,
} from "@bucklite/wasm/workers";
import { BuckliteError, type Vault, type VaultConfig } from "./types.js";

export { EncryptedObjectStore, MemoryObjectStore, MetricsObjectStore, R2ObjectStore };
export {
  BuckliteError,
  type DurabilityMode,
  type EncryptionConfig,
  type ErrorCode,
  type ExecuteResult,
  type FileStat,
  type GcOptions,
  type GcResult,
  type R2BucketLike,
  type RestorePoint,
  type RestoreResult,
  type RestoreTarget,
  type SqlParam,
  type SyncResult,
  type Vault,
  type VaultConfig,
  type VaultDB,
  type VaultFS,
  type VaultTx,
  type WriteOptions,
} from "./types.js";

export async function openVault(config: VaultConfig): Promise<Vault> {
  if (typeof config.bucket === "string") {
    throw new BuckliteError(
      "ERR_INVALID_INPUT",
      "Cloudflare Workers backend requires an R2Bucket binding or WasmObjectStore instance",
    );
  }
  const bucket = isR2BucketLike(config.bucket)
    ? config.bucket
    : (config.bucket as WasmObjectStore);
  return openWasmVault({
    bucket,
    prefix: config.prefix,
    syncMode: config.syncMode,
    vfsConflictPolicy: config.vfsConflictPolicy,
    hydration: config.hydration ?? "on_demand",
    durability: config.durability,
    encryptionKey: config.encryptionKey,
    encryptionKeyId: config.encryptionKeyId,
    maxCacheBytes: config.maxCacheBytes ?? 32 * 1024 * 1024,
    readOnly: config.readOnly,
    nodeId: config.nodeId,
    fsChunkSize: config.fsChunkSize,
    dbPageSize: config.dbPageSize,
    dbBlockPages: config.dbBlockPages,
    compression: config.compression,
    compactionThreshold: config.compactionThreshold,
    autoSyncIntervalMs: config.autoSyncIntervalMs,
  });
}
