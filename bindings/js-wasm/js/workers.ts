import buckliteCodecWasm from "../pkg/bucklite_js_wasm_bg.wasm";
import waSqliteWasm from "@journeyapps/wa-sqlite/dist/wa-sqlite-async.wasm";
import { initCodecFromModule } from "./codec.js";
import { openWasmVault as openCore, type WasmVault, type WasmVaultConfig } from "./vault.js";

export { BuckliteError, type ErrorCode } from "./errors.js";
export {
  EncryptedObjectStore,
  MemoryObjectStore,
  MetricsObjectStore,
  PrefixedObjectStore,
  R2ObjectStore,
  isR2BucketLike,
  type MetricsSnapshot,
  type ObjectMeta,
  type R2BucketLike,
  type WasmObjectStore,
} from "./storage.js";
export type {
  ExecuteResult,
  FileStat,
  GcOptions,
  GcResult,
  RestorePoint,
  RestoreResult,
  RestoreTarget,
  SqlParam,
  SyncResult,
  WasmVault,
  WasmVaultConfig,
  WasmVaultTx,
  WriteOptions,
} from "./vault.js";

export async function openWasmVault(config: WasmVaultConfig): Promise<WasmVault> {
  const codec = initCodecFromModule(buckliteCodecWasm);
  return openCore(
    {
      ...config,
      hydration: config.hydration ?? "on_demand",
      maxCacheBytes: config.maxCacheBytes ?? 32 * 1024 * 1024,
    },
    {
      codec,
      waSqliteWasm,
    },
  );
}
