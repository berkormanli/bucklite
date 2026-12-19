import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { initCodecFromBytes } from "./codec.js";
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

const require = createRequire(import.meta.url);
let cachedPromise: Promise<{
  codec: Awaited<ReturnType<typeof initCodecFromBytes>>;
  waSqliteBinary: Uint8Array;
}> | null = null;

async function loadModules() {
  if (!cachedPromise) {
    cachedPromise = (async () => {
      const codecWasmUrl = new URL("../pkg/bucklite_js_wasm_bg.wasm", import.meta.url);
      const sqliteWasmPath = require.resolve("@journeyapps/wa-sqlite/dist/wa-sqlite-async.wasm");
      const [codecBytes, sqliteBytes] = await Promise.all([
        readFile(codecWasmUrl),
        readFile(sqliteWasmPath),
      ]);
      const codec = await initCodecFromBytes(codecBytes);
      return {
        codec,
        waSqliteBinary: new Uint8Array(sqliteBytes),
      };
    })();
  }
  return cachedPromise;
}

export async function openWasmVault(config: WasmVaultConfig): Promise<WasmVault> {
  const modules = await loadModules();
  return openCore(config, modules);
}
