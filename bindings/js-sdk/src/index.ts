import { EncryptedObjectStore, isR2BucketLike } from "@bucklite/wasm";
import { nativeMemoryHelpers, openNativeVault } from "./native.js";
import { openVault as openWasm } from "./wasm.js";
import type { Vault, VaultConfig } from "./types.js";

export {
  BuckliteError,
  type BackendMode,
  type BucketCredentials,
  type BucketFormat,
  type Compression,
  type DurabilityMode,
  type EncryptionConfig,
  type ErrorCode,
  type ExecuteResult,
  type FileStat,
  type GcOptions,
  type GcResult,
  type HydrationMode,
  type R2BucketLike,
  type RestorePoint,
  type RestoreResult,
  type RestoreTarget,
  type SqlParam,
  type SyncMode,
  type SyncResult,
  type Vault,
  type VaultConfig,
  type VaultDB,
  type VaultFS,
  type VaultTx,
  type VfsConflictPolicy,
  type WriteOptions,
} from "./types.js";

export { EncryptedObjectStore, nativeMemoryHelpers };

/**
 * Opens a Bucklite vault, automatically selecting `@bucklite/wasm` for R2Bucket
 * / WasmObjectStore targets (or when `backend: "wasm"`) and `@bucklite/native`
 * for S3 / `memory://` URIs on Node, Bun, and Deno.
 */
export async function openVault(config: VaultConfig): Promise<Vault> {
  if (
    config.backend === "wasm" ||
    typeof config.bucket !== "string" ||
    isR2BucketLike(config.bucket)
  ) {
    return openWasm(config);
  }
  return openNativeVault(config);
}
