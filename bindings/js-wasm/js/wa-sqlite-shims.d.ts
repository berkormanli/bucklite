declare module "@journeyapps/wa-sqlite/dist/wa-sqlite-async.mjs" {
  export interface EmscriptenModule {
    HEAPU8: Uint8Array;
    UTF8ToString(ptr: number): string;
    stringToUTF8(str: string, outPtr: number, maxBytesToWrite: number): void;
  }

  export interface SQLiteFactoryOptions {
    instantiateWasm?: (
      imports: WebAssembly.Imports,
      successCallback: (instance: WebAssembly.Instance, module: WebAssembly.Module) => void,
    ) => WebAssembly.Exports | Record<string, never>;
  }

  export default function SQLiteESMFactory(options?: SQLiteFactoryOptions): Promise<EmscriptenModule>;
}

declare module "@journeyapps/wa-sqlite/src/FacadeVFS.js" {
  export class FacadeVFS {
    _module: {
      HEAPU8: Uint8Array;
      UTF8ToString(ptr: number): string;
    };
    name: string;
    constructor(name: string, module: unknown);
    hasAsyncMethod(methodName: string): boolean;
    jOpen(filename: string | null, pFile: number, flags: number, pOutFlags: DataView): number | Promise<number>;
    jDelete(filename: string, syncDir: number): number | Promise<number>;
    jAccess(filename: string, flags: number, pResOut: DataView): number | Promise<number>;
    jFullPathname(filename: string, zOut: Uint8Array): number | Promise<number>;
    jClose(pFile: number): number | Promise<number>;
    jRead(pFile: number, pData: Uint8Array, iOffset: number): number | Promise<number>;
    jWrite(pFile: number, pData: Uint8Array, iOffset: number): number | Promise<number>;
    jTruncate(pFile: number, size: number): number | Promise<number>;
    jSync(pFile: number, flags: number): number | Promise<number>;
    jFileSize(pFile: number, pSize: DataView): number | Promise<number>;
    jLock(pFile: number, lockType: number): number | Promise<number>;
    jUnlock(pFile: number, lockType: number): number | Promise<number>;
    jCheckReservedLock(pFile: number, pResOut: DataView): number | Promise<number>;
    jFileControl(pFile: number, op: number, pArg: DataView): number | Promise<number>;
    jSectorSize(pFile: number): number | Promise<number>;
    jDeviceCharacteristics(pFile: number): number | Promise<number>;
  }
}

declare module "@journeyapps/wa-sqlite/src/sqlite-api.js" {
  export type SQLiteCompatibleType = number | string | Uint8Array | null;
  export interface SQLiteAPI {
    open_v2(zFilename: string, flags?: number, zVfs?: string): Promise<number>;
    close(db: number): Promise<number>;
    exec(db: number, sql: string): Promise<void>;
    statements(db: number, sql: string): AsyncIterable<number>;
    bind_collection(stmt: number, bindings: SQLiteCompatibleType[]): number;
    step(stmt: number): Promise<number>;
    column_names(stmt: number): string[];
    column(stmt: number, iCol: number): SQLiteCompatibleType;
    changes(db: number): number;
    get_autocommit(db: number): number;
    vfs_register(vfs: unknown, makeDefault?: boolean): number;
    create_function(
      db: number,
      zFunctionName: string,
      nArg: number,
      eTextRep: number,
      pApp: number,
      xFunc: ((context: number, values: Uint32Array) => void) | null,
      xStep?: ((context: number, values: Uint32Array) => void) | null,
      xFinal?: ((context: number) => void) | null,
    ): number;
    result(context: number, value: SQLiteCompatibleType): void;
  }
  export function Factory(module: unknown): SQLiteAPI;
}

declare module "@journeyapps/wa-sqlite/src/sqlite-constants.js" {
  export const SQLITE_OK: number;
  export const SQLITE_ROW: number;
  export const SQLITE_DONE: number;
  export const SQLITE_READONLY: number;
  export const SQLITE_NOTFOUND: number;
  export const SQLITE_CANTOPEN: number;
  export const SQLITE_IOERR: number;
  export const SQLITE_IOERR_READ: number;
  export const SQLITE_IOERR_SHORT_READ: number;
  export const SQLITE_IOERR_WRITE: number;
  export const SQLITE_IOERR_TRUNCATE: number;
  export const SQLITE_OPEN_READONLY: number;
  export const SQLITE_OPEN_READWRITE: number;
  export const SQLITE_OPEN_CREATE: number;
  export const SQLITE_OPEN_MAIN_DB: number;
  export const SQLITE_OPEN_DELETEONCLOSE: number;
  export const SQLITE_ACCESS_EXISTS: number;
  export const SQLITE_ACCESS_READ: number;
  export const SQLITE_ACCESS_READWRITE: number;
  export const SQLITE_IOCAP_ATOMIC4K: number;
  export const SQLITE_IOCAP_POWERSAFE_OVERWRITE: number;
  export const SQLITE_FCNTL_HAS_MOVED: number;
  export const SQLITE_FCNTL_SIZE_HINT: number;
  export const SQLITE_FCNTL_SYNC: number;
  export const SQLITE_FCNTL_COMMIT_PHASETWO: number;
  export const SQLITE_UTF8: number;
}

declare module "../pkg/bucklite_js_wasm_bg.wasm" {
  const mod: WebAssembly.Module;
  export default mod;
}

declare module "@journeyapps/wa-sqlite/dist/wa-sqlite-async.wasm" {
  const mod: WebAssembly.Module;
  export default mod;
}
