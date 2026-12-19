import initWasm, {
  initSync,
  hash_bytes,
  encode_chunk,
  decode_chunk,
  encode_ltx,
  decode_dir_and_trailer,
  decode_ltx_block,
  validate_bucket_format,
  validate_head_manifest,
  fs_chunk_key,
  ltx_key,
  snapshot_key,
  parse_chunk_hash_from_key,
  encode_chg,
  decode_chg,
  validate_node_manifest,
  change_key,
  node_manifest_key,
  nodes_manifest_prefix,
} from "../pkg/bucklite_js_wasm.js";
import { parseError } from "./errors.js";

export interface TypedCellDto {
  t: "null" | "bool" | "int" | "float" | "text" | "bytes";
  v: boolean | number | string | null;
}

export interface ChangeOpDto {
  table: string;
  pk: TypedCellDto[];
  col: string;
  val: TypedCellDto;
  hlc: string;
  tombstone?: boolean;
}

export interface ChangeBatchDto {
  node_id: string;
  seq: number;
  hlc_min: string;
  hlc_max: string;
  ops: ChangeOpDto[];
}

export interface ChangeRefDto {
  seq: number;
  key: string;
}

export interface NodeManifestDto {
  node_id: string;
  latest_seq: number;
  hlc_max: string;
  updated_at: number;
  changes: ChangeRefDto[];
}

export interface CodecBindings {
  hashBytes(raw: Uint8Array): string;
  encodeChunk(raw: Uint8Array, compression: "zstd" | "none"): { hash: string; bytes: Uint8Array };
  decodeChunk(encoded: Uint8Array, expectedHash?: string): Uint8Array;
  encodeLtx(
    meta: EncodeLtxMeta,
    pageNums: Uint32Array,
    pagesFlat: Uint8Array,
  ): {
    bytes: Uint8Array;
    dirOffset: number;
    dirLen: number;
    dirCrc32: number;
    directory: PageDirectoryDto;
  };
  decodeDirAndTrailer(slice: Uint8Array, expectedDirLen?: number): PageDirectoryDto;
  decodeLtxBlock(
    blockBytes: Uint8Array,
    compLen: number,
    rawLen: number,
    zstdBlocks: boolean,
  ): Uint8Array;
  validateBucketFormat(json: string): BucketFormatDto;
  validateHeadManifest(json: string): HeadManifestDto;
  validateNodeManifest(json: string): NodeManifestDto;
  encodeChg(batch: ChangeBatchDto, compression: "zstd" | "none"): Uint8Array;
  decodeChg(encoded: Uint8Array): ChangeBatchDto;
  fsChunkKey(prefix: string, hash: string): string;
  ltxKey(prefix: string, epoch: number, minTx: number, maxTx: number): string;
  snapshotKey(prefix: string, txid: number): string;
  changeKey(prefix: string, nodeId: string, hlcMaxMs: number, seq: number): string;
  nodeManifestKey(prefix: string, nodeId: string): string;
  nodesManifestPrefix(prefix: string): string;
  parseChunkHashFromKey(key: string): string | undefined;
}

export interface EncodeLtxMeta {
  is_snapshot: boolean;
  page_size: number;
  page_count: number;
  block_pages: number;
  min_tx: number;
  max_tx: number;
  timestamp_ms: number;
  compression: "zstd" | "none";
}

export interface BlockEntryDto {
  file_offset: number;
  comp_len: number;
  raw_len: number;
  first_page: number;
  page_cnt: number;
}

export interface PageEntryDto {
  page_num: number;
  block_idx: number;
  offset_in_block: number;
}

export interface PageDirectoryDto {
  blocks: BlockEntryDto[];
  pages: PageEntryDto[];
}

export interface BucketFormatDto {
  spec_version: number;
  hash_algo: string;
  fs_chunk_size: number;
  db_page_size: number;
  db_block_pages: number;
  compression: "zstd" | "none";
  sync_mode: "single_writer" | "multi_writer";
}

export interface SnapshotRefDto {
  txid: number;
  key: string;
  dir_offset: number;
  dir_len: number;
}

export interface SegmentRefDto {
  min_tx: number;
  max_tx: number;
  key: string;
  dir_offset: number;
  dir_len: number;
}

export interface HeadManifestDto {
  spec_version: number;
  epoch: number;
  txid: number;
  page_size: number;
  page_count: number;
  writer_id: string;
  updated_at: number;
  snapshot?: SnapshotRefDto;
  segments: SegmentRefDto[];
}

let initialized = false;

function buildBindings(): CodecBindings {
  return {
    hashBytes(raw) {
      return hash_bytes(raw);
    },
    encodeChunk(raw, compression) {
      try {
        const res = encode_chunk(raw, compression);
        const hash = res.hash;
        const bytes = res.bytes;
        res.free();
        return { hash, bytes };
      } catch (e) {
        throw parseError(e);
      }
    },
    decodeChunk(encoded, expectedHash) {
      try {
        return decode_chunk(encoded, expectedHash ?? null);
      } catch (e) {
        throw parseError(e, "ERR_CORRUPT_CHUNK");
      }
    },
    encodeLtx(meta, pageNums, pagesFlat) {
      try {
        const res = encode_ltx(JSON.stringify(meta), pageNums, pagesFlat);
        const out = {
          bytes: res.bytes,
          dirOffset: res.dir_offset,
          dirLen: res.dir_len,
          dirCrc32: res.dir_crc32,
          directory: JSON.parse(res.directory_json) as PageDirectoryDto,
        };
        res.free();
        return out;
      } catch (e) {
        throw parseError(e);
      }
    },
    decodeDirAndTrailer(slice, expectedDirLen) {
      try {
        const json = decode_dir_and_trailer(slice, expectedDirLen ?? null);
        return JSON.parse(json) as PageDirectoryDto;
      } catch (e) {
        throw parseError(e, "ERR_CORRUPT_CHUNK");
      }
    },
    decodeLtxBlock(blockBytes, compLen, rawLen, zstdBlocks) {
      try {
        return decode_ltx_block(blockBytes, compLen, rawLen, zstdBlocks);
      } catch (e) {
        throw parseError(e, "ERR_CORRUPT_CHUNK");
      }
    },
    validateBucketFormat(json) {
      try {
        return JSON.parse(validate_bucket_format(json)) as BucketFormatDto;
      } catch (e) {
        throw parseError(e);
      }
    },
    validateHeadManifest(json) {
      try {
        return JSON.parse(validate_head_manifest(json)) as HeadManifestDto;
      } catch (e) {
        throw parseError(e);
      }
    },
    validateNodeManifest(json) {
      try {
        return JSON.parse(validate_node_manifest(json)) as NodeManifestDto;
      } catch (e) {
        throw parseError(e);
      }
    },
    encodeChg(batch, compression) {
      try {
        return encode_chg(JSON.stringify(batch), compression);
      } catch (e) {
        throw parseError(e);
      }
    },
    decodeChg(encoded) {
      try {
        return JSON.parse(decode_chg(encoded)) as ChangeBatchDto;
      } catch (e) {
        throw parseError(e, "ERR_CORRUPT_CHUNK");
      }
    },
    fsChunkKey(prefix, hash) {
      try {
        return fs_chunk_key(prefix, hash);
      } catch (e) {
        throw parseError(e, "ERR_INVALID_INPUT");
      }
    },
    ltxKey(prefix, epoch, minTx, maxTx) {
      return ltx_key(prefix, epoch, minTx, maxTx);
    },
    snapshotKey(prefix, txid) {
      return snapshot_key(prefix, txid);
    },
    changeKey(prefix, nodeId, hlcMaxMs, seq) {
      try {
        return change_key(prefix, nodeId, hlcMaxMs, seq);
      } catch (e) {
        throw parseError(e, "ERR_INVALID_INPUT");
      }
    },
    nodeManifestKey(prefix, nodeId) {
      try {
        return node_manifest_key(prefix, nodeId);
      } catch (e) {
        throw parseError(e, "ERR_INVALID_INPUT");
      }
    },
    nodesManifestPrefix(prefix) {
      return nodes_manifest_prefix(prefix);
    },
    parseChunkHashFromKey(key) {
      return parse_chunk_hash_from_key(key) ?? undefined;
    },
  };
}

/**
 * Initializes the Rust WASM codec synchronously from a pre-compiled `WebAssembly.Module`
 * (Cloudflare Workers compatible — zero `WebAssembly.compile` calls).
 */
export function initCodecFromModule(module: WebAssembly.Module): CodecBindings {
  if (!initialized) {
    initSync({ module });
    initialized = true;
  }
  return buildBindings();
}

/**
 * Initializes the Rust WASM codec from raw `.wasm` bytes (Node / Bun / Deno).
 */
export async function initCodecFromBytes(bytes: Uint8Array | ArrayBuffer): Promise<CodecBindings> {
  if (!initialized) {
    await initWasm({ module_or_path: bytes });
    initialized = true;
  }
  return buildBindings();
}
