import { FacadeVFS } from "@journeyapps/wa-sqlite/src/FacadeVFS.js";
import * as SQLITE from "@journeyapps/wa-sqlite/src/sqlite-constants.js";
import type {
  BlockEntryDto,
  BucketFormatDto,
  CodecBindings,
  HeadManifestDto,
  PageDirectoryDto,
} from "./codec.js";
import { BuckliteError } from "./errors.js";
import { ByteLruCache } from "./lru.js";
import type { WasmObjectStore } from "./storage.js";

const LTX_TRAILER_LEN = 20;
const HEAD_MANIFEST_KEY = "manifests/head.json";
const TEXT_DECODER = new TextDecoder();
const TEXT_ENCODER = new TextEncoder();

interface SegmentSource {
  key: string;
  zstdBlocks: boolean;
  directory: PageDirectoryDto;
  blockPages: Array<Array<{ page_num: number; offset_in_block: number }>>;
}

interface PageLocation {
  sourceIdx: number;
  blockIdx: number;
  offsetInBlock: number;
}

interface OpenFile {
  kind: "main" | "sidecar" | "anonymous";
  name: string;
  deleteOnClose: boolean;
  anonData?: Uint8Array;
}

export interface SyncOutcome {
  pushedTxCount: number;
  pulledTxCount: number;
  currentTxId: number;
}

export interface CompactOutcome {
  compacted: boolean;
  snapshotTxId?: number;
  deletedSegments: number;
}

function buildSegmentSource(key: string, zstdBlocks: boolean, directory: PageDirectoryDto): SegmentSource {
  const blockPages: Array<Array<{ page_num: number; offset_in_block: number }>> =
    directory.blocks.map(() => []);
  for (const pe of directory.pages) {
    const bucket = blockPages[pe.block_idx];
    if (bucket) {
      bucket.push({ page_num: pe.page_num, offset_in_block: pe.offset_in_block });
    }
  }
  return { key, zstdBlocks, directory, blockPages };
}

function applySource(
  sourceIdx: number,
  src: SegmentSource,
  pageMap: Map<number, PageLocation>,
): void {
  for (const pe of src.directory.pages) {
    pageMap.set(pe.page_num, {
      sourceIdx,
      blockIdx: pe.block_idx,
      offsetInBlock: pe.offset_in_block,
    });
  }
}

export class BuckliteWaSqliteVfs extends FacadeVFS {
  private readonly openFiles = new Map<number, OpenFile>();
  private readonly sidecars = new Map<string, Uint8Array>();
  private readonly ramCache: ByteLruCache<number, Uint8Array>;
  private readonly dirtyPages = new Map<number, Uint8Array>();
  private readonly hydratedBlocks = new Set<string>();
  private sources: SegmentSource[] = [];
  private pageMap = new Map<number, PageLocation>();
  private manifest: HeadManifestDto | null = null;
  private manifestEtag: string | null = null;
  private dbPageCount = 0;

  constructor(
    vfsName: string,
    module: unknown,
    readonly mainDbPath: string,
    private readonly store: WasmObjectStore,
    private readonly codec: CodecBindings,
    private readonly format: BucketFormatDto,
    readonly readOnly: boolean,
    private readonly writerId: string,
    maxCacheBytes: number,
  ) {
    super(vfsName, module);
    this.ramCache = new ByteLruCache(maxCacheBytes);
  }

  get dbFileSize(): number {
    return this.dbPageCount * this.format.db_page_size;
  }

  get currentTxId(): number {
    return this.manifest?.txid ?? 0;
  }

  get hasDirtyPages(): boolean {
    return this.dirtyPages.size > 0;
  }

  private blockKey(sourceIdx: number, blockIdx: number): string {
    return `${sourceIdx}:${blockIdx}`;
  }

  private async fetchDirectory(key: string, dirOffset: number, dirLen: number): Promise<PageDirectoryDto> {
    const slice = await this.store.getRange(key, dirOffset, dirOffset + dirLen + LTX_TRAILER_LEN);
    return this.codec.decodeDirAndTrailer(slice, dirLen);
  }

  async bootstrap(): Promise<void> {
    let manifest: HeadManifestDto;
    let etag: string;
    try {
      const out = await this.store.get(HEAD_MANIFEST_KEY);
      manifest = this.codec.validateHeadManifest(TEXT_DECODER.decode(out.data));
      etag = out.meta.etag;
    } catch (e) {
      if (e instanceof BuckliteError && e.code === "ERR_NOT_FOUND") {
        return;
      }
      throw e;
    }

    if (manifest.page_size !== this.format.db_page_size) {
      throw new BuckliteError(
        "ERR_INVALID_INPUT",
        `head.json page_size ${manifest.page_size} does not match format.json db_page_size ${this.format.db_page_size}`,
      );
    }

    const zstdBlocks = this.format.compression === "zstd";
    const sources: SegmentSource[] = [];
    const pageMap = new Map<number, PageLocation>();

    if (manifest.snapshot) {
      const dir = await this.fetchDirectory(
        manifest.snapshot.key,
        manifest.snapshot.dir_offset,
        manifest.snapshot.dir_len,
      );
      const src = buildSegmentSource(manifest.snapshot.key, zstdBlocks, dir);
      applySource(sources.length, src, pageMap);
      sources.push(src);
    }

    for (const seg of manifest.segments) {
      const dir = await this.fetchDirectory(seg.key, seg.dir_offset, seg.dir_len);
      const src = buildSegmentSource(seg.key, zstdBlocks, dir);
      applySource(sources.length, src, pageMap);
      sources.push(src);
    }

    this.manifest = manifest;
    this.manifestEtag = etag;
    this.sources = sources;
    this.pageMap = pageMap;
    this.dbPageCount = manifest.page_count;
    this.hydratedBlocks.clear();
    this.ramCache.clear();
  }

  private async readPage(pageNum: number): Promise<Uint8Array> {
    const dirty = this.dirtyPages.get(pageNum);
    if (dirty) return dirty;

    const cached = this.ramCache.get(pageNum);
    if (cached) return cached;

    const loc = this.pageMap.get(pageNum);
    if (!loc) {
      return new Uint8Array(this.format.db_page_size);
    }

    const src = this.sources[loc.sourceIdx];
    const blockEntry: BlockEntryDto = src.directory.blocks[loc.blockIdx];
    const siblings = src.blockPages[loc.blockIdx];
    const segKey = src.key;
    const zstdBlocks = src.zstdBlocks;

    const compressed = await this.store.getRange(
      segKey,
      blockEntry.file_offset,
      blockEntry.file_offset + blockEntry.comp_len,
    );
    const rawBlock = this.codec.decodeLtxBlock(
      compressed,
      blockEntry.comp_len,
      blockEntry.raw_len,
      zstdBlocks,
    );

    const pageSize = this.format.db_page_size;
    let targetPage: Uint8Array | undefined;

    for (const sib of siblings) {
      const pBytes = rawBlock.slice(sib.offset_in_block, sib.offset_in_block + pageSize);
      if (sib.page_num === pageNum) {
        targetPage = pBytes;
      }
      const winner = this.pageMap.get(sib.page_num);
      if (
        winner &&
        winner.sourceIdx === loc.sourceIdx &&
        winner.blockIdx === loc.blockIdx &&
        winner.offsetInBlock === sib.offset_in_block &&
        !this.dirtyPages.has(sib.page_num)
      ) {
        this.ramCache.set(sib.page_num, pBytes, pBytes.byteLength);
      }
    }

    if (this.sources[loc.sourceIdx]?.key === segKey) {
      this.hydratedBlocks.add(this.blockKey(loc.sourceIdx, loc.blockIdx));
    }

    if (!targetPage) {
      throw new BuckliteError(
        "ERR_CORRUPT_CHUNK",
        `page ${pageNum} missing from block ${loc.blockIdx} in ${segKey}`,
      );
    }
    return targetPage;
  }

  async hydrateAll(): Promise<void> {
    const live = new Set<string>();
    for (const loc of this.pageMap.values()) {
      live.add(this.blockKey(loc.sourceIdx, loc.blockIdx));
    }
    for (const key of live) {
      if (this.hydratedBlocks.has(key)) continue;
      const [sStr, bStr] = key.split(":");
      const sourceIdx = Number(sStr);
      const blockIdx = Number(bStr);
      const src = this.sources[sourceIdx];
      if (!src) continue;
      const first = src.blockPages[blockIdx]?.[0];
      if (first) {
        await this.readPage(first.page_num);
      }
    }
  }

  async sync(): Promise<SyncOutcome> {
    if (this.dirtyPages.size > 0) {
      if (this.readOnly) {
        throw new BuckliteError("ERR_READ_ONLY", "cannot push dirty pages from a read-only vault");
      }
      const prevTx = this.manifest?.txid ?? 0;
      const epoch = this.manifest?.epoch ?? 1;
      const newTx = prevTx + 1;
      const nowMs = Date.now();
      const pageSize = this.format.db_page_size;

      const sortedNums = Array.from(this.dirtyPages.keys()).sort((a, b) => a - b);
      const pageNums = new Uint32Array(sortedNums);
      const pagesFlat = new Uint8Array(sortedNums.length * pageSize);
      for (let i = 0; i < sortedNums.length; i += 1) {
        pagesFlat.set(this.dirtyPages.get(sortedNums[i])!, i * pageSize);
      }

      const encoded = this.codec.encodeLtx(
        {
          is_snapshot: false,
          page_size: pageSize,
          page_count: this.dbPageCount,
          block_pages: this.format.db_block_pages,
          min_tx: newTx,
          max_tx: newTx,
          timestamp_ms: nowMs,
          compression: this.format.compression,
        },
        pageNums,
        pagesFlat,
      );

      const segKey = this.codec.ltxKey("", epoch, newTx, newTx);
      try {
        await this.store.putIfNotExists(segKey, encoded.bytes);
      } catch (e) {
        if (e instanceof BuckliteError && e.code === "ERR_ALREADY_EXISTS") {
          throw new BuckliteError("ERR_FENCED", `LTX segment ${segKey} already exists; writer is fenced`);
        }
        throw e;
      }

      const segments = [...(this.manifest?.segments ?? [])];
      segments.push({
        min_tx: newTx,
        max_tx: newTx,
        key: segKey,
        dir_offset: encoded.dirOffset,
        dir_len: encoded.dirLen,
      });

      const newManifest: HeadManifestDto = {
        spec_version: 1,
        epoch,
        txid: newTx,
        page_size: pageSize,
        page_count: this.dbPageCount,
        writer_id: this.writerId,
        updated_at: nowMs,
        snapshot: this.manifest?.snapshot,
        segments,
      };
      const manifestBytes = TEXT_ENCODER.encode(JSON.stringify(newManifest, null, 2));

      let newEtag: string;
      if (this.manifestEtag !== null) {
        const meta = await this.store.putIfMatch(HEAD_MANIFEST_KEY, manifestBytes, this.manifestEtag);
        newEtag = meta.etag;
      } else {
        try {
          const meta = await this.store.putIfNotExists(HEAD_MANIFEST_KEY, manifestBytes);
          newEtag = meta.etag;
        } catch (e) {
          if (e instanceof BuckliteError && e.code === "ERR_ALREADY_EXISTS") {
            throw new BuckliteError("ERR_FENCED", "manifests/head.json already created by another writer");
          }
          throw e;
        }
      }

      const srcIdx = this.sources.length;
      const src = buildSegmentSource(segKey, this.format.compression === "zstd", encoded.directory);
      applySource(srcIdx, src, this.pageMap);
      this.sources.push(src);
      for (let b = 0; b < src.directory.blocks.length; b += 1) {
        this.hydratedBlocks.add(this.blockKey(srcIdx, b));
      }
      for (const pnum of sortedNums) {
        const data = this.dirtyPages.get(pnum)!;
        this.ramCache.set(pnum, data, data.byteLength);
      }
      this.dirtyPages.clear();
      this.manifest = newManifest;
      this.manifestEtag = newEtag;

      return { pushedTxCount: 1, pulledTxCount: 0, currentTxId: newTx };
    }

    // Pull path.
    const localTx = this.manifest?.txid ?? 0;
    let remoteManifest: HeadManifestDto;
    let remoteEtag: string;
    try {
      if (this.manifestEtag !== null) {
        const cond = await this.store.getIfNoneMatch(HEAD_MANIFEST_KEY, this.manifestEtag);
        if (cond.status === "not_modified") {
          return { pushedTxCount: 0, pulledTxCount: 0, currentTxId: localTx };
        }
        remoteManifest = this.codec.validateHeadManifest(TEXT_DECODER.decode(cond.output.data));
        remoteEtag = cond.output.meta.etag;
      } else {
        const out = await this.store.get(HEAD_MANIFEST_KEY);
        remoteManifest = this.codec.validateHeadManifest(TEXT_DECODER.decode(out.data));
        remoteEtag = out.meta.etag;
      }
    } catch (e) {
      if (e instanceof BuckliteError && e.code === "ERR_NOT_FOUND") {
        return { pushedTxCount: 0, pulledTxCount: 0, currentTxId: localTx };
      }
      throw e;
    }

    if (remoteManifest.txid <= localTx) {
      if (remoteManifest.snapshot?.key !== this.manifest?.snapshot?.key) {
        await this.bootstrap();
      }
      return { pushedTxCount: 0, pulledTxCount: 0, currentTxId: localTx };
    }

    const pulledTxCount = remoteManifest.txid - localTx;
    const localSnapKey = this.manifest?.snapshot?.key;
    const localSegCount = this.manifest?.segments.length ?? 0;

    if (
      remoteManifest.snapshot?.key !== localSnapKey ||
      remoteManifest.segments.length < localSegCount
    ) {
      await this.bootstrap();
      return { pushedTxCount: 0, pulledTxCount, currentTxId: remoteManifest.txid };
    }

    const zstdBlocks = this.format.compression === "zstd";
    for (const seg of remoteManifest.segments.slice(localSegCount)) {
      const dir = await this.fetchDirectory(seg.key, seg.dir_offset, seg.dir_len);
      const src = buildSegmentSource(seg.key, zstdBlocks, dir);
      const srcIdx = this.sources.length;
      for (const pe of dir.pages) {
        this.ramCache.delete(pe.page_num);
      }
      applySource(srcIdx, src, this.pageMap);
      this.sources.push(src);
    }

    this.dbPageCount = remoteManifest.page_count;
    this.manifest = remoteManifest;
    this.manifestEtag = remoteEtag;

    return { pushedTxCount: 0, pulledTxCount, currentTxId: remoteManifest.txid };
  }

  async compact(options: {
    threshold: number;
    force: boolean;
    retentionWindowMs: number;
  }): Promise<CompactOutcome> {
    if (this.readOnly) {
      throw new BuckliteError("ERR_READ_ONLY", "cannot compact a read-only vault");
    }
    if (this.dirtyPages.size > 0) {
      throw new BuckliteError("ERR_INVALID_INPUT", "call sync() before compacting");
    }
    if (!this.manifest || !this.manifestEtag || this.manifest.txid === 0) {
      return { compacted: false, deletedSegments: 0 };
    }
    if (!options.force && this.manifest.segments.length < options.threshold) {
      return {
        compacted: false,
        snapshotTxId: this.manifest.snapshot?.txid,
        deletedSegments: 0,
      };
    }

    if (this.manifest.segments.length === 0 && this.manifest.snapshot) {
      const deleted = await this.sweepExpiredDbObjects(this.manifest, options.retentionWindowMs);
      return {
        compacted: false,
        snapshotTxId: this.manifest.snapshot.txid,
        deletedSegments: deleted,
      };
    }

    await this.hydrateAll();
    const pageSize = this.format.db_page_size;
    const count = this.manifest.page_count;
    const pageNums = new Uint32Array(count);
    const pagesFlat = new Uint8Array(count * pageSize);
    for (let p = 1; p <= count; p += 1) {
      pageNums[p - 1] = p;
      const bytes = await this.readPage(p);
      pagesFlat.set(bytes, (p - 1) * pageSize);
    }

    const nowMs = Date.now();
    const snapKey = this.codec.snapshotKey("", this.manifest.txid);
    const encoded = this.codec.encodeLtx(
      {
        is_snapshot: true,
        page_size: pageSize,
        page_count: count,
        block_pages: this.format.db_block_pages,
        min_tx: 1,
        max_tx: this.manifest.txid,
        timestamp_ms: nowMs,
        compression: this.format.compression,
      },
      pageNums,
      pagesFlat,
    );

    try {
      await this.store.putIfNotExists(snapKey, encoded.bytes);
    } catch (e) {
      if (!(e instanceof BuckliteError && e.code === "ERR_ALREADY_EXISTS")) {
        throw e;
      }
    }

    const newManifest: HeadManifestDto = {
      spec_version: 1,
      epoch: this.manifest.epoch,
      txid: this.manifest.txid,
      page_size: this.manifest.page_size,
      page_count: this.manifest.page_count,
      writer_id: this.writerId,
      updated_at: nowMs,
      snapshot: {
        txid: this.manifest.txid,
        key: snapKey,
        dir_offset: encoded.dirOffset,
        dir_len: encoded.dirLen,
      },
      segments: [],
    };

    const putMeta = await this.store.putIfMatch(
      HEAD_MANIFEST_KEY,
      TEXT_ENCODER.encode(JSON.stringify(newManifest, null, 2)),
      this.manifestEtag,
    );

    const src = buildSegmentSource(snapKey, this.format.compression === "zstd", encoded.directory);
    const newPageMap = new Map<number, PageLocation>();
    applySource(0, src, newPageMap);
    this.sources = [src];
    this.pageMap = newPageMap;
    this.hydratedBlocks.clear();
    for (let b = 0; b < src.directory.blocks.length; b += 1) {
      this.hydratedBlocks.add(this.blockKey(0, b));
    }
    this.manifest = newManifest;
    this.manifestEtag = putMeta.etag;

    const deletedSegments = await this.sweepExpiredDbObjects(newManifest, options.retentionWindowMs);
    return { compacted: true, snapshotTxId: newManifest.txid, deletedSegments };
  }

  private async sweepExpiredDbObjects(
    active: HeadManifestDto,
    retentionWindowMs: number,
  ): Promise<number> {
    const keep = new Set<string>();
    if (active.snapshot) keep.add(active.snapshot.key);
    for (const seg of active.segments) keep.add(seg.key);
    const nowMs = Date.now();
    let deleted = 0;
    for (const prefix of ["db/snapshots/", "db/ltx/"]) {
      const items = await this.store.list(prefix);
      for (const item of items) {
        if (keep.has(item.key)) continue;
        if (item.lastModifiedMs + retentionWindowMs <= nowMs) {
          await this.store.delete(item.key);
          deleted += 1;
        }
      }
    }
    return deleted;
  }

  // --- FacadeVFS callbacks ---

  override jOpen(filename: string | null, pFile: number, flags: number, pOutFlags: DataView): number {
    const isMain = (flags & SQLITE.SQLITE_OPEN_MAIN_DB) !== 0;
    const deleteOnClose = (flags & SQLITE.SQLITE_OPEN_DELETEONCLOSE) !== 0;

    if (!filename) {
      this.openFiles.set(pFile, {
        kind: "anonymous",
        name: "",
        deleteOnClose,
        anonData: new Uint8Array(0),
      });
      return SQLITE.SQLITE_OK;
    }

    if (isMain && filename === this.mainDbPath) {
      pOutFlags.setInt32(0, this.readOnly ? SQLITE.SQLITE_OPEN_READONLY : flags, true);
      this.openFiles.set(pFile, { kind: "main", name: filename, deleteOnClose: false });
      return SQLITE.SQLITE_OK;
    }

    if (!this.sidecars.has(filename)) {
      this.sidecars.set(filename, new Uint8Array(0));
    }
    this.openFiles.set(pFile, { kind: "sidecar", name: filename, deleteOnClose });
    return SQLITE.SQLITE_OK;
  }

  override jClose(pFile: number): number {
    const file = this.openFiles.get(pFile);
    this.openFiles.delete(pFile);
    if (file && file.kind === "sidecar" && file.deleteOnClose) {
      this.sidecars.delete(file.name);
    }
    return SQLITE.SQLITE_OK;
  }

  override jDelete(filename: string): number {
    this.sidecars.delete(filename);
    return SQLITE.SQLITE_OK;
  }

  override jAccess(filename: string, flags: number, pResOut: DataView): number {
    const exists = filename === this.mainDbPath || this.sidecars.has(filename);
    const writable = filename === this.mainDbPath ? !this.readOnly : true;
    let res = 0;
    if (flags === SQLITE.SQLITE_ACCESS_EXISTS || flags === SQLITE.SQLITE_ACCESS_READ) {
      res = exists ? 1 : 0;
    } else if (flags === SQLITE.SQLITE_ACCESS_READWRITE) {
      res = exists && writable ? 1 : 0;
    }
    pResOut.setInt32(0, res, true);
    return SQLITE.SQLITE_OK;
  }

  override async jRead(pFile: number, pData: Uint8Array, iOffset: number): Promise<number> {
    const file = this.openFiles.get(pFile);
    if (!file) return SQLITE.SQLITE_IOERR_READ;

    if (file.kind !== "main") {
      const src = file.kind === "anonymous" ? (file.anonData ?? new Uint8Array(0)) : (this.sidecars.get(file.name) ?? new Uint8Array(0));
      if (iOffset >= src.byteLength) {
        pData.fill(0);
        return SQLITE.SQLITE_IOERR_SHORT_READ;
      }
      const avail = Math.min(src.byteLength - iOffset, pData.byteLength);
      pData.set(src.subarray(iOffset, iOffset + avail), 0);
      if (avail < pData.byteLength) {
        pData.fill(0, avail);
        return SQLITE.SQLITE_IOERR_SHORT_READ;
      }
      return SQLITE.SQLITE_OK;
    }

    const totalSize = this.dbFileSize;
    if (iOffset >= totalSize) {
      pData.fill(0);
      return SQLITE.SQLITE_IOERR_SHORT_READ;
    }

    const avail = Math.min(totalSize - iOffset, pData.byteLength);
    const out = new Uint8Array(pData.byteLength);
    const pageSize = this.format.db_page_size;

    let written = 0;
    while (written < avail) {
      const curOff = iOffset + written;
      const pageNum = Math.floor(curOff / pageSize) + 1;
      const inPage = curOff % pageSize;
      const copyLen = Math.min(pageSize - inPage, avail - written);
      const pageBytes = await this.readPage(pageNum);
      out.set(pageBytes.subarray(inPage, inPage + copyLen), written);
      written += copyLen;
    }

    // Write back into the WASM Uint8ArrayProxy only after all awaits finish.
    pData.set(out, 0);
    return avail < pData.byteLength ? SQLITE.SQLITE_IOERR_SHORT_READ : SQLITE.SQLITE_OK;
  }

  override async jWrite(pFile: number, pData: Uint8Array, iOffset: number): Promise<number> {
    const file = this.openFiles.get(pFile);
    if (!file) return SQLITE.SQLITE_IOERR_WRITE;

    // Copy out of WASM memory before any await.
    const incoming = pData.slice();

    if (file.kind !== "main") {
      const current = file.kind === "anonymous" ? (file.anonData ?? new Uint8Array(0)) : (this.sidecars.get(file.name) ?? new Uint8Array(0));
      const end = iOffset + incoming.byteLength;
      const next = end > current.byteLength ? new Uint8Array(end) : current.slice();
      if (end > current.byteLength) {
        next.set(current, 0);
      }
      next.set(incoming, iOffset);
      if (file.kind === "anonymous") {
        file.anonData = next;
      } else {
        this.sidecars.set(file.name, next);
      }
      return SQLITE.SQLITE_OK;
    }

    if (this.readOnly) {
      return SQLITE.SQLITE_READONLY;
    }

    const pageSize = this.format.db_page_size;
    let written = 0;
    while (written < incoming.byteLength) {
      const curOff = iOffset + written;
      const pageNum = Math.floor(curOff / pageSize) + 1;
      const inPage = curOff % pageSize;
      const copyLen = Math.min(pageSize - inPage, incoming.byteLength - written);

      let page: Uint8Array;
      if (copyLen === pageSize) {
        page = new Uint8Array(pageSize);
      } else {
        page = (await this.readPage(pageNum)).slice();
      }
      page.set(incoming.subarray(written, written + copyLen), inPage);

      this.dirtyPages.set(pageNum, page);
      this.ramCache.set(pageNum, page, page.byteLength);
      if (pageNum > this.dbPageCount) {
        this.dbPageCount = pageNum;
      }
      written += copyLen;
    }

    return SQLITE.SQLITE_OK;
  }

  override jTruncate(pFile: number, size: number): number {
    const file = this.openFiles.get(pFile);
    if (!file) return SQLITE.SQLITE_IOERR_TRUNCATE;

    if (file.kind !== "main") {
      if (file.kind === "anonymous" && file.anonData) {
        file.anonData = file.anonData.slice(0, size);
      } else if (file.kind === "sidecar") {
        const buf = this.sidecars.get(file.name);
        if (buf && size < buf.byteLength) {
          this.sidecars.set(file.name, buf.slice(0, size));
        }
      }
      return SQLITE.SQLITE_OK;
    }

    if (this.readOnly) return SQLITE.SQLITE_READONLY;
    const newPageCount = Math.ceil(size / this.format.db_page_size);
    this.dbPageCount = newPageCount;
    for (const pnum of this.dirtyPages.keys()) {
      if (pnum > newPageCount) {
        this.dirtyPages.delete(pnum);
      }
    }
    return SQLITE.SQLITE_OK;
  }

  override jSync(): number {
    return SQLITE.SQLITE_OK;
  }

  override jFileSize(pFile: number, pSize: DataView): number {
    const file = this.openFiles.get(pFile);
    if (!file) return SQLITE.SQLITE_IOERR;
    let size = 0;
    if (file.kind === "main") {
      size = this.dbFileSize;
    } else if (file.kind === "anonymous") {
      size = file.anonData?.byteLength ?? 0;
    } else {
      size = this.sidecars.get(file.name)?.byteLength ?? 0;
    }
    pSize.setBigInt64(0, BigInt(size), true);
    return SQLITE.SQLITE_OK;
  }

  override jLock(): number {
    return SQLITE.SQLITE_OK;
  }

  override jUnlock(): number {
    return SQLITE.SQLITE_OK;
  }

  override jCheckReservedLock(_pFile: number, pResOut: DataView): number {
    pResOut.setInt32(0, 0, true);
    return SQLITE.SQLITE_OK;
  }

  override jFileControl(_pFile: number, op: number, pArg: DataView): number {
    if (op === SQLITE.SQLITE_FCNTL_HAS_MOVED) {
      pArg.setInt32(0, 0, true);
      return SQLITE.SQLITE_OK;
    }
    if (
      op === SQLITE.SQLITE_FCNTL_SIZE_HINT ||
      op === SQLITE.SQLITE_FCNTL_SYNC ||
      op === SQLITE.SQLITE_FCNTL_COMMIT_PHASETWO
    ) {
      return SQLITE.SQLITE_OK;
    }
    return SQLITE.SQLITE_NOTFOUND;
  }

  override jSectorSize(): number {
    return this.format.db_page_size;
  }

  override jDeviceCharacteristics(): number {
    return SQLITE.SQLITE_IOCAP_ATOMIC4K | SQLITE.SQLITE_IOCAP_POWERSAFE_OVERWRITE;
  }
}
