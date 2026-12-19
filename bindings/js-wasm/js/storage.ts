import type { Bke1HeaderDto, CodecBindings } from "./codec.js";
import { BuckliteError } from "./errors.js";

export interface ObjectMeta {
  key: string;
  size: number;
  etag: string;
  lastModifiedMs: number;
}

export interface GetOutput {
  data: Uint8Array;
  meta: ObjectMeta;
}

export type ConditionalGet =
  | { status: "not_modified" }
  | { status: "modified"; output: GetOutput };

export interface WasmObjectStore {
  get(key: string): Promise<GetOutput>;
  getIfNoneMatch(key: string, etag: string): Promise<ConditionalGet>;
  getRange(key: string, start: number, end: number): Promise<Uint8Array>;
  head(key: string): Promise<ObjectMeta>;
  put(key: string, data: Uint8Array): Promise<ObjectMeta>;
  putIfNotExists(key: string, data: Uint8Array): Promise<ObjectMeta>;
  putIfMatch(key: string, data: Uint8Array, etag: string): Promise<ObjectMeta>;
  delete(key: string): Promise<void>;
  list(prefix: string): Promise<ObjectMeta[]>;
}

/**
 * Minimal structural interface matching Cloudflare Workers' `R2Bucket` binding
 * without forcing `@cloudflare/workers-types` onto Node/Bun/Deno consumers.
 */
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

export function isR2BucketLike(value: unknown): value is R2BucketLike {
  if (typeof value !== "object" || value === null) return false;
  const candidate = value as Record<string, unknown>;
  return (
    typeof candidate.get === "function" &&
    typeof candidate.put === "function" &&
    typeof candidate.head === "function" &&
    typeof candidate.delete === "function" &&
    typeof candidate.list === "function" &&
    typeof candidate.getRange !== "function" &&
    typeof candidate.putIfNotExists !== "function"
  );
}

function toMeta(obj: R2ObjectLike): ObjectMeta {
  return {
    key: obj.key,
    size: obj.size,
    etag: obj.etag,
    lastModifiedMs: obj.uploaded instanceof Date ? obj.uploaded.getTime() : Date.now(),
  };
}

function hasBody(obj: R2ObjectLike | R2ObjectBodyLike): obj is R2ObjectBodyLike {
  return "arrayBuffer" in obj && typeof (obj as R2ObjectBodyLike).arrayBuffer === "function";
}

/**
 * Direct Cloudflare R2 binding adapter (zero S3 signing overhead).
 */
export class R2ObjectStore implements WasmObjectStore {
  constructor(private readonly bucket: R2BucketLike) {}

  async get(key: string): Promise<GetOutput> {
    const obj = await this.bucket.get(key);
    if (!obj || !hasBody(obj)) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    const data = new Uint8Array(await obj.arrayBuffer());
    return { data, meta: toMeta(obj) };
  }

  async getIfNoneMatch(key: string, etag: string): Promise<ConditionalGet> {
    const obj = await this.bucket.get(key, {
      onlyIf: { etagDoesNotMatch: etag },
    });
    if (!obj) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    if (!hasBody(obj)) {
      return { status: "not_modified" };
    }
    const data = new Uint8Array(await obj.arrayBuffer());
    return { status: "modified", output: { data, meta: toMeta(obj) } };
  }

  async getRange(key: string, start: number, end: number): Promise<Uint8Array> {
    const length = end - start;
    if (start < 0 || length < 0) {
      throw new BuckliteError("ERR_STORAGE", `invalid range ${start}..${end} for ${key}`);
    }
    if (length === 0) return new Uint8Array(0);
    const obj = await this.bucket.get(key, {
      range: { offset: start, length },
    });
    if (!obj || !hasBody(obj)) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    return new Uint8Array(await obj.arrayBuffer());
  }

  async head(key: string): Promise<ObjectMeta> {
    const obj = await this.bucket.head(key);
    if (!obj) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    return toMeta(obj);
  }

  async put(key: string, data: Uint8Array): Promise<ObjectMeta> {
    const obj = await this.bucket.put(key, data);
    if (!obj) {
      throw new BuckliteError("ERR_STORAGE", `R2 put returned null for ${key}`);
    }
    return toMeta(obj);
  }

  async putIfNotExists(key: string, data: Uint8Array): Promise<ObjectMeta> {
    const obj = await this.bucket.put(key, data, {
      onlyIf: { etagDoesNotMatch: "*" },
    });
    if (!obj) {
      throw new BuckliteError("ERR_ALREADY_EXISTS", `object already exists: ${key}`);
    }
    return toMeta(obj);
  }

  async putIfMatch(key: string, data: Uint8Array, etag: string): Promise<ObjectMeta> {
    const obj = await this.bucket.put(key, data, {
      onlyIf: { etagMatches: etag },
    });
    if (!obj) {
      throw new BuckliteError("ERR_FENCED", `ETag precondition failed on ${key}`);
    }
    return toMeta(obj);
  }

  async delete(key: string): Promise<void> {
    await this.bucket.delete(key);
  }

  async list(prefix: string): Promise<ObjectMeta[]> {
    const out: ObjectMeta[] = [];
    let cursor: string | undefined;
    do {
      const page = await this.bucket.list({ prefix, cursor });
      for (const obj of page.objects) {
        out.push(toMeta(obj));
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor !== undefined);
    return out;
  }
}

interface MemEntry {
  data: Uint8Array;
  etag: string;
  lastModifiedMs: number;
}

/**
 * In-memory `WasmObjectStore` with full CAS (`If-Match` / `If-None-Match`) and range reads.
 */
export class MemoryObjectStore implements WasmObjectStore {
  private readonly entries = new Map<string, MemEntry>();
  private etagSeq = 0;

  private nextEtag(): string {
    this.etagSeq += 1;
    return `"wmem-${this.etagSeq.toString(16).padStart(16, "0")}"`;
  }

  setLastModifiedMs(key: string, tsMs: number): boolean {
    const entry = this.entries.get(key);
    if (!entry) return false;
    entry.lastModifiedMs = tsMs;
    return true;
  }

  async get(key: string): Promise<GetOutput> {
    const entry = this.entries.get(key);
    if (!entry) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    return {
      data: entry.data.slice(),
      meta: { key, size: entry.data.byteLength, etag: entry.etag, lastModifiedMs: entry.lastModifiedMs },
    };
  }

  async getIfNoneMatch(key: string, etag: string): Promise<ConditionalGet> {
    const entry = this.entries.get(key);
    if (!entry) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    if (entry.etag === etag) {
      return { status: "not_modified" };
    }
    return {
      status: "modified",
      output: {
        data: entry.data.slice(),
        meta: { key, size: entry.data.byteLength, etag: entry.etag, lastModifiedMs: entry.lastModifiedMs },
      },
    };
  }

  async getRange(key: string, start: number, end: number): Promise<Uint8Array> {
    const entry = this.entries.get(key);
    if (!entry) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    if (start < 0 || start > end || end > entry.data.byteLength) {
      throw new BuckliteError(
        "ERR_STORAGE",
        `invalid range ${start}..${end} for ${key} (size ${entry.data.byteLength})`,
      );
    }
    return entry.data.slice(start, end);
  }

  async head(key: string): Promise<ObjectMeta> {
    const entry = this.entries.get(key);
    if (!entry) {
      throw new BuckliteError("ERR_NOT_FOUND", `object not found: ${key}`);
    }
    return { key, size: entry.data.byteLength, etag: entry.etag, lastModifiedMs: entry.lastModifiedMs };
  }

  async put(key: string, data: Uint8Array): Promise<ObjectMeta> {
    const copy = data.slice();
    const etag = this.nextEtag();
    const lastModifiedMs = Date.now();
    this.entries.set(key, { data: copy, etag, lastModifiedMs });
    return { key, size: copy.byteLength, etag, lastModifiedMs };
  }

  async putIfNotExists(key: string, data: Uint8Array): Promise<ObjectMeta> {
    if (this.entries.has(key)) {
      throw new BuckliteError("ERR_ALREADY_EXISTS", `object already exists: ${key}`);
    }
    return this.put(key, data);
  }

  async putIfMatch(key: string, data: Uint8Array, etag: string): Promise<ObjectMeta> {
    const existing = this.entries.get(key);
    if (!existing || existing.etag !== etag) {
      throw new BuckliteError("ERR_FENCED", `ETag mismatch on ${key}`);
    }
    return this.put(key, data);
  }

  async delete(key: string): Promise<void> {
    this.entries.delete(key);
  }

  async list(prefix: string): Promise<ObjectMeta[]> {
    const out: ObjectMeta[] = [];
    for (const [key, entry] of this.entries.entries()) {
      if (key.startsWith(prefix)) {
        out.push({
          key,
          size: entry.data.byteLength,
          etag: entry.etag,
          lastModifiedMs: entry.lastModifiedMs,
        });
      }
    }
    out.sort((a, b) => a.key.localeCompare(b.key));
    return out;
  }
}

export class PrefixedObjectStore implements WasmObjectStore {
  private readonly prefix: string;

  constructor(
    private readonly inner: WasmObjectStore,
    prefix: string,
  ) {
    const trimmed = prefix.replace(/^\/+|\/+$/g, "");
    this.prefix = trimmed.length === 0 ? "" : `${trimmed}/`;
  }

  private fullKey(key: string): string {
    return this.prefix === "" ? key : `${this.prefix}${key.replace(/^\/+/, "")}`;
  }

  private stripMeta(meta: ObjectMeta): ObjectMeta {
    if (this.prefix !== "" && meta.key.startsWith(this.prefix)) {
      return { ...meta, key: meta.key.slice(this.prefix.length) };
    }
    return meta;
  }

  async get(key: string): Promise<GetOutput> {
    const res = await this.inner.get(this.fullKey(key));
    return { data: res.data, meta: this.stripMeta(res.meta) };
  }

  async getIfNoneMatch(key: string, etag: string): Promise<ConditionalGet> {
    const res = await this.inner.getIfNoneMatch(this.fullKey(key), etag);
    if (res.status === "not_modified") return res;
    return {
      status: "modified",
      output: { data: res.output.data, meta: this.stripMeta(res.output.meta) },
    };
  }

  async getRange(key: string, start: number, end: number): Promise<Uint8Array> {
    return this.inner.getRange(this.fullKey(key), start, end);
  }

  async head(key: string): Promise<ObjectMeta> {
    return this.stripMeta(await this.inner.head(this.fullKey(key)));
  }

  async put(key: string, data: Uint8Array): Promise<ObjectMeta> {
    return this.stripMeta(await this.inner.put(this.fullKey(key), data));
  }

  async putIfNotExists(key: string, data: Uint8Array): Promise<ObjectMeta> {
    return this.stripMeta(await this.inner.putIfNotExists(this.fullKey(key), data));
  }

  async putIfMatch(key: string, data: Uint8Array, etag: string): Promise<ObjectMeta> {
    return this.stripMeta(await this.inner.putIfMatch(this.fullKey(key), data, etag));
  }

  async delete(key: string): Promise<void> {
    return this.inner.delete(this.fullKey(key));
  }

  async list(prefix: string): Promise<ObjectMeta[]> {
    const items = await this.inner.list(this.fullKey(prefix));
    return items.map((m) => this.stripMeta(m));
  }
}

export interface MetricsSnapshot {
  getCount: number;
  getRangeCount: number;
  putCount: number;
  headCount: number;
  deleteCount: number;
  listCount: number;
  bytesDownloaded: number;
  bytesUploaded: number;
}

export class MetricsObjectStore implements WasmObjectStore {
  getCount = 0;
  getRangeCount = 0;
  putCount = 0;
  headCount = 0;
  deleteCount = 0;
  listCount = 0;
  bytesDownloaded = 0;
  bytesUploaded = 0;

  constructor(private readonly inner: WasmObjectStore) {}

  snapshot(): MetricsSnapshot {
    return {
      getCount: this.getCount,
      getRangeCount: this.getRangeCount,
      putCount: this.putCount,
      headCount: this.headCount,
      deleteCount: this.deleteCount,
      listCount: this.listCount,
      bytesDownloaded: this.bytesDownloaded,
      bytesUploaded: this.bytesUploaded,
    };
  }

  reset(): void {
    this.getCount = 0;
    this.getRangeCount = 0;
    this.putCount = 0;
    this.headCount = 0;
    this.deleteCount = 0;
    this.listCount = 0;
    this.bytesDownloaded = 0;
    this.bytesUploaded = 0;
  }

  async get(key: string): Promise<GetOutput> {
    this.getCount += 1;
    const out = await this.inner.get(key);
    this.bytesDownloaded += out.data.byteLength;
    return out;
  }

  async getIfNoneMatch(key: string, etag: string): Promise<ConditionalGet> {
    this.getCount += 1;
    const res = await this.inner.getIfNoneMatch(key, etag);
    if (res.status === "modified") {
      this.bytesDownloaded += res.output.data.byteLength;
    }
    return res;
  }

  async getRange(key: string, start: number, end: number): Promise<Uint8Array> {
    this.getRangeCount += 1;
    const data = await this.inner.getRange(key, start, end);
    this.bytesDownloaded += data.byteLength;
    return data;
  }

  async head(key: string): Promise<ObjectMeta> {
    this.headCount += 1;
    return this.inner.head(key);
  }

  async put(key: string, data: Uint8Array): Promise<ObjectMeta> {
    this.putCount += 1;
    const meta = await this.inner.put(key, data);
    this.bytesUploaded += data.byteLength;
    return meta;
  }

  async putIfNotExists(key: string, data: Uint8Array): Promise<ObjectMeta> {
    this.putCount += 1;
    const meta = await this.inner.putIfNotExists(key, data);
    this.bytesUploaded += data.byteLength;
    return meta;
  }

  async putIfMatch(key: string, data: Uint8Array, etag: string): Promise<ObjectMeta> {
    this.putCount += 1;
    const meta = await this.inner.putIfMatch(key, data, etag);
    this.bytesUploaded += data.byteLength;
    return meta;
  }

  async delete(key: string): Promise<void> {
    this.deleteCount += 1;
    return this.inner.delete(key);
  }

  async list(prefix: string): Promise<ObjectMeta[]> {
    this.listCount += 1;
    return this.inner.list(prefix);
  }
}

/**
 * Transparent BKE1 AES-256-GCM encryption wrapper for `WasmObjectStore`.
 * Keeps `format.json` plaintext so clients can detect encryption settings and
 * fail clearly on missing/mismatched keys. Supports O(1) encrypted `getRange`.
 */
export class EncryptedObjectStore implements WasmObjectStore {
  private readonly headers = new Map<string, Bke1HeaderDto>();

  constructor(
    private readonly inner: WasmObjectStore,
    private readonly codec: CodecBindings,
    private readonly masterKey: string,
  ) {}

  private isPlaintextKey(key: string): boolean {
    return key === "format.json";
  }

  private async getHeader(key: string): Promise<Bke1HeaderDto> {
    const cached = this.headers.get(key);
    if (cached) return cached;
    const raw = await this.inner.getRange(key, 0, this.codec.bke1HeaderLen());
    const hdr = this.codec.parseBke1Header(raw);
    if (this.headers.size >= 4096) {
      const oldest = this.headers.keys().next().value;
      if (oldest !== undefined) this.headers.delete(oldest);
    }
    this.headers.set(key, hdr);
    return hdr;
  }

  private decryptMetaAndData(key: string, data: Uint8Array, meta: ObjectMeta): GetOutput {
    if (this.isPlaintextKey(key)) return { data, meta };
    const hdr = this.codec.parseBke1Header(data);
    this.headers.set(key, hdr);
    const pt = this.codec.decryptObjectBke1(this.masterKey, key, data);
    return { data: pt, meta: { ...meta, size: hdr.plaintext_len } };
  }

  async get(key: string): Promise<GetOutput> {
    const out = await this.inner.get(key);
    return this.decryptMetaAndData(key, out.data, out.meta);
  }

  async getIfNoneMatch(key: string, etag: string): Promise<ConditionalGet> {
    const res = await this.inner.getIfNoneMatch(key, etag);
    if (res.status === "not_modified") return res;
    return {
      status: "modified",
      output: this.decryptMetaAndData(key, res.output.data, res.output.meta),
    };
  }

  async getRange(key: string, start: number, end: number): Promise<Uint8Array> {
    if (this.isPlaintextKey(key)) {
      return this.inner.getRange(key, start, end);
    }
    const hdr = await this.getHeader(key);
    const span = this.codec.bke1CiphertextRange(hdr, start, end);
    if (!span) return new Uint8Array(0);
    const ctSlice = await this.inner.getRange(key, span.ct_start, span.ct_end);
    return this.codec.decryptBke1FramesRange(this.masterKey, key, hdr, span, ctSlice);
  }

  async head(key: string): Promise<ObjectMeta> {
    const meta = await this.inner.head(key);
    if (this.isPlaintextKey(key)) return meta;
    const hdr = await this.getHeader(key);
    return { ...meta, size: hdr.plaintext_len };
  }

  async put(key: string, data: Uint8Array): Promise<ObjectMeta> {
    if (this.isPlaintextKey(key)) return this.inner.put(key, data);
    const ct = this.codec.encryptObjectBke1(this.masterKey, key, data);
    const meta = await this.inner.put(key, ct);
    this.headers.set(key, this.codec.parseBke1Header(ct));
    return { ...meta, size: data.byteLength };
  }

  async putIfNotExists(key: string, data: Uint8Array): Promise<ObjectMeta> {
    if (this.isPlaintextKey(key)) return this.inner.putIfNotExists(key, data);
    const ct = this.codec.encryptObjectBke1(this.masterKey, key, data);
    const meta = await this.inner.putIfNotExists(key, ct);
    this.headers.set(key, this.codec.parseBke1Header(ct));
    return { ...meta, size: data.byteLength };
  }

  async putIfMatch(key: string, data: Uint8Array, etag: string): Promise<ObjectMeta> {
    if (this.isPlaintextKey(key)) return this.inner.putIfMatch(key, data, etag);
    const ct = this.codec.encryptObjectBke1(this.masterKey, key, data);
    const meta = await this.inner.putIfMatch(key, ct, etag);
    this.headers.set(key, this.codec.parseBke1Header(ct));
    return { ...meta, size: data.byteLength };
  }

  async delete(key: string): Promise<void> {
    this.headers.delete(key);
    return this.inner.delete(key);
  }

  async list(prefix: string): Promise<ObjectMeta[]> {
    return this.inner.list(prefix);
  }
}
