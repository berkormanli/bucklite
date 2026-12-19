import type { SQLiteAPI, SQLiteCompatibleType } from "@journeyapps/wa-sqlite/src/sqlite-api.js";
import * as SQLITE from "@journeyapps/wa-sqlite/src/sqlite-constants.js";
import type {
  BucketFormatDto,
  ChangeBatchDto,
  ChangeOpDto,
  ChangeRefDto,
  CodecBindings,
  NodeManifestDto,
  TypedCellDto,
} from "./codec.js";
import { BuckliteError } from "./errors.js";
import type { WasmObjectStore } from "./storage.js";

const DELETED_COL = "__deleted";
const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder();

export const MODE_B_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS _bucklite_sync_state (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS _sync_oplog (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name TEXT NOT NULL,
  pk_json    TEXT NOT NULL,
  col_name   TEXT NOT NULL,
  val_type   TEXT NOT NULL,
  val_int    INTEGER,
  val_real   REAL,
  val_text   TEXT,
  val_blob   BLOB,
  hlc        TEXT NOT NULL,
  tombstone  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS _bucklite_cell_clocks (
  table_name TEXT NOT NULL,
  pk_json    TEXT NOT NULL,
  col_name   TEXT NOT NULL,
  hlc        TEXT NOT NULL,
  val_type   TEXT NOT NULL,
  val_int    INTEGER,
  val_real   REAL,
  val_text   TEXT,
  val_blob   BLOB,
  tombstone  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (table_name, pk_json, col_name)
);

CREATE TABLE IF NOT EXISTS _bucklite_peer_watermarks (
  node_id  TEXT PRIMARY KEY,
  last_seq INTEGER NOT NULL,
  etag     TEXT
);

CREATE TABLE IF NOT EXISTS _bucklite_tracked_tables (
  table_name      TEXT PRIMARY KEY,
  pk_cols_json    TEXT NOT NULL,
  value_cols_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS _bucklite_dir_redirects (
  loser_id  TEXT PRIMARY KEY,
  winner_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS _bucklite_pending_ops (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name TEXT NOT NULL,
  pk_json    TEXT NOT NULL,
  col_name   TEXT NOT NULL,
  val_json   TEXT NOT NULL,
  hlc        TEXT NOT NULL,
  tombstone  INTEGER NOT NULL
);
`;

export interface HlcTuple {
  wallMs: number;
  counter: number;
  nodeId: string;
}

export function parseHlc(s: string): HlcTuple {
  const first = s.indexOf(":");
  const second = first === -1 ? -1 : s.indexOf(":", first + 1);
  if (first === -1 || second === -1) {
    throw new BuckliteError("ERR_CORRUPT_CHUNK", `invalid HLC string: ${s}`);
  }
  const wallMs = Number(s.slice(0, first));
  const counter = parseInt(s.slice(first + 1, second), 16);
  const nodeId = s.slice(second + 1);
  if (!Number.isFinite(wallMs) || !Number.isFinite(counter) || !nodeId) {
    throw new BuckliteError("ERR_CORRUPT_CHUNK", `invalid HLC components: ${s}`);
  }
  return { wallMs, counter, nodeId };
}

export function formatHlc(h: HlcTuple): string {
  return `${h.wallMs}:${h.counter.toString(16).padStart(4, "0")}:${h.nodeId}`;
}

export function compareHlc(a: HlcTuple, b: HlcTuple): number {
  if (a.wallMs !== b.wallMs) return a.wallMs < b.wallMs ? -1 : 1;
  if (a.counter !== b.counter) return a.counter < b.counter ? -1 : 1;
  if (a.nodeId !== b.nodeId) return a.nodeId < b.nodeId ? -1 : 1;
  return 0;
}

export class HlcClock {
  constructor(
    public wallMs: number,
    public counter: number,
    public readonly nodeId: string,
  ) {}

  tick(nowMs: number): HlcTuple {
    if (nowMs > this.wallMs) {
      this.wallMs = nowMs;
      this.counter = 0;
    } else {
      this.counter = Math.min(0xffff, this.counter + 1);
    }
    return { wallMs: this.wallMs, counter: this.counter, nodeId: this.nodeId };
  }

  receive(remote: HlcTuple, nowMs: number): HlcTuple {
    if (nowMs > this.wallMs && nowMs > remote.wallMs) {
      this.wallMs = nowMs;
      this.counter = 0;
    } else if (this.wallMs === remote.wallMs) {
      this.counter = Math.min(0xffff, Math.max(this.counter, remote.counter) + 1);
    } else if (remote.wallMs > this.wallMs) {
      this.wallMs = remote.wallMs;
      this.counter = Math.min(0xffff, remote.counter + 1);
    } else {
      this.counter = Math.min(0xffff, this.counter + 1);
    }
    return { wallMs: this.wallMs, counter: this.counter, nodeId: this.nodeId };
  }
}

function bytesToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i += 1) {
    bin += String.fromCharCode(bytes[i]);
  }
  return btoa(bin);
}

function base64ToBytes(b64: string): Uint8Array {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i += 1) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

function triggerIdent(prefix: string, table: string, suffix: string): string {
  const sanitize = (s: string) => s.replace(/[^a-zA-Z0-9_]/g, "_");
  return quoteIdent(`_bl_${prefix}_${sanitize(table)}_${sanitize(suffix)}`);
}

function typedColsToDto(
  valType: string,
  valInt: number | null,
  valReal: number | null,
  valText: string | null,
  valBlob: Uint8Array | null,
): TypedCellDto {
  switch (valType) {
    case "integer":
      return valInt !== null ? { t: "int", v: valInt } : { t: "null", v: null };
    case "real":
      return valReal !== null ? { t: "float", v: valReal } : { t: "null", v: null };
    case "text":
      return valText !== null ? { t: "text", v: valText } : { t: "null", v: null };
    case "blob":
      return valBlob !== null ? { t: "bytes", v: bytesToBase64(valBlob) } : { t: "null", v: null };
    default:
      return { t: "null", v: null };
  }
}

function dtoToTypedCols(dto: TypedCellDto): {
  valType: string;
  valInt: number | null;
  valReal: number | null;
  valText: string | null;
  valBlob: Uint8Array | null;
} {
  switch (dto.t) {
    case "bool":
      return { valType: "integer", valInt: dto.v ? 1 : 0, valReal: null, valText: null, valBlob: null };
    case "int":
      return { valType: "integer", valInt: Number(dto.v ?? 0), valReal: null, valText: null, valBlob: null };
    case "float":
      return { valType: "real", valInt: null, valReal: Number(dto.v ?? 0), valText: null, valBlob: null };
    case "text":
      return { valType: "text", valInt: null, valReal: null, valText: String(dto.v ?? ""), valBlob: null };
    case "bytes":
      return { valType: "blob", valInt: null, valReal: null, valText: null, valBlob: base64ToBytes(String(dto.v ?? "")) };
    default:
      return { valType: "null", valInt: null, valReal: null, valText: null, valBlob: null };
  }
}

function dtoToSqlParam(dto: TypedCellDto): SQLiteCompatibleType {
  switch (dto.t) {
    case "bool":
      return dto.v ? 1 : 0;
    case "int":
    case "float":
      return Number(dto.v ?? 0);
    case "text":
      return String(dto.v ?? "");
    case "bytes":
      return base64ToBytes(String(dto.v ?? ""));
    default:
      return null;
  }
}

function dtoToRawPkValue(dto: TypedCellDto): unknown {
  switch (dto.t) {
    case "bool":
      return Boolean(dto.v);
    case "int":
    case "float":
      return Number(dto.v ?? 0);
    case "text":
      return String(dto.v ?? "");
    default:
      return null;
  }
}

function rawPkValueToDto(v: unknown): TypedCellDto {
  if (v === null || v === undefined) return { t: "null", v: null };
  if (typeof v === "boolean") return { t: "bool", v };
  if (typeof v === "number") {
    return Number.isInteger(v) ? { t: "int", v } : { t: "float", v };
  }
  if (typeof v === "string") return { t: "text", v };
  return { t: "text", v: String(v) };
}

function canonicalPkJson(pk: TypedCellDto[]): string {
  return JSON.stringify(pk.map(dtoToRawPkValue));
}

function conflictCopyName(name: string, loserId: string): string {
  const suffix = loserId.slice(0, Math.min(8, loserId.length));
  const dot = name.lastIndexOf(".");
  if (dot > 0) {
    return `${name.slice(0, dot)}.conflict-${suffix}.${name.slice(dot + 1)}`;
  }
  return `${name}.conflict-${suffix}`;
}

export interface ModeBSyncResult {
  pushedTxCount: number;
  pulledTxCount: number;
  currentTxId: number;
  mergedPeerNodes: string[];
}

interface VfsNodeRow {
  id: string;
  parent_id: string | null;
  name: string;
  kind: string;
  size: number;
  mime_type: string | null;
  meta_json: string | null;
  created_at: number;
  updated_at: number;
  deleted_at: number | null;
}

export class ModeBController {
  readonly clock: HlcClock;

  constructor(
    private readonly sqlite3: SQLiteAPI,
    private readonly dbHandle: number,
    private readonly store: WasmObjectStore,
    private readonly codec: CodecBindings,
    private readonly format: BucketFormatDto,
    readonly nodeId: string,
    readonly policy: "lww" | "conflict_copy",
    private readonly readOnly: boolean,
  ) {
    this.clock = new HlcClock(Date.now(), 0, nodeId);
  }

  private async exec(sql: string, params: SQLiteCompatibleType[] = []): Promise<void> {
    for await (const stmt of this.sqlite3.statements(this.dbHandle, sql)) {
      if (params.length > 0) {
        this.sqlite3.bind_collection(stmt, params);
      }
      await this.sqlite3.step(stmt);
    }
  }

  private async query<T>(sql: string, params: SQLiteCompatibleType[] = []): Promise<T[]> {
    const out: T[] = [];
    for await (const stmt of this.sqlite3.statements(this.dbHandle, sql)) {
      if (params.length > 0) {
        this.sqlite3.bind_collection(stmt, params);
      }
      const cols = this.sqlite3.column_names(stmt);
      while ((await this.sqlite3.step(stmt)) === SQLITE.SQLITE_ROW) {
        const row: Record<string, unknown> = {};
        for (let i = 0; i < cols.length; i += 1) {
          const v = this.sqlite3.column(stmt, i);
          row[cols[i]] = v instanceof Uint8Array ? v.slice() : v;
        }
        out.push(row as T);
      }
    }
    return out;
  }

  private async queryOne<T>(sql: string, params: SQLiteCompatibleType[] = []): Promise<T | null> {
    const rows = await this.query<T>(sql, params);
    return rows.length > 0 ? rows[0] : null;
  }

  private async getState(key: string): Promise<string | null> {
    const row = await this.queryOne<{ value: string }>(
      "SELECT value FROM _bucklite_sync_state WHERE key = ?",
      [key],
    );
    return row ? row.value : null;
  }

  private async setState(key: string, value: string): Promise<void> {
    await this.exec(
      "INSERT OR REPLACE INTO _bucklite_sync_state (key, value) VALUES (?, ?)",
      [key, value],
    );
  }

  private async persistHlc(): Promise<void> {
    await this.setState("hlc_wall_ms", String(this.clock.wallMs));
    await this.setState("hlc_counter", String(this.clock.counter));
  }

  async init(): Promise<void> {
    this.sqlite3.create_function(
      this.dbHandle,
      "bucklite_hlc_tick",
      0,
      SQLITE.SQLITE_UTF8,
      0,
      (ctx) => {
        const next = this.clock.tick(Date.now());
        this.sqlite3.result(ctx, formatHlc(next));
      },
    );

    await this.sqlite3.exec(this.dbHandle, MODE_B_SCHEMA_SQL);
    if ((await this.getState("node_id")) === null) {
      await this.setState("node_id", this.nodeId);
    }
    const wall = await this.getState("hlc_wall_ms");
    const ctr = await this.getState("hlc_counter");
    if (wall === null) {
      await this.persistHlc();
    } else {
      const w = Number(wall) || 0;
      const c = Number(ctr) || 0;
      if (w > this.clock.wallMs || (w === this.clock.wallMs && c > this.clock.counter)) {
        this.clock.wallMs = w;
        this.clock.counter = c;
      }
    }
    if ((await this.getState("local_seq")) === null) {
      await this.setState("local_seq", "0");
    }
    await this.setState("applying_remote", "0");
  }

  async enableMultiWriterTable(tableName: string): Promise<void> {
    const info = await this.query<{ name: string; pk: number }>(
      `PRAGMA table_info(${quoteIdent(tableName)})`,
    );
    if (info.length === 0) {
      throw new BuckliteError("ERR_NOT_FOUND", `table not found: ${tableName}`);
    }
    const pkCols = info
      .filter((c) => c.pk > 0)
      .sort((a, b) => a.pk - b.pk)
      .map((c) => c.name);
    const valueCols = info.filter((c) => c.pk === 0).map((c) => c.name);
    if (pkCols.length === 0) {
      throw new BuckliteError(
        "ERR_INVALID_INPUT",
        `table ${tableName} must declare an explicit PRIMARY KEY for multi_writer sync`,
      );
    }

    await this.exec(
      "INSERT OR REPLACE INTO _bucklite_tracked_tables (table_name, pk_cols_json, value_cols_json) VALUES (?, ?, ?)",
      [tableName, JSON.stringify(pkCols), JSON.stringify(valueCols)],
    );

    const tableEsc = tableName.replaceAll("'", "''");
    const qTable = quoteIdent(tableName);
    const pkExpr = (alias: string) =>
      `json_array(${pkCols.map((c) => `${alias}.${quoteIdent(c)}`).join(", ")})`;
    const valExprs = (alias: string, col: string) => {
      const q = `${alias}.${quoteIdent(col)}`;
      return `typeof(${q}), CASE WHEN typeof(${q}) = 'integer' THEN ${q} ELSE NULL END, CASE WHEN typeof(${q}) = 'real' THEN ${q} ELSE NULL END, CASE WHEN typeof(${q}) = 'text' THEN ${q} ELSE NULL END, CASE WHEN typeof(${q}) = 'blob' THEN ${q} ELSE NULL END`;
    };
    const recordOp = (pk: string, colEsc: string, val: string, tombstone: number) =>
      `INSERT INTO _sync_oplog (table_name, pk_json, col_name, val_type, val_int, val_real, val_text, val_blob, hlc, tombstone) VALUES ('${tableEsc}', ${pk}, '${colEsc}', ${val}, bucklite_hlc_tick(), ${tombstone});\n` +
      `INSERT OR REPLACE INTO _bucklite_cell_clocks (table_name, pk_json, col_name, hlc, val_type, val_int, val_real, val_text, val_blob, tombstone) VALUES ('${tableEsc}', ${pk}, '${colEsc}', (SELECT hlc FROM _sync_oplog ORDER BY id DESC LIMIT 1), ${val}, ${tombstone});`;
    const guard = "WHEN (SELECT value FROM _bucklite_sync_state WHERE key = 'applying_remote') = '0'";

    let insertBody = recordOp(pkExpr("NEW"), DELETED_COL, "'null', NULL, NULL, NULL, NULL", 0) + "\n";
    for (const col of valueCols) {
      insertBody += recordOp(pkExpr("NEW"), col.replaceAll("'", "''"), valExprs("NEW", col), 0) + "\n";
    }
    await this.sqlite3.exec(
      this.dbHandle,
      `CREATE TRIGGER IF NOT EXISTS ${triggerIdent("ins", tableName, "all")} AFTER INSERT ON ${qTable}\n${guard}\nBEGIN\n${insertBody}END;`,
    );

    for (const col of valueCols) {
      const qCol = quoteIdent(col);
      const updBody = recordOp(pkExpr("NEW"), col.replaceAll("'", "''"), valExprs("NEW", col), 0);
      await this.sqlite3.exec(
        this.dbHandle,
        `CREATE TRIGGER IF NOT EXISTS ${triggerIdent("upd", tableName, col)} AFTER UPDATE OF ${qCol} ON ${qTable}\n${guard} AND OLD.${qCol} IS NOT NEW.${qCol}\nBEGIN\n${updBody}\nEND;`,
      );
    }

    const delBody = recordOp(pkExpr("OLD"), DELETED_COL, "'null', NULL, NULL, NULL, NULL", 1);
    await this.sqlite3.exec(
      this.dbHandle,
      `CREATE TRIGGER IF NOT EXISTS ${triggerIdent("del", tableName, "all")} AFTER DELETE ON ${qTable}\n${guard}\nBEGIN\n${delBody}\nEND;`,
    );

    // Drain any deferred remote ops for this table.
    const pending = await this.query<{
      id: number;
      table_name: string;
      pk_json: string;
      col_name: string;
      val_json: string;
      hlc: string;
      tombstone: number;
    }>("SELECT id, table_name, pk_json, col_name, val_json, hlc, tombstone FROM _bucklite_pending_ops WHERE table_name = ? ORDER BY id ASC", [
      tableName,
    ]);
    if (pending.length > 0) {
      const ops: ChangeOpDto[] = pending.map((r) => ({
        table: r.table_name,
        pk: (JSON.parse(r.pk_json) as unknown[]).map(rawPkValueToDto),
        col: r.col_name,
        val: JSON.parse(r.val_json) as TypedCellDto,
        hlc: r.hlc,
        tombstone: r.tombstone !== 0,
      }));
      await this.sqlite3.exec(this.dbHandle, "BEGIN IMMEDIATE;");
      await this.setState("applying_remote", "1");
      try {
        await this.applyOps(ops);
        for (const r of pending) {
          await this.exec("DELETE FROM _bucklite_pending_ops WHERE id = ?", [r.id]);
        }
        await this.persistHlc();
        await this.setState("applying_remote", "0");
        await this.sqlite3.exec(this.dbHandle, "COMMIT;");
      } catch (e) {
        await this.setState("applying_remote", "0").catch(() => undefined);
        await this.sqlite3.exec(this.dbHandle, "ROLLBACK;").catch(() => undefined);
        throw e;
      }
    }
  }

  private async pushChanges(): Promise<number> {
    if (this.readOnly) return 0;

    const oplog = await this.query<{
      id: number;
      table_name: string;
      pk_json: string;
      col_name: string;
      val_type: string;
      val_int: number | null;
      val_real: number | null;
      val_text: string | null;
      val_blob: Uint8Array | null;
      hlc: string;
      tombstone: number;
    }>(
      "SELECT id, table_name, pk_json, col_name, val_type, val_int, val_real, val_text, val_blob, hlc, tombstone FROM _sync_oplog ORDER BY id ASC",
    );
    if (oplog.length === 0) return 0;

    const maxId = oplog[oplog.length - 1].id;
    const ops: ChangeOpDto[] = [];
    let hlcMin: HlcTuple | null = null;
    let hlcMax: HlcTuple | null = null;
    for (const r of oplog) {
      const h = parseHlc(r.hlc);
      if (!hlcMin || compareHlc(h, hlcMin) < 0) hlcMin = h;
      if (!hlcMax || compareHlc(h, hlcMax) > 0) hlcMax = h;
      ops.push({
        table: r.table_name,
        pk: (JSON.parse(r.pk_json) as unknown[]).map(rawPkValueToDto),
        col: r.col_name,
        val: typedColsToDto(r.val_type, r.val_int, r.val_real, r.val_text, r.val_blob),
        hlc: r.hlc,
        tombstone: r.tombstone !== 0,
      });
    }

    const prevSeq = Number((await this.getState("local_seq")) ?? "0");
    const nextSeq = prevSeq + 1;
    const minStr = formatHlc(hlcMin!);
    const maxStr = formatHlc(hlcMax!);
    const batch: ChangeBatchDto = {
      node_id: this.nodeId,
      seq: nextSeq,
      hlc_min: minStr,
      hlc_max: maxStr,
      ops,
    };

    const encoded = this.codec.encodeChg(batch, this.format.compression);
    const chgKey = this.codec.changeKey("", this.nodeId, hlcMax!.wallMs, nextSeq);
    try {
      await this.store.putIfNotExists(chgKey, encoded);
    } catch (e) {
      if (!(e instanceof BuckliteError && e.code === "ERR_ALREADY_EXISTS")) throw e;
    }

    const manifestKey = this.codec.nodeManifestKey("", this.nodeId);
    let existingChanges: ChangeRefDto[] = [];
    let existingEtag: string | null = null;
    try {
      const existing = await this.store.get(manifestKey);
      const parsed = this.codec.validateNodeManifest(TEXT_DECODER.decode(existing.data));
      existingChanges = parsed.changes;
      existingEtag = existing.meta.etag;
    } catch (e) {
      if (!(e instanceof BuckliteError && e.code === "ERR_NOT_FOUND")) throw e;
    }

    const changes = existingChanges.concat([{ seq: nextSeq, key: chgKey }]);
    const manifest: NodeManifestDto = {
      node_id: this.nodeId,
      latest_seq: nextSeq,
      hlc_max: maxStr,
      updated_at: Date.now(),
      changes,
    };
    const mBytes = TEXT_ENCODER.encode(JSON.stringify(manifest, null, 2));
    if (existingEtag !== null) {
      await this.store.putIfMatch(manifestKey, mBytes, existingEtag);
    } else {
      await this.store.putIfNotExists(manifestKey, mBytes);
    }

    await this.exec("DELETE FROM _sync_oplog WHERE id <= ?", [maxId]);
    await this.setState("local_seq", String(nextSeq));
    await this.persistHlc();
    return 1;
  }

  private async pullAndMerge(): Promise<{ pulled: number; mergedPeers: string[] }> {
    const prefix = this.codec.nodesManifestPrefix("");
    const objs = await this.store.list(prefix);
    const ownKey = this.codec.nodeManifestKey("", this.nodeId);

    const watermarks = new Map<string, { lastSeq: number; etag: string | null }>();
    const wmRows = await this.query<{ node_id: string; last_seq: number; etag: string | null }>(
      "SELECT node_id, last_seq, etag FROM _bucklite_peer_watermarks",
    );
    for (const r of wmRows) {
      watermarks.set(r.node_id, { lastSeq: r.last_seq, etag: r.etag });
    }

    let totalPulled = 0;
    const mergedPeers: string[] = [];

    for (const obj of objs) {
      if (obj.key === ownKey || !obj.key.endsWith(".json")) continue;
      const peerId = obj.key.slice(prefix.length, -".json".length);
      if (!peerId || peerId === this.nodeId) continue;

      const wm = watermarks.get(peerId) ?? { lastSeq: 0, etag: null };
      let manifest: NodeManifestDto;
      let newEtag: string;
      if (wm.etag) {
        const res = await this.store.getIfNoneMatch(obj.key, wm.etag);
        if (res.status === "not_modified") continue;
        manifest = this.codec.validateNodeManifest(TEXT_DECODER.decode(res.output.data));
        newEtag = res.output.meta.etag;
      } else {
        const res = await this.store.get(obj.key);
        manifest = this.codec.validateNodeManifest(TEXT_DECODER.decode(res.data));
        newEtag = res.meta.etag;
      }

      const unseen = manifest.changes
        .filter((c) => c.seq > wm.lastSeq)
        .sort((a, b) => a.seq - b.seq);
      if (unseen.length === 0) {
        await this.exec(
          "INSERT OR REPLACE INTO _bucklite_peer_watermarks (node_id, last_seq, etag) VALUES (?, ?, ?)",
          [peerId, wm.lastSeq, newEtag],
        );
        continue;
      }

      const batches: ChangeBatchDto[] = [];
      let maxSeq = wm.lastSeq;
      for (const ref of unseen) {
        const raw = await this.store.get(ref.key);
        batches.push(this.codec.decodeChg(raw.data));
        if (ref.seq > maxSeq) maxSeq = ref.seq;
      }

      await this.sqlite3.exec(this.dbHandle, "BEGIN IMMEDIATE;");
      await this.setState("applying_remote", "1");
      try {
        for (const batch of batches) {
          await this.applyOps(batch.ops);
        }
        await this.exec(
          "INSERT OR REPLACE INTO _bucklite_peer_watermarks (node_id, last_seq, etag) VALUES (?, ?, ?)",
          [peerId, maxSeq, newEtag],
        );
        await this.persistHlc();
        await this.setState("applying_remote", "0");
        await this.sqlite3.exec(this.dbHandle, "COMMIT;");
      } catch (e) {
        await this.setState("applying_remote", "0").catch(() => undefined);
        await this.sqlite3.exec(this.dbHandle, "ROLLBACK;").catch(() => undefined);
        throw e;
      }

      totalPulled += batches.length;
      mergedPeers.push(peerId);
    }

    mergedPeers.sort();
    return { pulled: totalPulled, mergedPeers };
  }

  private async getTrackedSchema(table: string): Promise<{ pkCols: string[]; valueCols: string[] } | null> {
    const row = await this.queryOne<{ pk_cols_json: string; value_cols_json: string }>(
      "SELECT pk_cols_json, value_cols_json FROM _bucklite_tracked_tables WHERE table_name = ?",
      [table],
    );
    if (!row) return null;
    return {
      pkCols: JSON.parse(row.pk_cols_json) as string[],
      valueCols: JSON.parse(row.value_cols_json) as string[],
    };
  }

  private async applyOps(ops: ChangeOpDto[]): Promise<void> {
    const touchedVfsNodes = new Set<string>();
    const touchedUserRows = new Map<string, Set<string>>();
    const touchedChunks = new Set<string>();

    const nowMs = Date.now();
    for (const op of ops) {
      const remoteHlc = parseHlc(op.hlc);
      this.clock.receive(remoteHlc, nowMs);

      const schema = await this.getTrackedSchema(op.table);
      const pkJson = canonicalPkJson(op.pk);
      if (!schema) {
        await this.exec(
          "INSERT INTO _bucklite_pending_ops (table_name, pk_json, col_name, val_json, hlc, tombstone) VALUES (?, ?, ?, ?, ?, ?)",
          [op.table, pkJson, op.col, JSON.stringify(op.val), op.hlc, op.tombstone ? 1 : 0],
        );
        continue;
      }

      const existing = await this.queryOne<{ hlc: string }>(
        "SELECT hlc FROM _bucklite_cell_clocks WHERE table_name = ? AND pk_json = ? AND col_name = ?",
        [op.table, pkJson, op.col],
      );
      if (existing && compareHlc(remoteHlc, parseHlc(existing.hlc)) <= 0) {
        continue;
      }

      const tc = dtoToTypedCols(op.val);
      await this.exec(
        "INSERT OR REPLACE INTO _bucklite_cell_clocks (table_name, pk_json, col_name, hlc, val_type, val_int, val_real, val_text, val_blob, tombstone) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
          op.table,
          pkJson,
          op.col,
          op.hlc,
          tc.valType,
          tc.valInt,
          tc.valReal,
          tc.valText,
          tc.valBlob,
          op.tombstone ? 1 : 0,
        ],
      );

      if (op.table === "_vfs_nodes") {
        const id = String(dtoToRawPkValue(op.pk[0]) ?? "");
        if (id) touchedVfsNodes.add(id);
      } else if (op.table === "_vfs_chunks") {
        touchedChunks.add(pkJson);
      } else {
        let s = touchedUserRows.get(op.table);
        if (!s) {
          s = new Set();
          touchedUserRows.set(op.table, s);
        }
        s.add(pkJson);
      }
    }

    for (const [table, pks] of touchedUserRows) {
      const schema = await this.getTrackedSchema(table);
      if (!schema) continue;
      for (const pkJson of pks) {
        await this.materializeRow(table, schema.pkCols, schema.valueCols, pkJson);
      }
    }

    for (const nodeId of touchedVfsNodes) {
      await this.materializeVfsNode(nodeId);
    }

    for (const pkJson of touchedChunks) {
      await this.materializeRow(
        "_vfs_chunks",
        ["node_id", "chunk_index"],
        ["chunk_hash", "byte_offset", "byte_length"],
        pkJson,
      );
    }
  }

  private async loadCellState(
    table: string,
    pkJson: string,
  ): Promise<Map<string, { val: TypedCellDto; tombstone: boolean; hlc: HlcTuple }>> {
    const rows = await this.query<{
      col_name: string;
      hlc: string;
      val_type: string;
      val_int: number | null;
      val_real: number | null;
      val_text: string | null;
      val_blob: Uint8Array | null;
      tombstone: number;
    }>(
      "SELECT col_name, hlc, val_type, val_int, val_real, val_text, val_blob, tombstone FROM _bucklite_cell_clocks WHERE table_name = ? AND pk_json = ?",
      [table, pkJson],
    );
    const out = new Map<string, { val: TypedCellDto; tombstone: boolean; hlc: HlcTuple }>();
    for (const r of rows) {
      out.set(r.col_name, {
        val: typedColsToDto(r.val_type, r.val_int, r.val_real, r.val_text, r.val_blob),
        tombstone: r.tombstone !== 0,
        hlc: parseHlc(r.hlc),
      });
    }
    return out;
  }

  private async materializeRow(
    table: string,
    pkCols: string[],
    valueCols: string[],
    pkJson: string,
  ): Promise<void> {
    const cells = await this.loadCellState(table, pkJson);
    const pkVals = (JSON.parse(pkJson) as unknown[]).map(rawPkValueToDto);
    const qTable = quoteIdent(table);
    const whereClause = pkCols.map((c) => `${quoteIdent(c)} = ?`).join(" AND ");
    const del = cells.get(DELETED_COL);
    if (del && del.tombstone) {
      await this.exec(`DELETE FROM ${qTable} WHERE ${whereClause}`, pkVals.map(dtoToSqlParam));
      return;
    }

    const allCols = pkCols.concat(valueCols);
    const params: SQLiteCompatibleType[] = pkVals.map(dtoToSqlParam);
    for (const col of valueCols) {
      const c = cells.get(col);
      params.push(c ? dtoToSqlParam(c.val) : null);
    }
    const placeholders = allCols.map(() => "?").join(", ");
    await this.exec(
      `INSERT OR REPLACE INTO ${qTable} (${allCols.map(quoteIdent).join(", ")}) VALUES (${placeholders})`,
      params,
    );
  }

  private async resolveDirRedirect(id: string): Promise<string> {
    let cur = id;
    for (let i = 0; i < 16; i += 1) {
      const row = await this.queryOne<{ winner_id: string }>(
        "SELECT winner_id FROM _bucklite_dir_redirects WHERE loser_id = ?",
        [cur],
      );
      if (!row || row.winner_id === cur) break;
      cur = row.winner_id;
    }
    return cur;
  }

  private async materializeVfsNode(id: string): Promise<void> {
    const pkJson = JSON.stringify([id]);
    const cells = await this.loadCellState("_vfs_nodes", pkJson);
    const del = cells.get(DELETED_COL);
    if (del && del.tombstone) {
      await this.exec("DELETE FROM _vfs_nodes WHERE id = ?", [id]);
      return;
    }

    const getStr = (c: string) => {
      const v = cells.get(c)?.val;
      return v && v.t === "text" ? String(v.v ?? "") : null;
    };
    const getInt = (c: string, fallback = 0) => {
      const v = cells.get(c)?.val;
      return v && v.t === "int" ? Number(v.v ?? fallback) : fallback;
    };
    const getOptInt = (c: string) => {
      const v = cells.get(c)?.val;
      return v && v.t === "int" ? Number(v.v ?? 0) : null;
    };

    const rawParent = getStr("parent_id");
    const parentId = rawParent ? await this.resolveDirRedirect(rawParent) : null;
    const name = getStr("name") ?? "";
    const kind = getStr("kind") ?? "file";
    const size = getInt("size", 0);
    const mimeType = getStr("mime_type");
    const metaJson = getStr("meta_json");
    const createdAt = getInt("created_at", 0);
    const updatedAt = getInt("updated_at", 0);
    const deletedAt = getOptInt("deleted_at");

    const incomingHlc =
      cells.get("name")?.hlc ??
      cells.get("updated_at")?.hlc ??
      cells.get(DELETED_COL)?.hlc ??
      { wallMs: updatedAt, counter: 0, nodeId: id };

    if (deletedAt === null) {
      const existing = await this.queryOne<VfsNodeRow>(
        "SELECT id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at FROM _vfs_nodes WHERE COALESCE(parent_id, '') = ? AND name = ? AND deleted_at IS NULL AND id != ?",
        [parentId ?? "", name, id],
      );
      if (existing) {
        if (existing.kind === "dir" && kind === "dir") {
          // Merge concurrent directories deterministically (smaller id wins).
          const [winnerId, loserId] = existing.id < id ? [existing.id, id] : [id, existing.id];
          await this.exec(
            "INSERT OR REPLACE INTO _bucklite_dir_redirects (loser_id, winner_id) VALUES (?, ?)",
            [loserId, winnerId],
          );
          await this.exec("UPDATE _vfs_nodes SET parent_id = ? WHERE parent_id = ?", [winnerId, loserId]);
          if (loserId === id) {
            await this.exec("UPDATE _vfs_nodes SET deleted_at = ? WHERE id = ?", [Date.now(), id]);
            return;
          }
          await this.exec("UPDATE _vfs_nodes SET deleted_at = ? WHERE id = ?", [Date.now(), existing.id]);
        } else {
          const exCells = await this.loadCellState("_vfs_nodes", JSON.stringify([existing.id]));
          const exHlc =
            exCells.get("name")?.hlc ??
            exCells.get("updated_at")?.hlc ??
            exCells.get(DELETED_COL)?.hlc ??
            { wallMs: existing.updated_at, counter: 0, nodeId: existing.id };
          const incomingWins = compareHlc(incomingHlc, exHlc) > 0 || (compareHlc(incomingHlc, exHlc) === 0 && id > existing.id);

          if (this.policy === "lww") {
            if (incomingWins) {
              await this.exec("UPDATE _vfs_nodes SET deleted_at = ? WHERE id = ?", [Date.now(), existing.id]);
            } else {
              await this.exec(
                "INSERT OR REPLACE INTO _vfs_nodes (id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [id, parentId, name, kind, size, mimeType, metaJson, createdAt, updatedAt, Date.now()],
              );
              return;
            }
          } else {
            // conflict_copy: keep winner at original path, rename loser deterministically.
            const loserId = incomingWins ? existing.id : id;
            const copyName = conflictCopyName(name, loserId);
            if (incomingWins) {
              await this.exec("UPDATE _vfs_nodes SET name = ? WHERE id = ?", [copyName, existing.id]);
            } else {
              await this.exec(
                "INSERT OR REPLACE INTO _vfs_nodes (id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [id, parentId, copyName, kind, size, mimeType, metaJson, createdAt, updatedAt, deletedAt],
              );
              return;
            }
          }
        }
      }
    }

    await this.exec(
      "INSERT OR REPLACE INTO _vfs_nodes (id, parent_id, name, kind, size, mime_type, meta_json, created_at, updated_at, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
      [id, parentId, name, kind, size, mimeType, metaJson, createdAt, updatedAt, deletedAt],
    );
  }

  async sync(): Promise<ModeBSyncResult> {
    const pushed = await this.pushChanges();
    const { pulled, mergedPeers } = await this.pullAndMerge();
    const seq = Number((await this.getState("local_seq")) ?? "0");
    return {
      pushedTxCount: pushed,
      pulledTxCount: pulled,
      currentTxId: seq,
      mergedPeerNodes: mergedPeers,
    };
  }
}
