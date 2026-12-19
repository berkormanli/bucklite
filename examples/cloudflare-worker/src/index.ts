import { DurableObject } from "cloudflare:workers";
import { BuckliteError, openVault, type FileStat, type GcOptions, type GcResult, type SqlParam } from "bucklite";

const WORKER_CACHE_BYTES = 32 * 1024 * 1024;

function errorStatus(code: string): number {
  switch (code) {
    case "ERR_NOT_FOUND":
      return 404;
    case "ERR_ALREADY_EXISTS":
    case "ERR_FENCED":
      return 409;
    case "ERR_INVALID_INPUT":
      return 400;
    case "ERR_READ_ONLY":
      return 403;
    default:
      return 500;
  }
}

function logJson(event: string, fields: Record<string, unknown>): void {
  console.log(JSON.stringify({ event, ts: Date.now(), ...fields }));
}

function toErrorResponse(err: unknown): Response {
  if (err instanceof BuckliteError) {
    logJson("bucklite_error", { code: err.code, message: err.message });
    return Response.json({ error: err.code, message: err.message }, { status: errorStatus(err.code) });
  }
  const message = err instanceof Error ? err.message : String(err);
  logJson("internal_error", { message });
  return Response.json({ error: "ERR_INTERNAL", message }, { status: 500 });
}

function toResponseBody(data: Uint8Array): ArrayBuffer {
  return data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer;
}

function decodeVfsPath(pathname: string, prefix: string): string {
  const rest = pathname.slice(prefix.length);
  const decoded = decodeURIComponent(rest);
  return decoded.startsWith("/") ? decoded : `/${decoded}`;
}

export class VaultWriter extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS _writer_audit (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          op TEXT NOT NULL,
          target TEXT NOT NULL,
          created_at INTEGER NOT NULL
        )
      `);
    });
  }

  private recordAudit(op: string, target: string): void {
    this.ctx.storage.sql.exec(
      "INSERT INTO _writer_audit (op, target, created_at) VALUES (?, ?, ?)",
      op,
      target,
      Date.now(),
    );
  }

  async writeFile(path: string, data: ArrayBuffer, mimeType?: string): Promise<FileStat> {
    const vault = await openVault({
      bucket: this.env.BUCKET,
      hydration: "on_demand",
      maxCacheBytes: WORKER_CACHE_BYTES,
      nodeId: "do-primary",
    });
    try {
      const stat = await vault.fs.writeFile(path, new Uint8Array(data), {
        mimeType,
        createParents: true,
      });
      await vault.sync();
      this.recordAudit("writeFile", path);
      return stat;
    } finally {
      await vault.close();
    }
  }

  async mkdir(path: string, recursive = true): Promise<FileStat> {
    const vault = await openVault({
      bucket: this.env.BUCKET,
      hydration: "on_demand",
      maxCacheBytes: WORKER_CACHE_BYTES,
      nodeId: "do-primary",
    });
    try {
      const stat = await vault.fs.mkdir(path, { recursive });
      await vault.sync();
      this.recordAudit("mkdir", path);
      return stat;
    } finally {
      await vault.close();
    }
  }

  async rename(oldPath: string, newPath: string): Promise<void> {
    const vault = await openVault({
      bucket: this.env.BUCKET,
      hydration: "on_demand",
      maxCacheBytes: WORKER_CACHE_BYTES,
      nodeId: "do-primary",
    });
    try {
      await vault.fs.rename(oldPath, newPath);
      await vault.sync();
      this.recordAudit("rename", `${oldPath}->${newPath}`);
    } finally {
      await vault.close();
    }
  }

  async unlink(path: string): Promise<void> {
    const vault = await openVault({
      bucket: this.env.BUCKET,
      hydration: "on_demand",
      maxCacheBytes: WORKER_CACHE_BYTES,
      nodeId: "do-primary",
    });
    try {
      await vault.fs.unlink(path);
      await vault.sync();
      this.recordAudit("unlink", path);
    } finally {
      await vault.close();
    }
  }

  async execute(sql: string, params?: SqlParam[]): Promise<{ rowsAffected: number; lastInsertRowid: number }> {
    const vault = await openVault({
      bucket: this.env.BUCKET,
      hydration: "on_demand",
      maxCacheBytes: WORKER_CACHE_BYTES,
      nodeId: "do-primary",
    });
    try {
      const res = params && params.length > 0
        ? await vault.db.execute(sql, params)
        : await vault.db.executeBatch(sql).then(() => ({ rowsAffected: 0, lastInsertRowid: 0 }));
      await vault.sync();
      this.recordAudit("execute", sql.slice(0, 80));
      return res;
    } finally {
      await vault.close();
    }
  }

  async compactAndGC(opts?: GcOptions): Promise<GcResult> {
    const vault = await openVault({
      bucket: this.env.BUCKET,
      hydration: "on_demand",
      maxCacheBytes: WORKER_CACHE_BYTES,
      nodeId: "do-primary",
    });
    try {
      const res = await vault.compactAndGC(opts);
      this.recordAudit("compactAndGC", String(res.deletedChunks));
      return res;
    } finally {
      await vault.close();
    }
  }
}

export default {
  async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const { pathname } = url;

    try {
      if (request.method === "GET" && pathname === "/health") {
        return Response.json({ ok: true, service: "bucklite-worker-example" });
      }

      // Write routes go through the single-writer Durable Object primary.
      const writer = env.VAULT_WRITER.getByName("primary");

      if (request.method === "PUT" && pathname.startsWith("/files/")) {
        const vfsPath = decodeVfsPath(pathname, "/files");
        const bytes = await request.arrayBuffer();
        const mime = request.headers.get("content-type") ?? undefined;
        const stat = await writer.writeFile(vfsPath, bytes, mime);
        return Response.json(stat, { status: 201 });
      }

      if (request.method === "POST" && pathname === "/mkdir") {
        const body = (await request.json()) as { path: string; recursive?: boolean };
        const stat = await writer.mkdir(body.path, body.recursive ?? true);
        return Response.json(stat, { status: 201 });
      }

      if (request.method === "POST" && pathname === "/rename") {
        const body = (await request.json()) as { oldPath: string; newPath: string };
        await writer.rename(body.oldPath, body.newPath);
        return Response.json({ ok: true });
      }

      if (request.method === "DELETE" && pathname.startsWith("/files/")) {
        const vfsPath = decodeVfsPath(pathname, "/files");
        await writer.unlink(vfsPath);
        return Response.json({ ok: true });
      }

      if (request.method === "POST" && pathname === "/execute") {
        const body = (await request.json()) as { sql: string; params?: SqlParam[] };
        const res = await writer.execute(body.sql, body.params);
        return Response.json(res);
      }

      if (request.method === "POST" && pathname === "/compact") {
        const opts = (await request.json().catch(() => ({}))) as GcOptions;
        const res = await writer.compactAndGC(opts);
        return Response.json(res);
      }

      // Read routes execute directly in the stateless Worker on-demand from R2.
      if (
        request.method === "GET" &&
        (pathname.startsWith("/files/") ||
          pathname.startsWith("/range/") ||
          pathname.startsWith("/stat/") ||
          pathname.startsWith("/readdir/") ||
          pathname === "/query")
      ) {
        const vault = await openVault({
          bucket: env.BUCKET,
          readOnly: true,
          hydration: "on_demand",
          maxCacheBytes: WORKER_CACHE_BYTES,
          nodeId: "worker-reader",
        });
        try {
          if (pathname.startsWith("/files/")) {
            const vfsPath = decodeVfsPath(pathname, "/files");
            const data = await vault.fs.readFile(vfsPath);
            const stat = await vault.fs.stat(vfsPath);
            return new Response(toResponseBody(data), {
              headers: {
                "content-type": stat?.mimeType ?? "application/octet-stream",
              },
            });
          }

          if (pathname.startsWith("/range/")) {
            const vfsPath = decodeVfsPath(pathname, "/range");
            const offset = Number(url.searchParams.get("offset") ?? "0");
            const length = Number(url.searchParams.get("length") ?? "0");
            const data = await vault.fs.readRange(vfsPath, offset, length);
            return new Response(toResponseBody(data), {
              headers: { "content-type": "application/octet-stream" },
            });
          }

          if (pathname.startsWith("/stat/")) {
            const vfsPath = decodeVfsPath(pathname, "/stat");
            const stat = await vault.fs.stat(vfsPath);
            if (!stat) {
              return Response.json({ error: "ERR_NOT_FOUND", message: vfsPath }, { status: 404 });
            }
            return Response.json(stat);
          }

          if (pathname.startsWith("/readdir/")) {
            const vfsPath = decodeVfsPath(pathname, "/readdir");
            const entries = await vault.fs.readdir(vfsPath);
            return Response.json(entries);
          }

          const sql = url.searchParams.get("sql") ?? "";
          if (!sql) {
            return Response.json(
              { error: "ERR_INVALID_INPUT", message: "missing sql query parameter" },
              { status: 400 },
            );
          }
          const rows = await vault.db.query(sql);
          return Response.json(rows);
        } finally {
          await vault.close();
        }
      }

      return Response.json({ error: "ERR_NOT_FOUND", message: `no route for ${pathname}` }, { status: 404 });
    } catch (err) {
      return toErrorResponse(err);
    }
  },
} satisfies ExportedHandler<Env>;
