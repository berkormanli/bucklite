import {
  MetricsObjectStore,
  R2ObjectStore,
  openVault,
  type R2BucketLike,
} from "bucklite/workers";

interface SeedObject {
  key: string;
  dataBase64: string;
}

function base64ToBytes(b64: string): Uint8Array {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i += 1) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

function deterministicPattern(offset: number, length: number): Uint8Array {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i += 1) {
    out[i] = ((offset + i) * 31 + 7) & 0xff;
  }
  return out;
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i += 1) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export default {
  async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    try {
      if (request.method === "GET" && url.pathname === "/health") {
        return Response.json({ ok: true });
      }

      if (request.method === "POST" && url.pathname === "/__seed") {
        const body = (await request.json()) as {
          prefix?: string;
          clear?: boolean;
          objects: SeedObject[];
        };
        if (body.clear) {
          const listed = await env.BUCKET.list({ prefix: body.prefix ?? "" });
          if (listed.objects.length > 0) {
            await env.BUCKET.delete(listed.objects.map((o) => o.key));
          }
        }
        for (const obj of body.objects) {
          const bytes = base64ToBytes(obj.dataBase64);
          await env.BUCKET.put(obj.key, bytes);
        }
        return Response.json({ ok: true, seeded: body.objects.length });
      }

      if (request.method === "POST" && url.pathname === "/__verify") {
        const body = (await request.json()) as { prefix?: string };
        const prefix = body.prefix ?? "interop";
        const store = new MetricsObjectStore(new R2ObjectStore(env.BUCKET as unknown as R2BucketLike));
        const vault = await openVault({
          bucket: store,
          prefix,
          readOnly: true,
          hydration: "on_demand",
          maxCacheBytes: 32 * 1024 * 1024,
          nodeId: "worker-conformance",
        });
        try {
          const rows = await vault.db.query<{ id: number; writer: string; note: string }>(
            "SELECT id, writer, note FROM ledger ORDER BY id",
          );
          const readme = new TextDecoder().decode(await vault.fs.readFile("/shared/readme.txt"));
          const nodeNote = new TextDecoder().decode(
            await vault.fs.readFile("/shared/node_note.txt"),
          );
          const range = await vault.fs.readRange("/shared/payload.bin", 20000, 1024);
          const expected = deterministicPattern(20000, 1024);
          const rangeMatches = bytesEqual(range, expected);
          const metrics = store.snapshot();

          return Response.json({
            ok: true,
            rows,
            readme,
            nodeNote,
            rangeMatches,
            metrics,
          });
        } finally {
          await vault.close();
        }
      }

      if (request.method === "POST" && url.pathname === "/__verify_mode_b") {
        const body = (await request.json()) as { prefix?: string };
        const prefix = body.prefix ?? `worker-modeb-${Date.now()}`;
        const r2 = env.BUCKET as unknown as R2BucketLike;
        const nA = await openVault({
          bucket: r2,
          prefix,
          syncMode: "multi_writer",
          vfsConflictPolicy: "conflict_copy",
          nodeId: "worker-node-a",
        });
        const nB = await openVault({
          bucket: r2,
          prefix,
          syncMode: "multi_writer",
          vfsConflictPolicy: "conflict_copy",
          nodeId: "worker-node-b",
        });
        try {
          const ddl = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);";
          await nA.db.executeBatch(ddl);
          await nA.db.enableMultiWriterTable("notes");
          await nB.db.executeBatch(ddl);
          await nB.db.enableMultiWriterTable("notes");

          await nA.db.execute("INSERT INTO notes (id, body) VALUES (?, ?)", [1, "from-worker-a"]);
          await nA.fs.writeFile("/shared/clash.txt", new TextEncoder().encode("A"));
          await nB.db.execute("INSERT INTO notes (id, body) VALUES (?, ?)", [2, "from-worker-b"]);
          await nB.fs.writeFile("/shared/clash.txt", new TextEncoder().encode("B"));

          await nA.sync();
          await nB.sync();
          await nA.sync();

          const rowsA = await nA.db.query<{ id: number; body: string }>(
            "SELECT id, body FROM notes ORDER BY id",
          );
          const rowsB = await nB.db.query<{ id: number; body: string }>(
            "SELECT id, body FROM notes ORDER BY id",
          );
          const filesA = (await nA.fs.readdir("/shared")).map((f) => f.name).sort();
          const filesB = (await nB.fs.readdir("/shared")).map((f) => f.name).sort();
          return Response.json({
            ok: true,
            rowsA,
            rowsB,
            filesA,
            filesB,
          });
        } finally {
          await nA.close();
          await nB.close();
        }
      }

      return Response.json({ error: "not_found" }, { status: 404 });
    } catch (err) {
      return Response.json(
        { ok: false, error: err instanceof Error ? err.message : String(err) },
        { status: 500 },
      );
    }
  },
} satisfies ExportedHandler<Env>;
