import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";

const port = 18787 + Math.floor(Math.random() * 1000);
const baseUrl = `http://127.0.0.1:${port}`;

const child = spawn(
  "pnpm",
  ["--filter", "bucklite-worker-example", "exec", "wrangler", "dev", "--local", "--port", String(port)],
  { stdio: ["ignore", "pipe", "pipe"] },
);

let logs = "";
child.stdout.on("data", (d) => {
  logs += d.toString();
});
child.stderr.on("data", (d) => {
  logs += d.toString();
});

async function waitForHealth() {
  for (let i = 0; i < 60; i += 1) {
    try {
      const res = await fetch(`${baseUrl}/health`);
      if (res.ok) return;
    } catch {
      // Not listening yet.
    }
    if (child.exitCode !== null) {
      throw new Error(`wrangler dev exited early (${child.exitCode}):\n${logs}`);
    }
    await sleep(500);
  }
  throw new Error(`timed out waiting for wrangler dev:\n${logs}`);
}

try {
  await waitForHealth();
  console.log(`wrangler dev ready at ${baseUrl}`);

  // 1. Write file through Durable Object primary.
  const payload = "Cloudflare Worker + R2 + Durable Object + Bucklite WASM!";
  const putRes = await fetch(`${baseUrl}/files/docs/hello.txt`, {
    method: "PUT",
    headers: { "content-type": "text/plain" },
    body: payload,
  });
  assert.equal(putRes.status, 201, await putRes.clone().text());

  // 2. Read full file from stateless Worker on-demand.
  const getRes = await fetch(`${baseUrl}/files/docs/hello.txt`);
  assert.equal(getRes.status, 200);
  assert.equal(await getRes.text(), payload);

  // 3. Range read from stateless Worker.
  const rangeRes = await fetch(`${baseUrl}/range/docs/hello.txt?offset=11&length=6`);
  assert.equal(rangeRes.status, 200);
  assert.equal(await rangeRes.text(), "Worker");

  // 4. SQLite write via DO + read via stateless Worker.
  const ddlRes = await fetch(`${baseUrl}/execute`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      sql: "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
    }),
  });
  assert.equal(ddlRes.status, 200, await ddlRes.clone().text());

  const insRes = await fetch(`${baseUrl}/execute`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      sql: "INSERT OR REPLACE INTO notes (id, body) VALUES (?, ?)",
      params: [1, "written-by-do"],
    }),
  });
  assert.equal(insRes.status, 200, await insRes.clone().text());

  const queryRes = await fetch(`${baseUrl}/query?sql=${encodeURIComponent("SELECT body FROM notes WHERE id = 1")}`);
  assert.equal(queryRes.status, 200, await queryRes.clone().text());
  const rows = await queryRes.json();
  assert.equal(rows[0].body, "written-by-do");

  // 5. Rename, readdir, stat, unlink, compact+GC.
  const mkdirRes = await fetch(`${baseUrl}/mkdir`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ path: "/archive", recursive: true }),
  });
  assert.equal(mkdirRes.status, 201);

  const renameRes = await fetch(`${baseUrl}/rename`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ oldPath: "/docs/hello.txt", newPath: "/archive/hello.txt" }),
  });
  assert.equal(renameRes.status, 200);

  const readdirRes = await fetch(`${baseUrl}/readdir/archive`);
  assert.equal(readdirRes.status, 200);
  const entries = await readdirRes.json();
  assert.equal(entries.length, 1);
  assert.equal(entries[0].name, "hello.txt");

  const delRes = await fetch(`${baseUrl}/files/archive/hello.txt`, { method: "DELETE" });
  assert.equal(delRes.status, 200);

  const statAfterDel = await fetch(`${baseUrl}/stat/archive/hello.txt`);
  assert.equal(statAfterDel.status, 404);

  // Verify BuckliteError identity maps missing file reads to HTTP 404 (not 500).
  const missingFileRes = await fetch(`${baseUrl}/files/archive/does-not-exist.txt`);
  assert.equal(missingFileRes.status, 404, await missingFileRes.clone().text());
  const missingBody = await missingFileRes.json();
  assert.equal(missingBody.error, "ERR_NOT_FOUND");

  const compactRes = await fetch(`${baseUrl}/compact`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ forceCompaction: true, retentionWindowMs: 0, gracePeriodMs: 0 }),
  });
  assert.equal(compactRes.status, 200, await compactRes.clone().text());
  const gc = await compactRes.json();
  assert.equal(gc.compacted, true);

  console.log("PASS: Cloudflare Worker + Durable Object + R2 end-to-end verification!");
} finally {
  child.kill("SIGTERM");
  await sleep(300);
  if (child.exitCode === null) {
    child.kill("SIGKILL");
  }
}
