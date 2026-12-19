import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startS3MockServer } from "./s3_mock_server.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "..");

function runCmd(cmd, args, opts = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, {
      cwd: opts.cwd ?? repoRoot,
      env: { ...process.env, ...(opts.env ?? {}) },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString();
      if (opts.stream !== false) process.stdout.write(d);
    });
    child.stderr.on("data", (d) => {
      stderr += d.toString();
      if (opts.stream !== false) process.stderr.write(d);
    });
    child.on("error", reject);
    child.on("close", (code) => {
      if (code !== 0) {
        reject(new Error(`${cmd} ${args.join(" ")} exited ${code}\n${stdout}\n${stderr}`));
      } else {
        resolve({ stdout, stderr });
      }
    });
  });
}

async function waitForHealth(baseUrl, child, getLogs) {
  for (let i = 0; i < 60; i += 1) {
    try {
      const res = await fetch(`${baseUrl}/health`);
      if (res.ok) return;
    } catch {
      // Not ready yet.
    }
    if (child.exitCode !== null) {
      throw new Error(`wrangler dev exited early (${child.exitCode}):\n${getLogs()}`);
    }
    await sleep(500);
  }
  throw new Error(`timed out waiting for conformance worker at ${baseUrl}:\n${getLogs()}`);
}

const bucketName = "conformance-bucket";
const prefix = "interop";
const s3Uri = `s3://${bucketName}/${prefix}`;
const pythonBin = path.join(repoRoot, "bindings/python/.venv/bin/python");

const s3 = await startS3MockServer(0);
console.log(`S3 mock server started at ${s3.url}`);

let workerProc = null;
try {
  // Stage 1: Rust CLI writes ledger row 1 + /shared/readme.txt + 64 KiB /shared/payload.bin.
  console.log("\n=== Stage 1: Rust writes ===");
  await runCmd("cargo", [
    "run",
    "--quiet",
    "-p",
    "bucklite-cli",
    "--",
    "exec",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
    "--node-id",
    "rust-conformance",
    "--sql",
    "CREATE TABLE ledger (id INTEGER PRIMARY KEY, writer TEXT NOT NULL, note TEXT NOT NULL); INSERT INTO ledger (id, writer, note) VALUES (1, 'rust', 'initial-from-rust');",
  ]);
  await runCmd("cargo", [
    "run",
    "--quiet",
    "-p",
    "bucklite-cli",
    "--",
    "write-file",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
    "--node-id",
    "rust-conformance",
    "--path",
    "/shared/readme.txt",
    "--text",
    "written-by-rust",
  ]);
  await runCmd("cargo", [
    "run",
    "--quiet",
    "-p",
    "bucklite-cli",
    "--",
    "write-file",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
    "--node-id",
    "rust-conformance",
    "--path",
    "/shared/payload.bin",
    "--pattern-bytes",
    "65536",
  ]);
  console.log("PASS: Stage 1 (Rust)");

  // Stage 2: Python reads & verifies Rust output + golden vectors.
  console.log("\n=== Stage 2: Python reads ===");
  await runCmd(pythonBin, [
    "conformance/steps/step_python.py",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
    "--phase",
    "after-rust",
  ]);

  // Stage 3: Node & Bun append rows + files.
  console.log("\n=== Stage 3a: Node appends ===");
  await runCmd("node", [
    "conformance/steps/step_js_append.mjs",
    "--runtime",
    "node",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
  ]);
  console.log("\n=== Stage 3b: Bun appends ===");
  await runCmd("bun", [
    "conformance/steps/step_js_append.mjs",
    "--runtime",
    "bun",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
  ]);

  // Stage 4: Cloudflare Worker queries on-demand over exact wire bytes in R2.
  console.log("\n=== Stage 4: Cloudflare Worker queries on-demand ===");
  const exportRes = await fetch(
    `${s3.url}/__admin/export?bucket=${encodeURIComponent(bucketName)}&prefix=${encodeURIComponent(prefix + "/")}`,
  );
  assert.equal(exportRes.status, 200);
  const exported = await exportRes.json();
  assert.ok(exported.objects.length > 0, "expected wire-format objects to export");

  const workerPort = 18880 + Math.floor(Math.random() * 800);
  const workerUrl = `http://127.0.0.1:${workerPort}`;
  let workerLogs = "";
  workerProc = spawn(
    "pnpm",
    [
      "--filter",
      "bucklite-conformance-worker",
      "exec",
      "wrangler",
      "dev",
      "--local",
      "--port",
      String(workerPort),
    ],
    { cwd: repoRoot, stdio: ["ignore", "pipe", "pipe"] },
  );
  workerProc.stdout.on("data", (d) => {
    workerLogs += d.toString();
  });
  workerProc.stderr.on("data", (d) => {
    workerLogs += d.toString();
  });

  await waitForHealth(workerUrl, workerProc, () => workerLogs);

  const seedRes = await fetch(`${workerUrl}/__seed`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      prefix: `${prefix}/`,
      clear: true,
      objects: exported.objects.map((o) => ({ key: o.key, dataBase64: o.dataBase64 })),
    }),
  });
  assert.equal(seedRes.status, 200, await seedRes.clone().text());

  const verifyRes = await fetch(`${workerUrl}/__verify`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ prefix }),
  });
  assert.equal(verifyRes.status, 200, await verifyRes.clone().text());
  const verified = await verifyRes.json();
  assert.equal(verified.ok, true);
  assert.deepEqual(verified.rows, [
    { id: 1, writer: "rust", note: "initial-from-rust" },
    { id: 2, writer: "node", note: "appended-by-node" },
    { id: 3, writer: "bun", note: "appended-by-bun" },
  ]);
  assert.equal(verified.readme, "written-by-rust");
  assert.equal(verified.nodeNote, "hello-from-node");
  assert.equal(verified.rangeMatches, true);
  assert.ok(verified.metrics.getRangeCount > 0, `expected getRangeCount > 0, got ${JSON.stringify(verified.metrics)}`);
  console.log(
    `PASS: Cloudflare Worker queried 3 rows + range-read payload (getRangeCount=${verified.metrics.getRangeCount})`,
  );

  // Verify Mode B multi-writer + conflict_copy directly inside real workerd + R2!
  const modeBRes = await fetch(`${workerUrl}/__verify_mode_b`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ prefix: `worker-modeb-${Date.now()}` }),
  });
  assert.equal(modeBRes.status, 200, await modeBRes.clone().text());
  const modeB = await modeBRes.json();
  assert.equal(modeB.ok, true);
  assert.deepEqual(modeB.rowsA, [
    { id: 1, body: "from-worker-a" },
    { id: 2, body: "from-worker-b" },
  ]);
  assert.deepEqual(modeB.rowsB, modeB.rowsA);
  assert.equal(modeB.filesA.length, 2, `expected conflict_copy to preserve both files: ${JSON.stringify(modeB.filesA)}`);
  assert.deepEqual(modeB.filesB, modeB.filesA);
  console.log(`PASS: Cloudflare Worker Mode B + conflict_copy converged on R2 (${modeB.filesA.join(", ")})`);

  // Stop worker early before Stage 5.
  workerProc.kill("SIGTERM");
  await sleep(200);
  if (workerProc.exitCode === null) workerProc.kill("SIGKILL");
  workerProc = null;

  // Stage 5: Go appends row 4, unlinks temp file, compacts & GCs.
  console.log("\n=== Stage 5: Go compacts & GCs ===");
  await runCmd(
    "go",
    [
      "run",
      ".",
      "--bucket",
      s3Uri,
      "--endpoint",
      s3.url,
      "--bucket-name",
      bucketName,
      "--prefix",
      `${prefix}/`,
    ],
    { cwd: path.join(repoRoot, "conformance/steps/step_go") },
  );

  // Final check: head.json points to a fresh snapshot with empty segments[], and Python reads all 4 rows.
  console.log("\n=== Final Verification: Snapshot & Python read-back ===");
  const finalExportRes = await fetch(
    `${s3.url}/__admin/export?bucket=${encodeURIComponent(bucketName)}&prefix=${encodeURIComponent(prefix + "/")}`,
  );
  const finalExport = await finalExportRes.json();
  const headObj = finalExport.objects.find((o) => o.key === `${prefix}/manifests/head.json`);
  assert.ok(headObj, "missing manifests/head.json after compaction");
  const head = JSON.parse(Buffer.from(headObj.dataBase64, "base64").toString("utf8"));
  assert.ok(head.snapshot && head.snapshot.key.endsWith(".snap"), `expected .snap key in head: ${JSON.stringify(head)}`);
  assert.equal(head.segments.length, 0, `expected empty segments after compaction, got ${JSON.stringify(head.segments)}`);

  await runCmd(pythonBin, [
    "conformance/steps/step_python.py",
    "--bucket",
    s3Uri,
    "--endpoint",
    s3.url,
    "--phase",
    "after-go",
  ]);

  console.log("\nALL 5 RUNTIMES CONFORMANT: Rust -> Python -> Node/Bun -> Cloudflare Worker -> Go!");
} finally {
  if (workerProc && workerProc.exitCode === null) {
    workerProc.kill("SIGTERM");
    await sleep(200);
    if (workerProc.exitCode === null) workerProc.kill("SIGKILL");
  }
  await s3.close();
}
