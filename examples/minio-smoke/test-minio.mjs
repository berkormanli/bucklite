import assert from "node:assert/strict";
import { BuckliteError, openVault } from "bucklite";

const endpoint = process.env.BUCKLITE_TEST_ENDPOINT ?? "http://127.0.0.1:9000";
const bucketName = process.env.BUCKLITE_TEST_BUCKET ?? "bucklite-dev";
const region = process.env.AWS_REGION ?? "us-east-1";
const credentials = {
  accessKeyId: process.env.AWS_ACCESS_KEY_ID ?? "minioadmin",
  secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY ?? "minioadmin",
};

const runId = Date.now();
const modeAPrefix = `smoke-modea-${runId}`;
const modeBPrefix = `smoke-modeb-${runId}`;
const modeAUri = `s3://${bucketName}/${modeAPrefix}`;
const modeBUri = `s3://${bucketName}/${modeBPrefix}`;

function deterministicBytes(length) {
  const buf = new Uint8Array(length);
  for (let i = 0; i < length; i += 1) {
    buf[i] = (i * 31 + 7) & 0xff;
  }
  return buf;
}

async function waitForMinio() {
  try {
    const res = await fetch(`${endpoint}/minio/health/live`);
    if (!res.ok) {
      throw new Error(`HTTP ${res.status}`);
    }
  } catch (err) {
    throw new Error(
      `MinIO is not reachable at ${endpoint} (${err instanceof Error ? err.message : err}).\n` +
        `Start it first with: pnpm minio:up`,
    );
  }
}

await waitForMinio();
console.log(`Connected to MinIO at ${endpoint} (bucket: ${bucketName})`);

// 1. Mode A Write & Sync (Writer A)
console.log(`\n[1/5] Mode A write & sync -> ${modeAUri}`);
const payload = deterministicBytes(256 * 1024); // 4 chunks at 64 KiB
const writerA = await openVault({
  bucket: modeAUri,
  endpoint,
  region,
  credentials,
  syncMode: "single_writer",
  hydration: "background",
  fsChunkSize: 65536,
  nodeId: "minio-writer-a",
});

await writerA.fs.writeFile("/docs/hello.txt", new TextEncoder().encode("hello real MinIO!"), {
  mimeType: "text/plain",
});
await writerA.fs.writeFile("/data/sample.bin", payload, {
  mimeType: "application/octet-stream",
});
await writerA.fs.writeFile("/tmp/ephemeral.bin", new Uint8Array(4096).fill(0xab));
await writerA.db.executeBatch(
  "CREATE TABLE notes (id INTEGER PRIMARY KEY, author TEXT NOT NULL, body TEXT NOT NULL);",
);
await writerA.db.execute(
  "INSERT INTO notes (id, author, body) VALUES (?, ?, ?)",
  [1, "writer-a", "initial MinIO commit"],
);
const syncA = await writerA.sync();
assert.ok(syncA.pushedTxCount >= 1);
console.log(`PASS: pushed_tx_count=${syncA.pushedTxCount}, current_tx_id=${syncA.currentTxId}`);

// 2. Stateless On-Demand Read (Reader)
console.log("\n[2/5] On-demand read-only verification");
const reader = await openVault({
  bucket: modeAUri,
  endpoint,
  region,
  credentials,
  readOnly: true,
  hydration: "on_demand",
  nodeId: "minio-reader",
});
try {
  const hello = new TextDecoder().decode(await reader.fs.readFile("/docs/hello.txt"));
  assert.equal(hello, "hello real MinIO!");

  const range = await reader.fs.readRange("/data/sample.bin", 70000, 4096);
  assert.deepEqual(range, payload.subarray(70000, 74096));

  const rows = await reader.db.query("SELECT id, author, body FROM notes ORDER BY id");
  assert.deepEqual(rows, [{ id: 1, author: "writer-a", body: "initial MinIO commit" }]);

  await assert.rejects(
    () => reader.fs.writeFile("/should-fail.txt", new Uint8Array([1])),
    (err) => err instanceof BuckliteError && err.code === "ERR_READ_ONLY",
  );
  console.log("PASS: full read, 4 KiB range read, SQL query, and ERR_READ_ONLY verified");
} finally {
  await reader.close();
}

// 3. Real MinIO CAS Fencing (If-Match -> 412 -> ERR_FENCED)
console.log("\n[3/5] Real MinIO CAS fencing check (If-Match -> 412)");
const writerB = await openVault({
  bucket: modeAUri,
  endpoint,
  region,
  credentials,
  syncMode: "single_writer",
  hydration: "on_demand",
  nodeId: "minio-writer-b",
});
await writerB.db.execute(
  "INSERT INTO notes (id, author, body) VALUES (?, ?, ?)",
  [2, "writer-b", "advanced head.json on MinIO"],
);
await writerB.fs.unlink("/tmp/ephemeral.bin");
await writerB.sync();

// Stale Writer A attempts to commit against the outdated ETag.
await writerA.db.execute(
  "INSERT INTO notes (id, author, body) VALUES (?, ?, ?)",
  [3, "writer-a", "stale write that must be fenced"],
);
await assert.rejects(
  () => writerA.sync(),
  (err) => err instanceof BuckliteError && err.code === "ERR_FENCED",
);
await writerA.close();
console.log("PASS: stale writer fenced with ERR_FENCED by MinIO conditional PUT");

// 4. Compaction & Chunk GC
console.log("\n[4/5] Compaction & chunk GC");
const gc = await writerB.compactAndGC({
  forceCompaction: true,
  retentionWindowMs: 0,
  gracePeriodMs: 0,
});
assert.equal(gc.compacted, true);
await writerB.close();
console.log(
  `PASS: compacted=${gc.compacted} deletedSegments=${gc.deletedSegments} deletedChunks=${gc.deletedChunks} reclaimedBytes=${gc.reclaimedBytes}`,
);

// 5. Mode B Multi-Writer Convergence
console.log(`\n[5/5] Mode B multi-writer convergence -> ${modeBUri}`);
const nodeA = await openVault({
  bucket: modeBUri,
  endpoint,
  region,
  credentials,
  syncMode: "multi_writer",
  nodeId: "minio-node-a",
});
const nodeB = await openVault({
  bucket: modeBUri,
  endpoint,
  region,
  credentials,
  syncMode: "multi_writer",
  nodeId: "minio-node-b",
});
try {
  const ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);";
  await nodeA.db.executeBatch(ddl);
  await nodeA.db.enableMultiWriterTable("items");
  await nodeB.db.executeBatch(ddl);
  await nodeB.db.enableMultiWriterTable("items");

  await nodeA.db.execute("INSERT INTO items (id, label) VALUES (?, ?)", [1, "from-node-a"]);
  await nodeA.fs.writeFile("/shared/a.txt", new TextEncoder().encode("A"));
  await nodeB.db.execute("INSERT INTO items (id, label) VALUES (?, ?)", [2, "from-node-b"]);
  await nodeB.fs.writeFile("/shared/b.txt", new TextEncoder().encode("B"));

  await nodeA.sync();
  await nodeB.sync();
  await nodeA.sync();

  const expectedRows = [
    { id: 1, label: "from-node-a" },
    { id: 2, label: "from-node-b" },
  ];
  assert.deepEqual(await nodeA.db.query("SELECT id, label FROM items ORDER BY id"), expectedRows);
  assert.deepEqual(await nodeB.db.query("SELECT id, label FROM items ORDER BY id"), expectedRows);
  assert.equal(new TextDecoder().decode(await nodeA.fs.readFile("/shared/b.txt")), "B");
  assert.equal(new TextDecoder().decode(await nodeB.fs.readFile("/shared/a.txt")), "A");
  console.log("PASS: Mode B nodes converged identically over MinIO");
} finally {
  await nodeA.close();
  await nodeB.close();
}

console.log("\nALL 5 MINIO SMOKE CHECKS PASSED!");
console.log(`  Mode A prefix: ${modeAPrefix}`);
console.log(`  Mode B prefix: ${modeBPrefix}`);
console.log("  MinIO Console: http://127.0.0.1:9001 (minioadmin / minioadmin)");
