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
const runtimeTag = typeof globalThis.Bun !== "undefined" ? "bun" : "node";
const basePrefix = `crash-conc-${runtimeTag}-${runId}`;

async function waitForMinio() {
  const res = await fetch(`${endpoint}/minio/health/live`);
  if (!res.ok) throw new Error(`MinIO not healthy: HTTP ${res.status}`);
}

await waitForMinio();
console.log(`Connected to MinIO (${endpoint}, runtime=${runtimeTag}, prefix=${basePrefix})`);

// 1. 5-writer concurrent CAS race
console.log("\n[1/4] 5-writer concurrent CAS race");
const raceUri = `s3://${bucketName}/${basePrefix}-race`;
const seed = await openVault({
  bucket: raceUri,
  endpoint,
  region,
  credentials,
  syncMode: "single_writer",
  nodeId: "race-seed",
});
await seed.db.executeBatch("CREATE TABLE winners (round INTEGER PRIMARY KEY, writer TEXT NOT NULL);");
await seed.sync();
await seed.close();

const writers = await Promise.all(
  Array.from({ length: 5 }, (_, i) =>
    openVault({
      bucket: raceUri,
      endpoint,
      region,
      credentials,
      syncMode: "single_writer",
      hydration: "on_demand",
      nodeId: `race-w${i}`,
    }),
  ),
);

await Promise.all(
  writers.map((w, i) => w.db.execute("INSERT INTO winners (round, writer) VALUES (1, ?)", [`w${i}`])),
);
const outcomes = await Promise.allSettled(writers.map((w) => w.sync()));
const fulfilled = outcomes.filter((o) => o.status === "fulfilled");
const fenced = outcomes.filter(
  (o) => o.status === "rejected" && o.reason instanceof BuckliteError && o.reason.code === "ERR_FENCED",
);
assert.equal(fulfilled.length, 1, `expected exactly 1 winner, got ${fulfilled.length}`);
assert.equal(fenced.length, 4, `expected exactly 4 ERR_FENCED, got ${fenced.length}`);
await Promise.all(writers.map((w) => w.close()));

const verifyRace = await openVault({
  bucket: raceUri,
  endpoint,
  region,
  credentials,
  readOnly: true,
  hydration: "on_demand",
});
const winnerRows = await verifyRace.db.query("SELECT round, writer FROM winners");
assert.equal(winnerRows.length, 1);
await verifyRace.close();
console.log(`PASS: 1 winner (${winnerRows[0].writer}), 4 fenced with ERR_FENCED`);

// 2. Crash durability: manual vs sync_on_commit
console.log("\n[2/4] Durability: manual vs sync_on_commit across abrupt close");
const manualUri = `s3://${bucketName}/${basePrefix}-manual`;
const wManual = await openVault({
  bucket: manualUri,
  endpoint,
  region,
  credentials,
  durability: "manual",
  nodeId: "dur-manual",
});
await wManual.db.executeBatch("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT);");
await wManual.sync();
await wManual.db.execute("INSERT INTO t (id, val) VALUES (1, 'lost-on-crash')");
await wManual.close(); // abrupt close without sync()

const rManual = await openVault({ bucket: manualUri, endpoint, region, credentials, readOnly: true });
assert.equal((await rManual.db.query("SELECT id FROM t")).length, 0);
await rManual.close();

const socUri = `s3://${bucketName}/${basePrefix}-soc`;
const wSoc = await openVault({
  bucket: socUri,
  endpoint,
  region,
  credentials,
  durability: "sync_on_commit",
  nodeId: "dur-soc",
});
await wSoc.db.executeBatch("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT);");
await wSoc.db.execute("INSERT INTO t (id, val) VALUES (1, 'survived')");
await wSoc.close(); // no explicit sync() needed

const rSoc = await openVault({ bucket: socUri, endpoint, region, credentials, readOnly: true });
assert.deepEqual(await rSoc.db.query("SELECT id, val FROM t"), [{ id: 1, val: "survived" }]);
await rSoc.close();
console.log("PASS: manual lost uncommitted write; sync_on_commit persisted without explicit sync()");

// 3. Encrypted MinIO vault + multi-frame VFS range read + key rejection
console.log("\n[3/4] Encrypted MinIO vault (BKE1 AES-256-GCM)");
const encUri = `s3://${bucketName}/${basePrefix}-enc`;
const keyHex = "55".repeat(32);
const wrongKeyHex = "66".repeat(32);
const secret = new TextEncoder().encode("MINIO_BKE1_SECRET_PAYLOAD");
const bigBuf = new Uint8Array(160 * 1024).fill(0x7e);
bigBuf.set(secret, 70_000);

const encW = await openVault({
  bucket: encUri,
  endpoint,
  region,
  credentials,
  encryptionKey: keyHex,
  encryptionKeyId: "minio-k1",
  nodeId: "enc-w",
});
await encW.db.executeBatch("CREATE TABLE secrets (id INTEGER PRIMARY KEY, msg TEXT);");
await encW.db.execute("INSERT INTO secrets (id, msg) VALUES (1, 'top-secret')");
await encW.fs.writeFile("/secret.bin", bigBuf);
await encW.sync();
await encW.close();

await assert.rejects(() => openVault({ bucket: encUri, endpoint, region, credentials, readOnly: true }));
await assert.rejects(() =>
  openVault({ bucket: encUri, endpoint, region, credentials, encryptionKey: wrongKeyHex, readOnly: true }),
);

const encR = await openVault({
  bucket: encUri,
  endpoint,
  region,
  credentials,
  encryptionKey: keyHex,
  readOnly: true,
  hydration: "on_demand",
});
assert.deepEqual(await encR.db.query("SELECT msg FROM secrets"), [{ msg: "top-secret" }]);
const gotRange = await encR.fs.readRange("/secret.bin", 70_000, secret.byteLength);
assert.deepEqual(gotRange, secret);
await encR.close();
console.log("PASS: encrypted MinIO SQL + multi-frame range read + missing/wrong key rejection");

// 4. PITR restore over MinIO
console.log("\n[4/4] Point-in-time restore over MinIO");
const pitrUri = `s3://${bucketName}/${basePrefix}-pitr`;
const pitrW = await openVault({ bucket: pitrUri, endpoint, region, credentials, nodeId: "pitr-w" });
await pitrW.db.executeBatch("CREATE TABLE docs (id INTEGER PRIMARY KEY, label TEXT);");
await pitrW.db.execute("INSERT INTO docs (id, label) VALUES (1, 'v1')");
await pitrW.fs.writeFile("/doc.txt", new TextEncoder().encode("v1"));
const s1 = await pitrW.sync();
await new Promise((r) => setTimeout(r, 20));

await pitrW.db.execute("INSERT INTO docs (id, label) VALUES (2, 'v2')");
await pitrW.fs.writeFile("/doc.txt", new TextEncoder().encode("v2"));
await pitrW.sync();
const t2 = Date.now();
await new Promise((r) => setTimeout(r, 20));

await pitrW.db.execute("DELETE FROM docs WHERE id = 1");
await pitrW.fs.unlink("/doc.txt");
await pitrW.sync();

const pts = await pitrW.listRestorePoints();
assert.ok(pts.length >= 3);
await pitrW.restore({ txid: s1.currentTxId });
assert.deepEqual(await pitrW.db.query("SELECT id, label FROM docs"), [{ id: 1, label: "v1" }]);
assert.equal(new TextDecoder().decode(await pitrW.fs.readFile("/doc.txt")), "v1");

await pitrW.restore({ timestampMs: t2 });
assert.equal((await pitrW.db.query("SELECT id FROM docs")).length, 2);
assert.equal(new TextDecoder().decode(await pitrW.fs.readFile("/doc.txt")), "v2");
await pitrW.close();
console.log("PASS: MinIO PITR restore verified for both txid and timestampMs");

console.log(`\nALL 4 MINIO CRASH/CONCURRENCY/ENCRYPTION/PITR CHECKS PASSED (${runtimeTag})!`);
