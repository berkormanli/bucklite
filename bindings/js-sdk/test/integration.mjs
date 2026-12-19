import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openVault, nativeMemoryHelpers, BuckliteError } from "../dist/index.js";
import {
  openVault as openWasmVault,
  MemoryObjectStore,
  MetricsObjectStore,
} from "../dist/wasm.js";

function makeIncompressible(len, seed) {
  const out = new Uint8Array(len);
  let state = BigInt(seed);
  const M = (1n << 64n) - 1n;
  for (let i = 0; i < len; i += 1) {
    state = (state + 0x9e3779b97f4a7c15n) & M;
    let z = state;
    z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & M;
    z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & M;
    out[i] = Number((z ^ (z >> 31n)) & 0xffn);
  }
  return out;
}

function bytesEqual(a, b) {
  assert.equal(a.byteLength, b.byteLength, `byte length mismatch: ${a.byteLength} vs ${b.byteLength}`);
  for (let i = 0; i < a.byteLength; i += 1) {
    if (a[i] !== b[i]) {
      assert.fail(`byte mismatch at offset ${i}: ${a[i]} !== ${b[i]}`);
    }
  }
}

async function expectErrorCode(fn, code) {
  let caught = null;
  try {
    await fn();
  } catch (err) {
    caught = err;
  }
  assert.ok(caught, `expected error with code ${code}, but call succeeded`);
  assert.equal(caught.code, code, `expected ${code}, got ${caught.code}: ${caught.message}`);
}

async function runSuite(label, createPair) {
  console.log(`\n--- Testing ${label} ---`);
  const { openWriter, openReader, backdateChunks, listObjects } = createPair();

  const writer = await openWriter("writer");
  try {
    // 1. VFS multi-chunk write, stat, readdir, readFile, readRange.
    const payload = makeIncompressible(200_000, 0x12345678);
    const stat = await writer.fs.writeFile("/reports/2026/q4.bin", payload, {
      mimeType: "application/octet-stream",
      meta: { quarter: "Q4" },
      createParents: true,
    });
    assert.equal(stat.size, payload.byteLength);
    assert.equal(stat.kind, "file");
    assert.equal(stat.mimeType, "application/octet-stream");
    assert.deepEqual(stat.meta, { quarter: "Q4" });

    bytesEqual(await writer.fs.readFile("/reports/2026/q4.bin"), payload);
    bytesEqual(
      await writer.fs.readRange("/reports/2026/q4.bin", 70_000, 4096),
      payload.subarray(70_000, 74_096),
    );

    // 2. Streaming write & read.
    const streamPayload = makeIncompressible(180_000, 0xabcdef01);
    const ws = writer.fs.openWriteStream("/stream/out.bin");
    const w = ws.getWriter();
    for (let off = 0; off < streamPayload.byteLength; off += 25_000) {
      await w.write(streamPayload.subarray(off, Math.min(off + 25_000, streamPayload.byteLength)));
    }
    await w.close();

    const readChunks = [];
    for await (const ch of writer.fs.openReadStream("/stream/out.bin")) {
      readChunks.push(ch);
    }
    const merged = new Uint8Array(readChunks.reduce((n, c) => n + c.byteLength, 0));
    let pos = 0;
    for (const c of readChunks) {
      merged.set(c, pos);
      pos += c.byteLength;
    }
    bytesEqual(merged, streamPayload);

    // 3. mkdir, rename, readdir, rmdir.
    await writer.fs.mkdir("/archive", { recursive: false });
    await writer.fs.rename("/reports/2026/q4.bin", "/archive/q4.bin");
    assert.equal(await writer.fs.stat("/reports/2026/q4.bin"), null);
    const entries = await writer.fs.readdir("/archive");
    assert.equal(entries.length, 1);
    assert.equal(entries[0].name, "q4.bin");

    // Non-empty rmdir must fail.
    let rmdirErr = null;
    try {
      await writer.fs.rmdir("/stream", { recursive: false });
    } catch (e) {
      rmdirErr = e;
    }
    assert.ok(rmdirErr, "expected non-empty rmdir to fail");

    // 4. SQLite execute, query, queryOne, BLOB round-trip, transaction commit & rollback.
    await writer.db.executeBatch(
      "CREATE TABLE docs (id INTEGER PRIMARY KEY, path TEXT NOT NULL, digest BLOB NOT NULL);",
    );
    const digest = new Uint8Array([1, 2, 3, 250, 251, 255]);
    const execRes = await writer.db.execute(
      "INSERT INTO docs (id, path, digest) VALUES (?, ?, ?)",
      [1, "/archive/q4.bin", digest],
    );
    assert.equal(execRes.rowsAffected, 1);

    await writer.db.transaction(async (tx) => {
      await tx.execute("INSERT INTO docs (id, path, digest) VALUES (?, ?, ?)", [
        2,
        "/stream/out.bin",
        new Uint8Array([9, 8, 7]),
      ]);
    });

    await assert.rejects(
      writer.db.transaction(async (tx) => {
        await tx.execute("INSERT INTO docs (id, path, digest) VALUES (?, ?, ?)", [
          3,
          "/rollback.bin",
          new Uint8Array([0]),
        ]);
        throw new Error("force rollback");
      }),
      /force rollback/,
    );

    const rows = await writer.db.query("SELECT id, path, digest FROM docs ORDER BY id ASC");
    assert.equal(rows.length, 2);
    assert.equal(rows[0].path, "/archive/q4.bin");
    bytesEqual(rows[0].digest, digest);

    const missing = await writer.fs.stat("/does-not-exist.txt");
    assert.equal(missing, null);
    await expectErrorCode(() => writer.fs.readFile("/does-not-exist.txt"), "ERR_NOT_FOUND");

    // 5. Sync to storage & read from second reader node.
    const sync1 = await writer.sync();
    assert.equal(sync1.pushedTxCount, 1);

    const reader = await openReader("reader");
    try {
      bytesEqual(await reader.fs.readFile("/archive/q4.bin"), payload);
      const rRow = await reader.db.queryOne("SELECT path, digest FROM docs WHERE id = 1");
      assert.equal(rRow?.path, "/archive/q4.bin");
      bytesEqual(rRow?.digest, digest);
      await expectErrorCode(
        () => reader.fs.writeFile("/nope.txt", new Uint8Array([1])),
        "ERR_READ_ONLY",
      );
    } finally {
      await reader.close();
    }

    // 6. CAS fencing check with a stale concurrent writer.
    const staleWriter = await openWriter("stale-writer");
    try {
      await writer.db.execute("INSERT INTO docs (id, path, digest) VALUES (?, ?, ?)", [
        4,
        "/winner.bin",
        new Uint8Array([42]),
      ]);
      await writer.sync();

      await staleWriter.db.execute("INSERT INTO docs (id, path, digest) VALUES (?, ?, ?)", [
        5,
        "/loser.bin",
        new Uint8Array([99]),
      ]);
      await expectErrorCode(() => staleWriter.sync(), "ERR_FENCED");
    } finally {
      await staleWriter.close();
    }

    // 7. Unlink + recursive rmdir + compactAndGC.
    await writer.fs.unlink("/archive/q4.bin");
    await writer.fs.rmdir("/stream", { recursive: true });
    await writer.sync();
    await backdateChunks();

    const gc = await writer.compactAndGC({
      forceCompaction: true,
      retentionWindowMs: 0,
      gracePeriodMs: 86_400_000,
      writeAuditLog: true,
    });
    assert.equal(gc.compacted, true);
    assert.ok(gc.deletedChunks > 0, "expected orphaned chunks to be swept");
    assert.equal(gc.liveChunks, 0);
    const remainingChunks = await listObjects("chunks/fs/");
    assert.equal(remainingChunks.length, 0);
    const audits = await listObjects("gc/");
    assert.equal(audits.length, 1);

    console.log(`PASS: ${label}`);
  } finally {
    await writer.close();
  }
}

async function testNativeWasmInterop() {
  console.log("\n--- Testing Native <-> WASM Wire-Format Interop ---");
  const uri = "memory://interop-test";
  nativeMemoryHelpers.reset(uri);

  const nativeWriter = await openVault({
    bucket: uri,
    fsChunkSize: 64 * 1024,
    hydration: "on_demand",
    nodeId: "native-node",
  });
  const payload = makeIncompressible(150_000, 0xfeedface);
  try {
    await nativeWriter.fs.writeFile("/shared/hello.bin", payload, { mimeType: "application/octet-stream" });
    await nativeWriter.db.executeBatch("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);");
    await nativeWriter.db.execute("INSERT INTO kv (k, v) VALUES (?, ?)", ["origin", "native"]);
    await nativeWriter.sync();
  } finally {
    await nativeWriter.close();
  }

  // Copy all raw objects from native MemoryStore into a WASM MemoryObjectStore.
  const wasmStore = new MemoryObjectStore();
  const objects = await nativeMemoryHelpers.listObjects(uri, "");
  for (const obj of objects) {
    const bytes = await nativeMemoryHelpers.getObject(uri, obj.key);
    await wasmStore.put(obj.key, bytes);
  }

  const metrics = new MetricsObjectStore(wasmStore);
  const wasmReader = await openWasmVault({
    bucket: metrics,
    readOnly: true,
    hydration: "on_demand",
    nodeId: "wasm-reader",
  });
  try {
    const row = await wasmReader.db.queryOne("SELECT v FROM kv WHERE k = ?", ["origin"]);
    assert.equal(row?.v, "native");
    bytesEqual(
      await wasmReader.fs.readRange("/shared/hello.bin", 65_536, 4096),
      payload.subarray(65_536, 69_632),
    );
    bytesEqual(await wasmReader.fs.readFile("/shared/hello.bin"), payload);
  } finally {
    await wasmReader.close();
  }

  // Now write from WASM and read back from Native!
  const wasmWriter = await openWasmVault({
    bucket: wasmStore,
    hydration: "on_demand",
    nodeId: "wasm-writer",
  });
  try {
    await wasmWriter.db.execute("INSERT INTO kv (k, v) VALUES (?, ?)", ["reply", "from-wasm"]);
    await wasmWriter.fs.writeFile("/shared/wasm.txt", new TextEncoder().encode("hello from wasm"));
    await wasmWriter.sync();
  } finally {
    await wasmWriter.close();
  }

  // Sync updated objects back to native MemoryStore.
  nativeMemoryHelpers.reset(uri);
  for (const obj of await wasmStore.list("")) {
    const out = await wasmStore.get(obj.key);
    await nativeMemoryHelpers.putObject(uri, obj.key, out.data);
  }

  const nativeReader = await openVault({
    bucket: uri,
    readOnly: true,
    hydration: "on_demand",
    nodeId: "native-reader",
  });
  try {
    const reply = await nativeReader.db.queryOne("SELECT v FROM kv WHERE k = ?", ["reply"]);
    assert.equal(reply?.v, "from-wasm");
    const txt = new TextDecoder().decode(await nativeReader.fs.readFile("/shared/wasm.txt"));
    assert.equal(txt, "hello from wasm");
  } finally {
    await nativeReader.close();
  }

  nativeMemoryHelpers.reset(uri);
  console.log("PASS: Native <-> WASM Wire-Format Interop");
}

async function testModeBMultiWriter() {
  console.log("\n--- Testing Mode B Multi-Writer CRDT / HLC Sync (Native) ---");
  const uri = `memory://mode-b-${Date.now()}`;
  nativeMemoryHelpers.reset(uri);

  const a = await openVault({
    bucket: uri,
    syncMode: "multi_writer",
    vfsConflictPolicy: "conflict_copy",
    nodeId: "node-alpha",
  });
  const b = await openVault({
    bucket: uri,
    syncMode: "multi_writer",
    vfsConflictPolicy: "conflict_copy",
    nodeId: "node-beta",
  });
  try {
    const ddl = "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL);";
    await a.db.executeBatch(ddl);
    await b.db.executeBatch(ddl);
    await a.db.enableMultiWriterTable("tasks");
    await b.db.enableMultiWriterTable("tasks");

    // Seed shared row from A -> sync to B.
    await a.db.execute("INSERT INTO tasks (id, title, status) VALUES (?, ?, ?)", [
      "t1",
      "Initial",
      "todo",
    ]);
    await a.sync();
    const pullB = await b.sync();
    assert.deepEqual(pullB.mergedPeerNodes, ["node-alpha"]);

    // Concurrent disjoint-column updates on the same row + concurrent VFS conflict_copy file.
    await a.db.execute("UPDATE tasks SET title = ? WHERE id = ?", ["Renamed by A", "t1"]);
    await b.db.execute("UPDATE tasks SET status = ? WHERE id = ?", ["done", "t1"]);

    await a.fs.writeFile("/notes/plan.md", new TextEncoder().encode("plan from alpha"));
    await b.fs.writeFile("/notes/plan.md", new TextEncoder().encode("plan from beta"));

    await a.sync();
    await b.sync();
    await a.sync();

    const rowA = await a.db.queryOne("SELECT id, title, status FROM tasks WHERE id = 't1'");
    const rowB = await b.db.queryOne("SELECT id, title, status FROM tasks WHERE id = 't1'");
    assert.deepEqual(rowA, { id: "t1", title: "Renamed by A", status: "done" });
    assert.deepEqual(rowB, rowA);

    const listA = (await a.fs.readdir("/notes")).map((e) => e.name).sort();
    const listB = (await b.fs.readdir("/notes")).map((e) => e.name).sort();
    assert.equal(listA.length, 2, `expected 2 files with conflict_copy, got ${JSON.stringify(listA)}`);
    assert.deepEqual(listA, listB);

    console.log("PASS: Mode B Multi-Writer CRDT / HLC Sync (Native)");
  } finally {
    await a.close();
    await b.close();
    nativeMemoryHelpers.reset(uri);
  }
}

async function main() {
  const runtime =
    typeof globalThis.Deno !== "undefined"
      ? `Deno ${globalThis.Deno.version.deno}`
      : typeof globalThis.Bun !== "undefined"
        ? `Bun ${globalThis.Bun.version}`
        : `Node ${process.version}`;
  console.log(`Running Bucklite JS SDK integration tests on ${runtime}`);

  // Native backend suite.
  await runSuite("Native NAPI-RS Backend", () => {
    const uri = `memory://native-suite-${Date.now()}`;
    nativeMemoryHelpers.reset(uri);
    return {
      openWriter: (nodeId) =>
        openVault({ bucket: uri, fsChunkSize: 64 * 1024, hydration: "on_demand", nodeId }),
      openReader: (nodeId) =>
        openVault({ bucket: uri, readOnly: true, hydration: "on_demand", nodeId }),
      backdateChunks: () => nativeMemoryHelpers.backdateObjects(uri, "chunks/fs/", 1),
      listObjects: (prefix) => nativeMemoryHelpers.listObjects(uri, prefix),
    };
  });

  // WASM backend suite.
  await runSuite("WASM + wa-sqlite Backend", () => {
    const store = new MemoryObjectStore();
    return {
      openWriter: (nodeId) =>
        openWasmVault({ bucket: store, fsChunkSize: 64 * 1024, hydration: "on_demand", nodeId }),
      openReader: (nodeId) =>
        openWasmVault({ bucket: store, readOnly: true, hydration: "on_demand", nodeId }),
      backdateChunks: async () => {
        for (const obj of await store.list("chunks/fs/")) {
          store.setLastModifiedMs(obj.key, 1);
        }
      },
      listObjects: (prefix) => store.list(prefix),
    };
  });

  await testNativeWasmInterop();
  await testModeBMultiWriter();
  await testModeBWasmAndInterop();
  await testHardeningEdgeCases();
  await testProductionHardening();
  console.log(`\nALL MILESTONE 3+4+HARDENING JS TESTS PASSED on ${runtime}!`);
}

async function testProductionHardening() {
  console.log("\n--- Testing LocalDir (file://), BKE1 Encryption, SyncOnCommit, and PITR ---");
  const keyHex = "33".repeat(32);
  const wrongKeyHex = "44".repeat(32);
  const dir = mkdtempSync(join(tmpdir(), "bucklite-js-local-"));
  const fileUri = `file://${dir}`;
  const marker = new TextEncoder().encode("JS_SECRET_MARKER_123456");
  const big = new Uint8Array(150 * 1024).fill(0x5a);
  big.set(marker, 200);

  try {
    // 1. Native local dir + encryption + sync_on_commit + mid-tx guard + PITR.
    const w = await openVault({
      bucket: fileUri,
      durability: "sync_on_commit",
      encryptionKey: keyHex,
      encryptionKeyId: "js-k1",
      nodeId: "js-hard-w",
    });
    assert.equal(w.format.encryption?.algorithm, "aes256_gcm_bke1");
    assert.equal(w.format.encryption?.key_id, "js-k1");

    await w.db.executeBatch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);");
    await w.db.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [1, "v1"]);
    await w.fs.writeFile("/secret.bin", big);
    const s1 = await w.sync();
    await new Promise((r) => setTimeout(r, 15));

    await w.db.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [2, "v2"]);
    await w.fs.writeFile("/note.txt", new TextEncoder().encode("v2-note"));
    const t2 = Date.now();

    // Missing / wrong key must reject.
    await assert.rejects(() => openVault({ bucket: fileUri, readOnly: true }));
    await assert.rejects(() =>
      openVault({ bucket: fileUri, encryptionKey: wrongKeyHex, readOnly: true }),
    );

    const r = await openVault({
      bucket: fileUri,
      encryptionKey: keyHex,
      readOnly: true,
      hydration: "on_demand",
    });
    assert.equal((await r.db.query("SELECT id FROM docs ORDER BY id")).length, 2);
    const slice = await r.fs.readRange("/secret.bin", 200, marker.byteLength);
    bytesEqual(slice, marker);

    // Mid-transaction write must NOT flush until COMMIT.
    await w.db.transaction(async (tx) => {
      await tx.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [3, "in-tx"]);
      await r.sync();
      assert.equal((await r.db.query("SELECT id FROM docs")).length, 2);
    });
    await r.sync();
    assert.equal((await r.db.query("SELECT id FROM docs")).length, 3);
    await r.close();

    // PITR restore by txid.
    const pts = await w.listRestorePoints();
    assert.ok(pts.length >= 2);
    const restored = await w.restore({ txid: s1.currentTxId });
    assert.equal(restored.restoredFromTxId, s1.currentTxId);
    assert.deepEqual(await w.db.query("SELECT id, body FROM docs"), [{ id: 1, body: "v1" }]);
    assert.equal(await w.fs.stat("/note.txt"), null);

    // PITR restore by timestampMs.
    await w.restore({ timestampMs: t2 });
    assert.equal((await w.db.query("SELECT id FROM docs")).length, 2);
    assert.equal(new TextDecoder().decode(await w.fs.readFile("/note.txt")), "v2-note");
    await w.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // 2. WASM encryption + sync_on_commit + PITR.
  const store = new MemoryObjectStore();
  const metrics = new MetricsObjectStore(store);
  const ww = await openWasmVault({
    bucket: store,
    durability: "sync_on_commit",
    encryptionKey: keyHex,
    encryptionKeyId: "wasm-k1",
    nodeId: "wasm-hard-w",
  });
  await ww.db.executeBatch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);");
  await ww.db.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [1, "wasm-v1"]);
  await ww.fs.writeFile("/secret.bin", big);
  const ws1 = await ww.sync();
  await ww.db.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [2, "wasm-v2"]);

  // Verify raw stored objects are BKE1-encrypted (except format.json).
  for (const meta of await store.list("")) {
    const out = await store.get(meta.key);
    if (meta.key === "format.json") continue;
    assert.equal(new TextDecoder().decode(out.data.subarray(0, 4)), "BKE1");
  }

  await assert.rejects(() => openWasmVault({ bucket: store, readOnly: true }));
  await assert.rejects(() =>
    openWasmVault({ bucket: store, encryptionKey: wrongKeyHex, readOnly: true }),
  );

  const wr = await openWasmVault({
    bucket: metrics,
    encryptionKey: keyHex,
    readOnly: true,
    hydration: "on_demand",
  });
  assert.equal((await wr.db.query("SELECT id FROM docs")).length, 2);
  metrics.reset();
  const wSlice = await wr.fs.readRange("/secret.bin", 200, marker.byteLength);
  bytesEqual(wSlice, marker);
  assert.ok(metrics.bytesDownloaded < big.byteLength);

  // Mid-transaction check on WASM.
  await ww.db.transaction(async (tx) => {
    await tx.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [3, "wasm-tx"]);
    await wr.sync();
    assert.equal((await wr.db.query("SELECT id FROM docs")).length, 2);
  });
  await wr.sync();
  assert.equal((await wr.db.query("SELECT id FROM docs")).length, 3);
  await wr.close();

  const wPts = await ww.listRestorePoints();
  assert.ok(wPts.length >= 2);
  await ww.restore({ txid: ws1.currentTxId });
  assert.deepEqual(await ww.db.query("SELECT id, body FROM docs"), [{ id: 1, body: "wasm-v1" }]);
  await ww.close();

  console.log("PASS: LocalDir (file://), BKE1 Encryption (Native & WASM), SyncOnCommit, and PITR");
}

async function testModeBWasmAndInterop() {
  console.log("\n--- Testing Mode B Multi-Writer on WASM + Native <-> WASM Interop ---");
  const store = new MemoryObjectStore();
  const a = await openWasmVault({
    bucket: store,
    syncMode: "multi_writer",
    vfsConflictPolicy: "conflict_copy",
    nodeId: "wasm-alpha",
  });
  const b = await openWasmVault({
    bucket: store,
    syncMode: "multi_writer",
    vfsConflictPolicy: "conflict_copy",
    nodeId: "wasm-beta",
  });
  const nativeUri = `memory://modeb-interop-${Date.now()}`;
  nativeMemoryHelpers.reset(nativeUri);

  try {
    const ddl = "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL);";
    await a.db.executeBatch(ddl);
    await b.db.executeBatch(ddl);
    await a.db.enableMultiWriterTable("tasks");
    await b.db.enableMultiWriterTable("tasks");

    await a.db.execute("INSERT INTO tasks (id, title, status) VALUES (?, ?, ?)", ["t1", "Init", "todo"]);
    await a.sync();
    const pullB = await b.sync();
    assert.deepEqual(pullB.mergedPeerNodes, ["wasm-alpha"]);

    await a.db.execute("UPDATE tasks SET title = ? WHERE id = ?", ["By A", "t1"]);
    await b.db.execute("UPDATE tasks SET status = ? WHERE id = ?", ["done", "t1"]);
    await a.fs.writeFile("/notes/spec.md", new TextEncoder().encode("wasm A"));
    await b.fs.writeFile("/notes/spec.md", new TextEncoder().encode("wasm B"));

    await a.sync();
    await b.sync();
    await a.sync();

    assert.deepEqual(await a.db.queryOne("SELECT id, title, status FROM tasks WHERE id = 't1'"), {
      id: "t1",
      title: "By A",
      status: "done",
    });
    assert.deepEqual(
      await b.db.queryOne("SELECT id, title, status FROM tasks WHERE id = 't1'"),
      await a.db.queryOne("SELECT id, title, status FROM tasks WHERE id = 't1'"),
    );
    const listA = (await a.fs.readdir("/notes")).map((e) => e.name).sort();
    const listB = (await b.fs.readdir("/notes")).map((e) => e.name).sort();
    assert.equal(listA.length, 2, `expected conflict_copy to keep 2 files, got ${JSON.stringify(listA)}`);
    assert.deepEqual(listA, listB);

    // Mirror WASM Mode B wire objects into Native memory:// store and verify Native reads & merges them!
    for (const meta of await store.list("")) {
      const obj = await store.get(meta.key);
      await nativeMemoryHelpers.putObject(nativeUri, meta.key, obj.data);
    }
    const nativeNode = await openVault({
      bucket: nativeUri,
      syncMode: "multi_writer",
      vfsConflictPolicy: "conflict_copy",
      nodeId: "native-gamma",
    });
    try {
      await nativeNode.db.executeBatch(ddl);
      await nativeNode.db.enableMultiWriterTable("tasks");
      const merged = await nativeNode.sync();
      assert.ok(merged.mergedPeerNodes?.includes("wasm-alpha"));
      assert.ok(merged.mergedPeerNodes?.includes("wasm-beta"));
      assert.deepEqual(await nativeNode.db.queryOne("SELECT id, title, status FROM tasks WHERE id = 't1'"), {
        id: "t1",
        title: "By A",
        status: "done",
      });
      assert.deepEqual((await nativeNode.fs.readdir("/notes")).map((e) => e.name).sort(), listA);
    } finally {
      await nativeNode.close();
    }
    console.log("PASS: Mode B WASM + Native <-> WASM Mode B Wire-Format Interop");
  } finally {
    await a.close();
    await b.close();
    nativeMemoryHelpers.reset(nativeUri);
  }
}

async function testHardeningEdgeCases() {
  console.log("\n--- Testing Hardening: Corruption, Unsupported Version, AutoSync, Edge Cases, CAS Race ---");

  // 1. WASM corruption & unsupported version.
  const store = new MemoryObjectStore();
  const w = await openWasmVault({ bucket: store, fsChunkSize: 64 * 1024, nodeId: "wasm-c1" });
  await w.fs.writeFile("/secret.txt", new TextEncoder().encode("integrity"));
  await w.sync();
  await w.close();
  const chks = await store.list("chunks/fs/");
  assert.equal(chks.length, 1);
  await store.put(chks[0].key, new TextEncoder().encode("BKC1corrupted"));
  const r = await openWasmVault({ bucket: store, readOnly: true, hydration: "on_demand" });
  await assert.rejects(
    () => r.fs.readFile("/secret.txt"),
    (err) => err instanceof BuckliteError && err.code === "ERR_CORRUPT_CHUNK",
  );
  await r.close();

  const badStore = new MemoryObjectStore();
  await badStore.put(
    "format.json",
    new TextEncoder().encode(
      JSON.stringify({
        spec_version: 99,
        hash_algo: "blake3",
        fs_chunk_size: 2097152,
        db_page_size: 4096,
        db_block_pages: 16,
        compression: "zstd",
        sync_mode: "single_writer",
      }),
    ),
  );
  await assert.rejects(
    () => openWasmVault({ bucket: badStore }),
    (err) => err instanceof BuckliteError && err.code === "ERR_UNSUPPORTED_VERSION",
  );

  // 2. Native autoSyncIntervalMs, threshold compaction, grace boundary, edge cases, and CAS race.
  const uri = `memory://js-hardening-${Date.now()}`;
  nativeMemoryHelpers.reset(uri);
  try {
    const autoVault = await openVault({
      bucket: uri,
      fsChunkSize: 64 * 1024,
      compactionThreshold: 4,
      autoSyncIntervalMs: 50,
      nodeId: "js-auto",
    });
    await autoVault.fs.writeFile("/auto.txt", new TextEncoder().encode("auto-ok"));
    await autoVault.fs.writeFile("/empty.bin", new Uint8Array(0));
    assert.equal((await autoVault.fs.readFile("/empty.bin")).length, 0);
    const uni = "/日本語/émoji 🚀/note.txt";
    await autoVault.fs.writeFile(uni, new TextEncoder().encode("unicode"));
    assert.equal(new TextDecoder().decode(await autoVault.fs.readFile(uni)), "unicode");
    await autoVault.fs.mkdir("/parent/child", { recursive: true });
    await assert.rejects(
      () => autoVault.fs.rename("/parent", "/parent/child/moved"),
      (err) => err instanceof BuckliteError && err.code === "ERR_INVALID_INPUT",
    );
    await autoVault.db.executeBatch("CREATE TABLE race (id INTEGER PRIMARY KEY); INSERT INTO race VALUES (1);");

    let published = false;
    for (let i = 0; i < 40; i += 1) {
      const head = await nativeMemoryHelpers.listObjects(uri, "manifests/head.json");
      if (head.length > 0) {
        published = true;
        break;
      }
      await new Promise((res) => setTimeout(res, 25));
    }
    assert.equal(published, true, "expected autoSyncIntervalMs to publish head.json");
    await autoVault.close();

    // Concurrent Mode A CAS race: 5 writers, 1 winner, 4 ERR_FENCED.
    const racers = await Promise.all(
      Array.from({ length: 5 }, (_, i) => openVault({ bucket: uri, nodeId: `js-racer-${i}` })),
    );
    await Promise.all(
      racers.map((v, i) => v.db.execute("INSERT INTO race VALUES (?)", [100 + i])),
    );
    const settled = await Promise.allSettled(racers.map((v) => v.sync()));
    const winners = settled.filter((s) => s.status === "fulfilled").length;
    const fenced = settled.filter(
      (s) => s.status === "rejected" && s.reason instanceof BuckliteError && s.reason.code === "ERR_FENCED",
    ).length;
    assert.equal(winners, 1, `expected 1 CAS winner, got ${winners}`);
    assert.equal(fenced, 4, `expected 4 ERR_FENCED, got ${fenced}`);
    await Promise.all(racers.map((v) => v.close()));

    // Verify threshold compaction (forceCompaction: false) & grace period boundary.
    const compactor = await openVault({ bucket: uri, compactionThreshold: 2, nodeId: "js-compact" });
    for (let i = 0; i < 2; i += 1) {
      await compactor.db.execute("INSERT INTO race VALUES (?)", [200 + i]);
      await compactor.sync();
    }
    await compactor.fs.writeFile("/tmp.txt", new Uint8Array(512).fill(0x5a));
    await compactor.sync();
    await compactor.fs.unlink("/tmp.txt");
    await compactor.sync();
    const keepGc = await compactor.compactAndGC({ forceCompaction: false, retentionWindowMs: 0, gracePeriodMs: 60_000 });
    assert.equal(keepGc.compacted, true);
    assert.equal(keepGc.deletedChunks, 0);
    await nativeMemoryHelpers.backdateObjects(uri, "chunks/fs/", 1);
    const sweepGc = await compactor.compactAndGC({ forceCompaction: false, gracePeriodMs: 60_000 });
    assert.ok(sweepGc.deletedChunks >= 1);
    await compactor.close();

    console.log("PASS: Hardening (corruption, version, autoSync, edge cases, CAS race, GC boundary)");
  } finally {
    nativeMemoryHelpers.reset(uri);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
