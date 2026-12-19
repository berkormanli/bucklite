import assert from "node:assert/strict";
import { openVault } from "../../bindings/js-sdk/dist/index.js";

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i].startsWith("--")) {
      const k = argv[i].slice(2);
      out[k] = argv[i + 1];
      i += 1;
    }
  }
  return out;
}

const args = parseArgs(process.argv.slice(2));
const runtime = args.runtime;
const bucket = args.bucket;
const endpoint = args.endpoint;

assert.ok(runtime === "node" || runtime === "bun", `invalid runtime: ${runtime}`);
assert.ok(bucket && endpoint, "missing --bucket or --endpoint");

const vault = await openVault({
  bucket,
  endpoint,
  region: "us-east-1",
  credentials: {
    accessKeyId: "test",
    secretAccessKey: "test",
  },
  hydration: "on_demand",
  nodeId: `${runtime}-conformance`,
});

try {
  if (runtime === "node") {
    const rowsBefore = await vault.db.query("SELECT id, writer, note FROM ledger ORDER BY id");
    assert.deepEqual(rowsBefore, [{ id: 1, writer: "rust", note: "initial-from-rust" }]);

    await vault.db.execute(
      "INSERT INTO ledger (id, writer, note) VALUES (?, ?, ?)",
      [2, "node", "appended-by-node"],
    );
    await vault.fs.writeFile("/shared/node_note.txt", new TextEncoder().encode("hello-from-node"), {
      mimeType: "text/plain",
    });
    await vault.sync();
    console.log("PASS: node verified rust row and appended row 2 + /shared/node_note.txt");
  } else {
    const rowsBefore = await vault.db.query("SELECT id, writer, note FROM ledger ORDER BY id");
    assert.deepEqual(rowsBefore, [
      { id: 1, writer: "rust", note: "initial-from-rust" },
      { id: 2, writer: "node", note: "appended-by-node" },
    ]);

    await vault.db.execute(
      "INSERT INTO ledger (id, writer, note) VALUES (?, ?, ?)",
      [3, "bun", "appended-by-bun"],
    );
    const tempData = new Uint8Array(16384);
    for (let i = 0; i < tempData.length; i += 1) {
      tempData[i] = (i * 7 + 11) & 0xff;
    }
    await vault.fs.writeFile("/shared/temp_to_gc.bin", tempData);
    await vault.sync();
    console.log("PASS: bun verified node row and appended row 3 + /shared/temp_to_gc.bin");
  }
} finally {
  await vault.close();
}
