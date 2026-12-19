import { openVault, nativeMemoryHelpers } from "bucklite";

const bucket = "memory://quick-taste";
nativeMemoryHelpers.reset(bucket);

const vault = await openVault({
  bucket,
  syncMode: "single_writer",
  hydration: "background",
});

try {
  // 1. App-Level VFS (immutable chunks, metadata in synced SQLite).
  const body = new TextEncoder().encode("Q4 revenue grew 42% YoY.");
  await vault.fs.writeFile("/reports/q4.txt", body, { mimeType: "text/plain" });
  const entries = await vault.fs.readdir("/reports");
  const slice = await vault.fs.readRange("/reports/q4.txt", 3, 7);

  // 2. Relational SQLite in the same synced database.
  await vault.db.executeBatch(
    "CREATE TABLE IF NOT EXISTS reports (id INTEGER PRIMARY KEY, path TEXT NOT NULL, title TEXT NOT NULL);",
  );
  await vault.db.execute(
    "INSERT INTO reports (id, path, title) VALUES (?, ?, ?)",
    [1, "/reports/q4.txt", "Q4 Report"],
  );
  const rows = await vault.db.query("SELECT id, path, title FROM reports");

  // 3. Sync LTX delta to object storage.
  const syncRes = await vault.sync();

  console.log(
    JSON.stringify({
      ok: true,
      files: entries.map((e) => e.path),
      rangePreview: new TextDecoder().decode(slice),
      rows,
      sync: syncRes,
    }),
  );
} finally {
  await vault.close();
  nativeMemoryHelpers.reset(bucket);
}
