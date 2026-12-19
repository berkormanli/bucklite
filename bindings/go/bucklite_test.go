package bucklite_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	bucklite "github.com/berkormanli/bucklite/bindings/go"
)

func TestVFSCrudRangeAndStreams(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-vfs-crud"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	v, err := bucklite.OpenVault(ctx, bucklite.Config{
		Bucket:      uri,
		SyncMode:    bucklite.SingleWriter,
		NodeID:      "go-w1",
		FsChunkSize: 65536,
	})
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	defer func() { _ = v.Close() }()

	if bucklite.Version() == "" {
		t.Fatal("expected non-empty Version()")
	}
	fmtInfo, err := v.Format()
	if err != nil {
		t.Fatalf("Format failed: %v", err)
	}
	if fmtInfo.SpecVersion != 1 {
		t.Fatalf("unexpected spec version: %d", fmtInfo.SpecVersion)
	}

	payload := make([]byte, 150000)
	for i := range payload {
		payload[i] = byte((i*13 + 5) % 256)
	}
	stat, err := v.FS.WriteFile(ctx, "/docs/data.bin", payload, bucklite.WriteOptions{
		MimeType: "application/octet-stream",
		Meta:     map[string]any{"lang": "go"},
	})
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if stat.Size != uint64(len(payload)) {
		t.Fatalf("size mismatch: got %d want %d", stat.Size, len(payload))
	}

	got, err := v.FS.ReadFile(ctx, "/docs/data.bin")
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("ReadFile bytes mismatch")
	}

	rng, err := v.FS.ReadRange(ctx, "/docs/data.bin", 65000, 1500)
	if err != nil {
		t.Fatalf("ReadRange failed: %v", err)
	}
	if !bytes.Equal(rng, payload[65000:66500]) {
		t.Fatal("ReadRange bytes mismatch")
	}

	ws, err := v.FS.OpenWriteStream(ctx, "/stream/file.txt")
	if err != nil {
		t.Fatalf("OpenWriteStream failed: %v", err)
	}
	if _, err := ws.Write([]byte("go-stream-")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if _, err := ws.Write([]byte("payload")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	sStat, err := ws.Finish()
	if err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if sStat.Size != 17 {
		t.Fatalf("stream size mismatch: %d", sStat.Size)
	}

	rs, err := v.FS.OpenReadStream(ctx, "/stream/file.txt")
	if err != nil {
		t.Fatalf("OpenReadStream failed: %v", err)
	}
	streamed, err := io.ReadAll(rs)
	_ = rs.Close()
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if string(streamed) != "go-stream-payload" {
		t.Fatalf("unexpected stream content: %q", string(streamed))
	}

	if _, err := v.FS.Mkdir(ctx, "/archive", true); err != nil {
		t.Fatalf("Mkdir failed: %v", err)
	}
	if err := v.FS.Rename(ctx, "/stream/file.txt", "/archive/file.txt"); err != nil {
		t.Fatalf("Rename failed: %v", err)
	}
	entries, err := v.FS.ReadDir(ctx, "/archive")
	if err != nil || len(entries) != 1 || entries[0].Name != "file.txt" {
		t.Fatalf("unexpected readdir: %+v, err=%v", entries, err)
	}
	if err := v.FS.Unlink(ctx, "/archive/file.txt"); err != nil {
		t.Fatalf("Unlink failed: %v", err)
	}
	if st, err := v.FS.Stat(ctx, "/archive/file.txt"); err != nil || st != nil {
		t.Fatalf("expected nil stat after unlink, got %+v err=%v", st, err)
	}
	if err := v.FS.Rmdir(ctx, "/archive", false); err != nil {
		t.Fatalf("Rmdir failed: %v", err)
	}

	if _, err := v.FS.ReadFile(ctx, "/missing.txt"); !bucklite.IsCode(err, bucklite.ErrNotFound) {
		t.Fatalf("expected ERR_NOT_FOUND, got %v", err)
	}
}

func TestDBSqlDriverAndTransactions(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-sql-driver"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	v, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, NodeID: "go-db"})
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	defer func() { _ = v.Close() }()

	sqlDB := v.DB.SQLDB()
	defer func() { _ = sqlDB.Close() }()

	if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, raw BLOB)"); err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, "INSERT INTO notes (id, body, raw) VALUES (?, ?, ?)", 1, "from-go", []byte{1, 2, 3, 255}); err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	var id int64
	var body string
	var raw []byte
	if err := sqlDB.QueryRowContext(ctx, "SELECT id, body, raw FROM notes WHERE id = ?", 1).Scan(&id, &body, &raw); err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if id != 1 || body != "from-go" || !bytes.Equal(raw, []byte{1, 2, 3, 255}) {
		t.Fatalf("unexpected row: id=%d body=%q raw=%v", id, body, raw)
	}

	// Rollback verification.
	err = v.DB.Transaction(ctx, func(tx *bucklite.VaultDB) error {
		if _, err := tx.Execute(ctx, "INSERT INTO notes (id, body, raw) VALUES (?, ?, ?)", 2, "rollback", nil); err != nil {
			return err
		}
		return errors.New("abort")
	})
	if err == nil {
		t.Fatal("expected rollback error")
	}
	row, err := v.DB.QueryOne(ctx, "SELECT * FROM notes WHERE id = ?", 2)
	if err != nil || row != nil {
		t.Fatalf("expected row 2 rolled back, got %+v err=%v", row, err)
	}
}

func TestModerncSQLiteVFSIntegration(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-modernc-vfs"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	v, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, NodeID: "go-modernc"})
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	defer func() { _ = v.Close() }()

	vfsName, vfsHandle, err := bucklite.RegisterModerncVFS(v)
	if err != nil {
		t.Fatalf("RegisterModerncVFS failed: %v", err)
	}
	defer func() { _ = vfsHandle.Close() }()

	dsn := "file:/dbs/app.sqlite?vfs=" + vfsName
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	if _, err := db.Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	if _, err := db.Exec("INSERT INTO items (id, name) VALUES (1, 'stored-in-bucklite-vfs')"); err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db failed: %v", err)
	}

	// Verify the SQLite file was persisted inside Bucklite VFS and can be reopened.
	stat, err := v.FS.Stat(ctx, "/dbs/app.sqlite")
	if err != nil || stat == nil || stat.Size == 0 {
		t.Fatalf("expected /dbs/app.sqlite in VFS, got %+v err=%v", stat, err)
	}

	db2, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer func() { _ = db2.Close() }()
	var name string
	if err := db2.QueryRow("SELECT name FROM items WHERE id = 1").Scan(&name); err != nil {
		t.Fatalf("reopen query failed: %v", err)
	}
	if name != "stored-in-bucklite-vfs" {
		t.Fatalf("unexpected name: %q", name)
	}
}

func TestModeASyncFencingGCAndModeB(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-mode-a"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	wA, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, NodeID: "go-a", FsChunkSize: 65536})
	if err != nil {
		t.Fatalf("open wA failed: %v", err)
	}
	if err := wA.DB.ExecuteBatch(ctx, "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT);"); err != nil {
		t.Fatalf("ddl failed: %v", err)
	}
	if _, err := wA.DB.Execute(ctx, "INSERT INTO kv (k, v) VALUES (?, ?)", "k1", "v1"); err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if _, err := wA.FS.WriteFile(ctx, "/keep.txt", []byte("keep")); err != nil {
		t.Fatalf("write keep failed: %v", err)
	}
	if _, err := wA.FS.WriteFile(ctx, "/drop.txt", bytes.Repeat([]byte("d"), 2048)); err != nil {
		t.Fatalf("write drop failed: %v", err)
	}
	if _, err := wA.Sync(ctx); err != nil {
		t.Fatalf("sync wA failed: %v", err)
	}

	ro, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, ReadOnly: true, Hydration: bucklite.OnDemand})
	if err != nil {
		t.Fatalf("open ro failed: %v", err)
	}
	if _, err := ro.FS.WriteFile(ctx, "/nope.txt", []byte("x")); !bucklite.IsCode(err, bucklite.ErrReadOnly) {
		t.Fatalf("expected ERR_READ_ONLY, got %v", err)
	}
	_ = ro.Close()

	wB, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, NodeID: "go-b", FsChunkSize: 65536})
	if err != nil {
		t.Fatalf("open wB failed: %v", err)
	}
	if err := wB.FS.Unlink(ctx, "/drop.txt"); err != nil {
		t.Fatalf("unlink failed: %v", err)
	}
	if _, err := wB.Sync(ctx); err != nil {
		t.Fatalf("sync wB failed: %v", err)
	}

	// wA is now stale -> ERR_FENCED.
	if _, err := wA.DB.Execute(ctx, "INSERT INTO kv (k, v) VALUES (?, ?)", "k2", "stale"); err != nil {
		t.Fatalf("stale insert failed: %v", err)
	}
	if _, err := wA.Sync(ctx); !bucklite.IsCode(err, bucklite.ErrFenced) {
		t.Fatalf("expected ERR_FENCED, got %v", err)
	}
	_ = wA.Close()

	if _, err := bucklite.MemoryBackdate(uri, "", 1000); err != nil {
		t.Fatalf("MemoryBackdate failed: %v", err)
	}
	zero := uint64(0)
	gc, err := wB.CompactAndGC(ctx, &bucklite.GcOptions{
		ForceCompaction:   true,
		RetentionWindowMs: &zero,
		GracePeriodMs:     &zero,
	})
	if err != nil {
		t.Fatalf("CompactAndGC failed: %v", err)
	}
	if !gc.Compacted || gc.DeletedChunks < 1 {
		t.Fatalf("unexpected GC result: %+v", gc)
	}
	_ = wB.Close()

	// Mode B convergence check.
	mURI := "memory://go-mode-b"
	_ = bucklite.MemoryReset(mURI)
	defer func() { _ = bucklite.MemoryReset(mURI) }()
	n1, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: mURI, SyncMode: bucklite.MultiWriter, NodeID: "go-n1"})
	if err != nil {
		t.Fatalf("open n1 failed: %v", err)
	}
	defer func() { _ = n1.Close() }()
	n2, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: mURI, SyncMode: bucklite.MultiWriter, NodeID: "go-n2"})
	if err != nil {
		t.Fatalf("open n2 failed: %v", err)
	}
	defer func() { _ = n2.Close() }()
	_ = n1.DB.ExecuteBatch(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
	if err := n1.DB.EnableMultiWriterTable(ctx, "t"); err != nil {
		t.Fatalf("enable multi-writer failed: %v", err)
	}
	_, _ = n1.DB.Execute(ctx, "INSERT INTO t (id, v) VALUES (1, 'n1')")
	_, _ = n1.Sync(ctx)

	_ = n2.DB.ExecuteBatch(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
	_ = n2.DB.EnableMultiWriterTable(ctx, "t")
	_, _ = n2.Sync(ctx)
	_, _ = n2.DB.Execute(ctx, "INSERT INTO t (id, v) VALUES (2, 'n2')")
	_, _ = n2.Sync(ctx)

	s1, err := n1.Sync(ctx)
	if err != nil {
		t.Fatalf("n1 merge sync failed: %v", err)
	}
	if len(s1.MergedPeerNodes) == 0 {
		t.Fatal("expected merged peer nodes")
	}
	rows, err := n1.DB.Query(ctx, "SELECT id, v FROM t ORDER BY id")
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected 2 merged rows, got %+v err=%v", rows, err)
	}
}

func TestCorruptChunkAndUnsupportedVersion(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-corrupt"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	v, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, FsChunkSize: 65536, NodeID: "go-c1"})
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	if _, err := v.FS.WriteFile(ctx, "/secret.txt", []byte("integrity")); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if _, err := v.Sync(ctx); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	_ = v.Close()

	keys, err := bucklite.MemoryListKeys(uri, "chunks/fs/")
	if err != nil || len(keys) != 1 {
		t.Fatalf("expected 1 chunk key, got %v err=%v", keys, err)
	}
	if err := bucklite.MemoryPutRaw(uri, keys[0], []byte("BKC1badcorruptbytes")); err != nil {
		t.Fatalf("MemoryPutRaw failed: %v", err)
	}

	r, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, ReadOnly: true, Hydration: bucklite.OnDemand})
	if err != nil {
		t.Fatalf("open reader failed: %v", err)
	}
	defer func() { _ = r.Close() }()
	if _, err := r.FS.ReadFile(ctx, "/secret.txt"); !bucklite.IsCode(err, bucklite.ErrCorruptChunk) {
		t.Fatalf("expected ERR_CORRUPT_CHUNK, got %v", err)
	}

	badURI := "memory://go-bad-ver"
	_ = bucklite.MemoryReset(badURI)
	defer func() { _ = bucklite.MemoryReset(badURI) }()
	badFmt := `{"spec_version":99,"hash_algo":"blake3","fs_chunk_size":2097152,"db_page_size":4096,"db_block_pages":16,"compression":"zstd","sync_mode":"single_writer"}`
	if err := bucklite.MemoryPutRaw(badURI, "format.json", []byte(badFmt)); err != nil {
		t.Fatalf("MemoryPutRaw format.json failed: %v", err)
	}
	if _, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: badURI}); !bucklite.IsCode(err, bucklite.ErrUnsupportedVersion) {
		t.Fatalf("expected ERR_UNSUPPORTED_VERSION, got %v", err)
	}
}

func TestConcurrentGoroutinesAndModeACASRace(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-conc"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	v, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, NodeID: "go-conc-main"})
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	if err := v.DB.ExecuteBatch(ctx, "CREATE TABLE c (id INTEGER PRIMARY KEY, val TEXT);"); err != nil {
		t.Fatalf("ddl failed: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := fmt.Sprintf("/conc/item-%d.txt", idx)
			if _, err := v.FS.WriteFile(ctx, p, []byte(fmt.Sprintf("payload-%d", idx))); err != nil {
				errCh <- err
				return
			}
			rng, err := v.FS.ReadRange(ctx, p, 0, 7)
			if err != nil || string(rng) != "payload" {
				errCh <- fmt.Errorf("bad range: %q err=%v", string(rng), err)
				return
			}
			if _, err := v.DB.Execute(ctx, "INSERT INTO c (id, val) VALUES (?, ?)", idx, fmt.Sprintf("v-%d", idx)); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent op failed: %v", e)
	}
	if _, err := v.Sync(ctx); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	_ = v.Close()

	// 5 Mode A writers race Sync concurrently: 1 winner, 4 ErrFenced.
	writers := make([]*bucklite.Vault, 5)
	for i := range writers {
		w, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, NodeID: fmt.Sprintf("go-racer-%d", i)})
		if err != nil {
			t.Fatalf("open racer %d failed: %v", i, err)
		}
		if _, err := w.DB.Execute(ctx, "INSERT INTO c (id, val) VALUES (?, ?)", 100+i, fmt.Sprintf("r-%d", i)); err != nil {
			t.Fatalf("racer insert failed: %v", err)
		}
		writers[i] = w
	}
	resCh := make(chan error, 5)
	for _, w := range writers {
		wg.Add(1)
		go func(wv *bucklite.Vault) {
			defer wg.Done()
			_, err := wv.Sync(ctx)
			resCh <- err
		}(w)
	}
	wg.Wait()
	close(resCh)
	for _, w := range writers {
		_ = w.Close()
	}

	winners, fenced := 0, 0
	for err := range resCh {
		if err == nil {
			winners++
		} else if bucklite.IsCode(err, bucklite.ErrFenced) {
			fenced++
		} else {
			t.Fatalf("unexpected racer error: %v", err)
		}
	}
	if winners != 1 || fenced != 4 {
		t.Fatalf("expected 1 winner and 4 fenced, got winners=%d fenced=%d", winners, fenced)
	}
}

func TestAutoSyncGracePeriodAndVFSEdgeCases(t *testing.T) {
	ctx := context.Background()
	uri := "memory://go-autosync"
	_ = bucklite.MemoryReset(uri)
	defer func() { _ = bucklite.MemoryReset(uri) }()

	v, err := bucklite.OpenVault(ctx, bucklite.Config{
		Bucket:             uri,
		FsChunkSize:        65536,
		NodeID:             "go-auto",
		AutoSyncIntervalMs: 50,
	})
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	if _, err := v.FS.WriteFile(ctx, "/auto.txt", []byte("auto-synced")); err != nil {
		t.Fatalf("write auto failed: %v", err)
	}
	if _, err := v.FS.WriteFile(ctx, "/empty.bin", []byte{}); err != nil {
		t.Fatalf("write empty failed: %v", err)
	}
	if got, err := v.FS.ReadFile(ctx, "/empty.bin"); err != nil || len(got) != 0 {
		t.Fatalf("empty file mismatch: %v err=%v", got, err)
	}
	uni := "/日本語/émoji 🚀/note.txt"
	if _, err := v.FS.WriteFile(ctx, uni, []byte("unicode")); err != nil {
		t.Fatalf("write unicode failed: %v", err)
	}
	if got, err := v.FS.ReadFile(ctx, uni); err != nil || string(got) != "unicode" {
		t.Fatalf("unicode read mismatch: %q err=%v", string(got), err)
	}
	if _, err := v.FS.Mkdir(ctx, "/parent/child", true); err != nil {
		t.Fatalf("mkdir failed: %v", err)
	}
	if err := v.FS.Rename(ctx, "/parent", "/parent/child/moved"); !bucklite.IsCode(err, bucklite.ErrInvalidInput) {
		t.Fatalf("expected ERR_INVALID_INPUT, got %v", err)
	}
	if err := v.DB.ExecuteBatch(ctx, "CREATE TABLE a (id INTEGER PRIMARY KEY); INSERT INTO a VALUES (7);"); err != nil {
		t.Fatalf("ddl failed: %v", err)
	}

	// Wait for periodic auto-sync to push manifests/head.json.
	synced := false
	for i := 0; i < 40; i++ {
		keys, _ := bucklite.MemoryListKeys(uri, "manifests/head.json")
		if len(keys) > 0 {
			synced = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !synced {
		t.Fatal("expected auto-sync to publish manifests/head.json")
	}
	_ = v.Close()

	r, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, ReadOnly: true, Hydration: bucklite.OnDemand})
	if err != nil {
		t.Fatalf("open reader failed: %v", err)
	}
	got, err := r.FS.ReadFile(ctx, "/auto.txt")
	if err != nil || string(got) != "auto-synced" {
		t.Fatalf("unexpected auto file: %q err=%v", string(got), err)
	}
	_ = r.Close()

	// Grace period boundary.
	g, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, FsChunkSize: 65536, NodeID: "go-gc"})
	if err != nil {
		t.Fatalf("open gc vault failed: %v", err)
	}
	defer func() { _ = g.Close() }()
	_, _ = g.FS.WriteFile(ctx, "/temp.txt", bytes.Repeat([]byte("t"), 512))
	_, _ = g.Sync(ctx)
	_ = g.FS.Unlink(ctx, "/temp.txt")
	_, _ = g.Sync(ctx)
	grace := uint64(60000)
	resKeep, err := g.CompactAndGC(ctx, &bucklite.GcOptions{GracePeriodMs: &grace})
	if err != nil || resKeep.DeletedChunks != 0 {
		t.Fatalf("expected 0 deleted within grace, got %+v err=%v", resKeep, err)
	}
	oldTs := uint64(time.Now().UnixMilli() - 120000)
	_, _ = bucklite.MemoryBackdate(uri, "chunks/fs/", oldTs)
	resSweep, err := g.CompactAndGC(ctx, &bucklite.GcOptions{GracePeriodMs: &grace})
	if err != nil || resSweep.DeletedChunks < 1 {
		t.Fatalf("expected >=1 deleted after grace, got %+v err=%v", resSweep, err)
	}
}

func TestLocalDirEncryptionDurabilityAndPITR(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	uri := "file://" + dir
	keyHex := "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"

	w, err := bucklite.OpenVault(ctx, bucklite.Config{
		Bucket:          uri,
		Durability:      bucklite.DurabilitySyncOnCommit,
		EncryptionKey:   keyHex,
		EncryptionKeyID: "go-key-1",
		NodeID:          "go-hardening-w",
	})
	if err != nil {
		t.Fatalf("open encrypted local vault failed: %v", err)
	}
	fmtMeta, err := w.Format()
	if err != nil || fmtMeta.Encryption == nil || fmtMeta.Encryption.KeyID != "go-key-1" {
		t.Fatalf("unexpected format encryption meta: %+v err=%v", fmtMeta, err)
	}

	if err := w.DB.ExecuteBatch(ctx, "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);"); err != nil {
		t.Fatalf("ddl failed: %v", err)
	}
	if _, err := w.DB.Execute(ctx, "INSERT INTO docs (id, body) VALUES (1, 'v1')"); err != nil {
		t.Fatalf("insert 1 failed: %v", err)
	}
	s1, err := w.Sync(ctx)
	if err != nil {
		t.Fatalf("sync 1 failed: %v", err)
	}
	if _, err := w.DB.Execute(ctx, "INSERT INTO docs (id, body) VALUES (2, 'v2')"); err != nil {
		t.Fatalf("insert 2 failed: %v", err)
	}

	// Reader without key must fail.
	if _, err := bucklite.OpenVault(ctx, bucklite.Config{Bucket: uri, ReadOnly: true}); err == nil {
		t.Fatal("expected error opening encrypted vault without key")
	}

	// Reader with key immediately sees both rows thanks to DurabilitySyncOnCommit.
	r, err := bucklite.OpenVault(ctx, bucklite.Config{
		Bucket:        uri,
		EncryptionKey: keyHex,
		ReadOnly:      true,
		Hydration:     bucklite.OnDemand,
	})
	if err != nil {
		t.Fatalf("open encrypted reader failed: %v", err)
	}
	rows, err := r.DB.Query(ctx, "SELECT id FROM docs ORDER BY id")
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected 2 durable rows, got %+v err=%v", rows, err)
	}
	_ = r.Close()

	// Restore back to s1.CurrentTxID.
	pts, err := w.ListRestorePoints(ctx)
	if err != nil || len(pts) < 2 {
		t.Fatalf("expected >=2 restore points, got %+v err=%v", pts, err)
	}
	tx1 := s1.CurrentTxID
	res, err := w.Restore(ctx, bucklite.RestoreTarget{TxID: &tx1})
	if err != nil || res.RestoredFromTxID != tx1 {
		t.Fatalf("restore failed: %+v err=%v", res, err)
	}
	rowsAfter, err := w.DB.Query(ctx, "SELECT id, body FROM docs")
	if err != nil || len(rowsAfter) != 1 || rowsAfter[0]["body"] != "v1" {
		t.Fatalf("unexpected rows after restore: %+v err=%v", rowsAfter, err)
	}
	_ = w.Close()
}
