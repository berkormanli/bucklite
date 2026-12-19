from __future__ import annotations

import asyncio
import json
import time
import apsw
import pytest

import bucklite
from bucklite import (
    BuckliteApswVFS,
    BuckliteError,
    async_open_vault,
    connect_sqlite,
    open_vault,
    register_sqlite_vfs,
)
from bucklite._native import _memory_backdate, _memory_list, _memory_put_raw, _memory_reset


def test_sync_vfs_crud_range_and_streams() -> None:
    uri = "memory://py-vfs-crud"
    _memory_reset(uri)
    with open_vault(uri, fs_chunk_size=65536, node_id="py-w1") as vault:
        assert vault.format.spec_version == 1
        assert vault.format.sync_mode == "single_writer"

        data = bytes((i * 17 + 3) % 256 for i in range(150_000))
        stat = vault.fs.write_file(
            "/docs/blob.bin",
            data,
            mime_type="application/octet-stream",
            meta={"source": "pytest"},
        )
        assert stat.size == len(data)
        assert stat.kind == "file"
        assert stat.mime_type == "application/octet-stream"
        assert stat.meta == {"source": "pytest"}

        assert vault.fs.read_file("/docs/blob.bin") == data
        assert vault.fs.read_range("/docs/blob.bin", 65000, 2000) == data[65000:67000]

        with vault.fs.open_write_stream("/stream/out.bin", mime_type="application/octet-stream") as ws:
            ws.write(b"chunk-1-")
            ws.write(b"chunk-2-")
            ws.write(b"chunk-3")
        assert ws.stat is not None
        assert ws.stat.size == 23

        streamed = b"".join(vault.fs.open_read_stream("/stream/out.bin"))
        assert streamed == b"chunk-1-chunk-2-chunk-3"

        vault.fs.mkdir("/archive", recursive=True)
        vault.fs.rename("/stream/out.bin", "/archive/out.bin")
        assert vault.fs.stat("/stream/out.bin") is None
        entries = vault.fs.readdir("/archive")
        assert [e.name for e in entries] == ["out.bin"]

        with pytest.raises(BuckliteError) as exc_info:
            vault.fs.rmdir("/archive", recursive=False)
        assert exc_info.value.code == "ERR_ALREADY_EXISTS" or exc_info.value.code == "ERR_INVALID_INPUT"

        vault.fs.unlink("/archive/out.bin")
        assert vault.fs.stat("/archive/out.bin") is None
        vault.fs.rmdir("/archive", recursive=False)

        with pytest.raises(BuckliteError) as missing_exc:
            vault.fs.read_file("/does/not/exist.txt")
        assert missing_exc.value.code == "ERR_NOT_FOUND"

    _memory_reset(uri)


def test_sync_db_blobs_transactions_and_dbapi() -> None:
    uri = "memory://py-db-test"
    _memory_reset(uri)
    with open_vault(uri, node_id="py-db") as vault:
        vault.db.execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, flag INTEGER, score REAL, raw BLOB);"
        )
        res = vault.db.execute(
            "INSERT INTO docs (id, title, flag, score, raw) VALUES (?, ?, ?, ?, ?)",
            [1, "hello", True, 3.25, b"\x00\x01\x02\xff"],
        )
        assert res.rows_affected == 1
        assert res.last_insert_rowid == 1

        row = vault.db.query_one("SELECT id, title, flag, score, raw FROM docs WHERE id = ?", [1])
        assert row is not None
        assert row["title"] == "hello"
        assert row["flag"] == 1
        assert row["score"] == 3.25
        assert row["raw"] == b"\x00\x01\x02\xff"

        # Transaction rollback on exception.
        with pytest.raises(RuntimeError):
            with vault.db.transaction() as tx:
                tx.execute(
                    "INSERT INTO docs (id, title, flag, score, raw) VALUES (?, ?, ?, ?, ?)",
                    [2, "rolled-back", False, 1.0, b"x"],
                )
                raise RuntimeError("boom")
        assert vault.db.query_one("SELECT * FROM docs WHERE id = 2") is None

        # DB-API 2.0 / sqlite3-compatible wrapper.
        conn = connect_sqlite(vault)
        cur = conn.executemany(
            "INSERT INTO docs (id, title, flag, score, raw) VALUES (?, ?, ?, ?, ?)",
            [(10, "a", 1, 1.5, b"aa"), (11, "b", 0, 2.5, b"bb")],
        )
        assert cur.rowcount == 2
        qcur = conn.execute("SELECT id, title, raw FROM docs ORDER BY id")
        assert [d[0] for d in qcur.description] == ["id", "title", "raw"]
        assert qcur.fetchone() == (1, "hello", b"\x00\x01\x02\xff")
        rest = qcur.fetchall()
        assert rest == [(10, "a", b"aa"), (11, "b", b"bb")]
        conn.close()

    _memory_reset(uri)


def test_mode_a_sync_fencing_readonly_and_gc() -> None:
    uri = "memory://py-mode-a"
    _memory_reset(uri)
    writer_a = open_vault(uri, node_id="py-a", fs_chunk_size=65536)
    writer_a.db.execute_batch("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT);")
    writer_a.db.execute("INSERT INTO kv (k, v) VALUES (?, ?)", ["k1", "v1"])
    writer_a.fs.write_file("/keep.txt", b"keep-me")
    writer_a.fs.write_file("/drop.txt", b"drop-me-" * 100)
    sync_a = writer_a.sync()
    assert sync_a.pushed_tx_count >= 1

    # Read-only node cannot write.
    reader = open_vault(uri, read_only=True, hydration="on_demand")
    assert reader.fs.read_file("/keep.txt") == b"keep-me"
    assert reader.db.query_one("SELECT v FROM kv WHERE k = ?", ["k1"]) == {"v": "v1"}
    with pytest.raises(BuckliteError) as ro_exc:
        reader.fs.write_file("/nope.txt", b"x")
    assert ro_exc.value.code == "ERR_READ_ONLY"
    reader.close()

    # Writer B advances head.json.
    writer_b = open_vault(uri, node_id="py-b", fs_chunk_size=65536)
    writer_b.db.execute("INSERT INTO kv (k, v) VALUES (?, ?)", ["k2", "v2"])
    writer_b.fs.unlink("/drop.txt")
    writer_b.sync()

    # Stale Writer A is fenced on sync.
    writer_a.db.execute("INSERT INTO kv (k, v) VALUES (?, ?)", ["k3", "stale"])
    with pytest.raises(BuckliteError) as fenced_exc:
        writer_a.sync()
    assert fenced_exc.value.code == "ERR_FENCED"
    writer_a.close()

    # Backdate and compact+GC from Writer B.
    updated = _memory_backdate(uri, "", 1_000)
    assert updated > 0
    gc = writer_b.compact_and_gc(
        force_compaction=True,
        retention_window_ms=0,
        grace_period_ms=0,
    )
    assert gc.compacted is True
    assert gc.deleted_chunks >= 1
    assert gc.reclaimed_bytes > 0
    writer_b.close()
    _memory_reset(uri)


def test_mode_b_multi_writer_convergence() -> None:
    uri = "memory://py-mode-b"
    _memory_reset(uri)
    n1 = open_vault(uri, sync_mode="multi_writer", vfs_conflict_policy="lww", node_id="py-n1")
    n2 = open_vault(uri, sync_mode="multi_writer", vfs_conflict_policy="lww", node_id="py-n2")

    n1.db.execute_batch("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);")
    n1.db.enable_multi_writer_table("notes")
    n1.db.execute("INSERT INTO notes (id, body) VALUES (?, ?)", [1, "from-n1"])
    n1.fs.write_file("/shared/n1.txt", b"node-1")
    n1.sync()

    n2.db.execute_batch("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);")
    n2.db.enable_multi_writer_table("notes")
    n2.sync()
    n2.db.execute("INSERT INTO notes (id, body) VALUES (?, ?)", [2, "from-n2"])
    n2.fs.write_file("/shared/n2.txt", b"node-2")
    n2.sync()

    res1 = n1.sync()
    assert "py-n2" in res1.merged_peer_nodes
    rows = n1.db.query("SELECT id, body FROM notes ORDER BY id")
    assert rows == [{"id": 1, "body": "from-n1"}, {"id": 2, "body": "from-n2"}]
    assert n1.fs.read_file("/shared/n2.txt") == b"node-2"

    n1.close()
    n2.close()
    _memory_reset(uri)


def test_asyncio_api_and_apsw_vfs_adapter() -> None:
    async def _run() -> None:
        uri = "memory://py-async"
        _memory_reset(uri)
        async with await async_open_vault(uri, node_id="py-async-1") as vault:
            await vault.fs.write_file("/a/file.txt", b"async hello world")
            assert await vault.fs.read_range("/a/file.txt", 6, 5) == b"hello"

            async with vault.fs.open_write_stream("/a/stream.txt") as ws:
                await ws.write(b"part1-")
                await ws.write(b"part2")
            chunks = [c async for c in await vault.fs.open_read_stream("/a/stream.txt")]
            assert b"".join(chunks) == b"part1-part2"

            await vault.db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT);")
            async with vault.db.transaction() as tx:
                await tx.execute("INSERT INTO t (id, val) VALUES (?, ?)", [1, "ok"])
            assert await vault.db.query_one("SELECT val FROM t WHERE id = 1") == {"val": "ok"}
            await vault.sync()

        # Verify APSW VFS adapter directly (works with or without apsw package installed).
        with open_vault(uri, node_id="py-apsw") as vault:
            vfs = BuckliteApswVFS(vault, name="bucklite-test")
            assert vfs.xFullPathname("dbs/sample.db") == "/dbs/sample.db"
            f = vfs.xOpen("/dbs/sample.db", [])
            f.xWrite(b"SQLite format 3\x00" + b"\x01" * 100, 0)
            f.xSync(0)
            assert vfs.xAccess("/dbs/sample.db", 0) is True
            assert f.xFileSize() == 116
            f.xClose()

            f2 = vfs.xOpen("/dbs/sample.db", [])
            assert f2.xRead(16, 0) == b"SQLite format 3\x00"
            f2.xClose()
            vfs.xDelete("/dbs/sample.db", True)
            assert vfs.xAccess("/dbs/sample.db", 0) is False

        _memory_reset(uri)

    asyncio.run(_run())
    assert hasattr(bucklite, "open_vault")


def test_e2e_corrupt_chunk_and_unsupported_version() -> None:
    uri = "memory://py-corrupt"
    _memory_reset(uri)
    with open_vault(uri, fs_chunk_size=65536, node_id="py-c1") as vault:
        vault.fs.write_file("/secret.txt", b"do-not-corrupt-me")
        vault.sync()

    chk_keys = _memory_list(uri, "chunks/fs/")
    assert len(chk_keys) == 1
    _memory_put_raw(uri, chk_keys[0], b"BKC1\xff\xff\xff\xffbad")

    with open_vault(uri, read_only=True, hydration="on_demand") as reader:
        with pytest.raises(BuckliteError) as exc_info:
            reader.fs.read_file("/secret.txt")
        assert exc_info.value.code == "ERR_CORRUPT_CHUNK"
    _memory_reset(uri)

    bad_uri = "memory://py-bad-ver"
    _memory_reset(bad_uri)
    bad_fmt = {
        "spec_version": 99,
        "hash_algo": "blake3",
        "fs_chunk_size": 2_097_152,
        "db_page_size": 4096,
        "db_block_pages": 16,
        "compression": "zstd",
        "sync_mode": "single_writer",
    }
    _memory_put_raw(bad_uri, "format.json", json.dumps(bad_fmt).encode("utf-8"))
    with pytest.raises(BuckliteError) as ver_exc:
        open_vault(bad_uri)
    assert ver_exc.value.code == "ERR_UNSUPPORTED_VERSION"
    _memory_reset(bad_uri)


def test_real_apsw_vfs_end_to_end() -> None:
    uri = "memory://py-real-apsw"
    _memory_reset(uri)
    vfs_name = f"bucklite-apsw-{int(time.time() * 1000)}"
    with open_vault(uri, fs_chunk_size=65536, node_id="py-apsw-real") as vault:
        _vfs = register_sqlite_vfs(vault, name=vfs_name)
        conn = apsw.Connection("/dbs/apsw.sqlite", vfs=vfs_name)
        cur = conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        cur.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "stored-via-real-apsw"))
        conn.close()

        stat = vault.fs.stat("/dbs/apsw.sqlite")
        assert stat is not None and stat.size > 0

        conn2 = apsw.Connection("/dbs/apsw.sqlite", vfs=vfs_name)
        rows = list(conn2.cursor().execute("SELECT id, label FROM items ORDER BY id"))
        conn2.close()
        assert rows == [(1, "stored-via-real-apsw")]
        del _vfs
    _memory_reset(uri)


def test_asyncio_concurrency_and_mode_a_cas_race() -> None:
    async def _run() -> None:
        uri = "memory://py-conc"
        _memory_reset(uri)
        async with await async_open_vault(uri, node_id="py-conc-main") as vault:
            await vault.db.execute_batch("CREATE TABLE c (id INTEGER PRIMARY KEY, val TEXT);")

            async def worker(i: int) -> None:
                p = f"/conc/item-{i}.txt"
                await vault.fs.write_file(p, f"payload-{i}".encode("utf-8"))
                assert await vault.fs.read_range(p, 0, 7) == b"payload"
                await vault.db.execute("INSERT INTO c (id, val) VALUES (?, ?)", [i, f"v-{i}"])

            await asyncio.gather(*(worker(i) for i in range(8)))
            assert len(await vault.db.query("SELECT id FROM c")) == 8
            await vault.sync()

        # 5 concurrent Mode A writers racing If-Match: exactly 1 winner, 4 ERR_FENCED.
        writers = [await async_open_vault(uri, node_id=f"py-racer-{i}") for i in range(5)]
        for i, w in enumerate(writers):
            await w.db.execute("INSERT INTO c (id, val) VALUES (?, ?)", [100 + i, f"r-{i}"])
        results = await asyncio.gather(*(w.sync() for w in writers), return_exceptions=True)
        winners = [r for r in results if not isinstance(r, BaseException)]
        fenced = [r for r in results if isinstance(r, BuckliteError) and r.code == "ERR_FENCED"]
        assert len(winners) == 1, f"expected 1 winner, got {results}"
        assert len(fenced) == 4, f"expected 4 ERR_FENCED, got {results}"
        for w in writers:
            await w.close()
        _memory_reset(uri)

    asyncio.run(_run())


def test_auto_sync_grace_period_and_vfs_edge_cases() -> None:
    uri = "memory://py-autosync"
    _memory_reset(uri)
    with open_vault(uri, fs_chunk_size=65536, node_id="py-auto", auto_sync_interval_ms=50) as vault:
        vault.fs.write_file("/auto.txt", b"auto-synced")
        vault.fs.write_file("/empty.bin", b"")
        assert vault.fs.read_file("/empty.bin") == b""
        assert vault.fs.read_range("/empty.bin", 0, 10) == b""
        uni = "/日本語/émoji 🚀/note.txt"
        vault.fs.write_file(uni, b"unicode")
        assert vault.fs.read_file(uni) == b"unicode"

        # Rename error edge cases.
        vault.fs.mkdir("/parent/child", recursive=True)
        with pytest.raises(BuckliteError) as exc:
            vault.fs.rename("/parent", "/parent/child/moved")
        assert exc.value.code == "ERR_INVALID_INPUT"
        with pytest.raises(BuckliteError) as exc:
            vault.fs.rename("/missing.txt", "/dest.txt")
        assert exc.value.code == "ERR_NOT_FOUND"

        vault.db.execute_batch("CREATE TABLE a (id INTEGER PRIMARY KEY); INSERT INTO a VALUES (7);")
        deadline = time.time() + 1.5
        while time.time() < deadline:
            if "manifests/head.json" in _memory_list(uri):
                break
            time.sleep(0.03)
        assert "manifests/head.json" in _memory_list(uri)

    # Verify cold reader sees auto-synced state.
    with open_vault(uri, read_only=True, hydration="on_demand") as reader:
        assert reader.fs.read_file("/auto.txt") == b"auto-synced"
        assert reader.db.query_one("SELECT id FROM a") == {"id": 7}

    # Grace period boundary: fresh orphan kept, old orphan swept.
    with open_vault(uri, fs_chunk_size=65536, node_id="py-gc") as vault:
        vault.fs.write_file("/ephemeral.txt", b"bye" * 200)
        vault.sync()
        vault.fs.unlink("/ephemeral.txt")
        vault.sync()
        gc_keep = vault.compact_and_gc(force_compaction=False, grace_period_ms=60_000)
        assert gc_keep.deleted_chunks == 0
        _memory_backdate(uri, "chunks/fs/", int(time.time() * 1000) - 120_000)
        gc_sweep = vault.compact_and_gc(force_compaction=False, grace_period_ms=60_000)
        assert gc_sweep.deleted_chunks >= 1
    _memory_reset(uri)
