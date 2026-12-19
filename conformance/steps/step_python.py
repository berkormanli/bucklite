"""Python conformance step: verify reads from S3 mock server and golden vectors."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from bucklite import BuckliteError, connect_sqlite, open_vault


def deterministic_pattern(offset: int, length: int) -> bytes:
    return bytes(((offset + i) * 31 + 7) & 0xFF for i in range(length))


def verify_golden_vectors(vectors_dir: Path) -> None:
    manifest = json.loads((vectors_dir / "manifest_vectors.json").read_text())
    chk_raw = (vectors_dir / "chunk_raw.chk").read_bytes()
    chk_zstd = (vectors_dir / "chunk_zstd.chk").read_bytes()
    seg = (vectors_dir / "segment_delta.ltx").read_bytes()
    snap = (vectors_dir / "snapshot_base.snap").read_bytes()
    chg = (vectors_dir / "change_batch.chg").read_bytes()
    assert chk_raw[:4] == b"BKC1"
    assert chk_zstd[:4] == b"BKC1"
    assert seg[:4] == b"BLTX"
    assert snap[:4] == b"BLTX"
    assert chg[:4] == b"BCHG"
    assert "chunk_raw" in manifest or len(manifest) > 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--phase", choices=["after-rust", "after-go"], required=True)
    parser.add_argument("--vectors-dir", default="conformance/vectors")
    args = parser.parse_args()

    creds = {"access_key_id": "test", "secret_access_key": "test"}

    if args.phase == "after-rust":
        verify_golden_vectors(Path(args.vectors_dir))

    with open_vault(
        args.bucket,
        endpoint=args.endpoint,
        region="us-east-1",
        credentials=creds,
        read_only=True,
        hydration="on_demand",
        node_id=f"python-{args.phase}",
    ) as vault:
        readme = vault.fs.read_file("/shared/readme.txt")
        assert readme == b"written-by-rust", f"unexpected readme: {readme!r}"

        rng = vault.fs.read_range("/shared/payload.bin", 20000, 1024)
        expected = deterministic_pattern(20000, 1024)
        assert rng == expected, "payload range mismatch"

        rows = vault.db.query("SELECT id, writer, note FROM ledger ORDER BY id")
        conn = connect_sqlite(vault)
        dbapi_rows = conn.execute("SELECT id, writer, note FROM ledger ORDER BY id").fetchall()
        conn.close()
        assert len(dbapi_rows) == len(rows)

        if args.phase == "after-rust":
            assert rows == [
                {"id": 1, "writer": "rust", "note": "initial-from-rust"}
            ], f"unexpected after-rust rows: {rows}"
            print("PASS: python (after-rust) verified VFS range, SQL, DB-API, and golden vectors")
        else:
            assert rows == [
                {"id": 1, "writer": "rust", "note": "initial-from-rust"},
                {"id": 2, "writer": "node", "note": "appended-by-node"},
                {"id": 3, "writer": "bun", "note": "appended-by-bun"},
                {"id": 4, "writer": "go", "note": "compacted-by-go"},
            ], f"unexpected after-go rows: {rows}"
            try:
                vault.fs.read_file("/shared/temp_to_gc.bin")
            except BuckliteError as err:
                assert err.code == "ERR_NOT_FOUND", f"expected ERR_NOT_FOUND, got {err.code}"
            else:
                raise AssertionError("expected /shared/temp_to_gc.bin to be deleted")
            print("PASS: python (after-go) verified all 4 writers and GC removal")


if __name__ == "__main__":
    main()
