"""Tests for local dir backend, BKE1 encryption, sync_on_commit durability, and PITR restore."""

from __future__ import annotations

import pytest

import bucklite
from bucklite import BuckliteError


def test_local_dir_encryption_sync_on_commit_and_pitr(tmp_path) -> None:
    uri = f"file://{tmp_path}"
    key = "11" * 32
    wrong_key = "22" * 32

    with bucklite.open_vault(
        uri,
        durability="sync_on_commit",
        encryption_key=key,
        encryption_key_id="py-k1",
        node_id="py-hardening-w",
    ) as w:
        fmt = w.format
        assert fmt.encryption is not None
        assert fmt.encryption.algorithm == "aes256_gcm_bke1"
        assert fmt.encryption.key_id == "py-k1"

        w.db.execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);")
        w.db.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [1, "v1"])
        w.fs.write_file("/a.txt", b"alpha-v1")
        s1 = w.sync()

        w.db.execute("INSERT INTO docs (id, body) VALUES (?, ?)", [2, "v2"])
        w.fs.write_file("/a.txt", b"alpha-v2")

        # Missing key must fail clearly.
        with pytest.raises(BuckliteError):
            bucklite.open_vault(uri, read_only=True)

        # Wrong key must fail.
        with pytest.raises(BuckliteError):
            bucklite.open_vault(uri, encryption_key=wrong_key, read_only=True)

        # Right key immediately sees both rows because durability="sync_on_commit".
        with bucklite.open_vault(
            uri, encryption_key=key, read_only=True, hydration="on_demand"
        ) as r:
            rows = r.db.query("SELECT id, body FROM docs ORDER BY id")
            assert len(rows) == 2
            assert r.fs.read_file("/a.txt") == b"alpha-v2"

        # Restore back to s1.current_tx_id.
        pts = w.list_restore_points()
        assert len(pts) >= 2
        res = w.restore(txid=s1.current_tx_id)
        assert res.restored_from_txid == s1.current_tx_id
        assert res.new_txid > s1.current_tx_id

        rows_after = w.db.query("SELECT id, body FROM docs ORDER BY id")
        assert rows_after == [{"id": 1, "body": "v1"}]
        assert w.fs.read_file("/a.txt") == b"alpha-v1"
