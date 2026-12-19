"""Python sqlite3 / DB-API 2.0 adapter and APSW VFS extension for Bucklite."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any

from .errors import BuckliteError

if TYPE_CHECKING:
    from .sync_api import Vault, VaultDB

apilevel = "2.0"
threadsafety = 1
paramstyle = "qmark"


class BuckliteCursor:
    """PEP 249 (DB-API 2.0) cursor backed by Bucklite's synced SQLite engine."""

    def __init__(self, db: VaultDB) -> None:
        self._db = db
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount: int = -1
        self.lastrowid: int | None = None
        self.arraysize: int = 1
        self._closed = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise BuckliteError("ERR_INVALID_INPUT", "cursor is closed")

    def execute(self, sql: str, parameters: Sequence[Any] = ()) -> BuckliteCursor:
        self._ensure_open()
        stripped = sql.lstrip().upper()
        is_query = (
            stripped.startswith("SELECT")
            or stripped.startswith("WITH")
            or stripped.startswith("PRAGMA")
            or stripped.startswith("EXPLAIN")
            or "RETURNING" in stripped
        )
        if is_query:
            cols, raw_rows = self._db.query_raw(sql, list(parameters))
            self._rows = [tuple(r) for r in raw_rows]
            self._idx = 0
            self.description = [(c, None, None, None, None, None, None) for c in cols]
            self.rowcount = len(self._rows)
            self.lastrowid = None
        else:
            res = self._db.execute(sql, list(parameters))
            self._rows = []
            self._idx = 0
            self.description = None
            self.rowcount = res.rows_affected
            self.lastrowid = res.last_insert_rowid
        return self

    def executemany(
        self, sql: str, seq_of_parameters: Iterable[Sequence[Any]]
    ) -> BuckliteCursor:
        self._ensure_open()
        total = 0
        last_id: int | None = None
        for params in seq_of_parameters:
            res = self._db.execute(sql, list(params))
            total += res.rows_affected
            last_id = res.last_insert_rowid
        self._rows = []
        self._idx = 0
        self.description = None
        self.rowcount = total
        self.lastrowid = last_id
        return self

    def executescript(self, sql_script: str) -> BuckliteCursor:
        self._ensure_open()
        self._db.execute_batch(sql_script)
        self._rows = []
        self._idx = 0
        self.description = None
        self.rowcount = -1
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        self._ensure_open()
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        self._ensure_open()
        n = self.arraysize if size is None else size
        if n <= 0:
            return []
        end = min(self._idx + n, len(self._rows))
        out = self._rows[self._idx : end]
        self._idx = end
        return out

    def fetchall(self) -> list[tuple[Any, ...]]:
        self._ensure_open()
        out = self._rows[self._idx :]
        self._idx = len(self._rows)
        return out

    def close(self) -> None:
        self._closed = True
        self._rows = []

    def __iter__(self) -> BuckliteCursor:
        return self

    def __next__(self) -> tuple[Any, ...]:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row


class BuckliteConnection:
    """PEP 249 (DB-API 2.0) / sqlite3-like connection wrapper over `VaultDB`."""

    def __init__(self, db: VaultDB) -> None:
        self._db = db
        self._in_tx = False
        self._closed = False

    def cursor(self) -> BuckliteCursor:
        if self._closed:
            raise BuckliteError("ERR_INVALID_INPUT", "connection is closed")
        return BuckliteCursor(self._db)

    def execute(self, sql: str, parameters: Sequence[Any] = ()) -> BuckliteCursor:
        return self.cursor().execute(sql, parameters)

    def executemany(
        self, sql: str, seq_of_parameters: Iterable[Sequence[Any]]
    ) -> BuckliteCursor:
        return self.cursor().executemany(sql, seq_of_parameters)

    def executescript(self, sql_script: str) -> BuckliteCursor:
        return self.cursor().executescript(sql_script)

    def begin(self) -> None:
        if not self._in_tx:
            self._db.execute("BEGIN IMMEDIATE")
            self._in_tx = True

    def commit(self) -> None:
        if self._in_tx:
            self._db.execute("COMMIT")
            self._in_tx = False

    def rollback(self) -> None:
        if self._in_tx:
            self._db.execute("ROLLBACK")
            self._in_tx = False

    def close(self) -> None:
        if self._in_tx:
            self.rollback()
        self._closed = True

    def __enter__(self) -> BuckliteConnection:
        self.begin()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is not None:
            self.rollback()
        else:
            self.commit()


def _is_sidecar_path(path: str) -> bool:
    return path.endswith(("-journal", "-wal", "-shm"))


def _normalize_vfs_path(path: str) -> str:
    p = path.strip()
    if not p.startswith("/"):
        p = "/" + p
    return p


class BuckliteApswFile:
    """File implementation for APSW VFS backed by `vault.fs` (main DB) or RAM (sidecars)."""

    def __init__(
        self,
        vault: Vault,
        path: str,
        sidecars: dict[str, bytearray],
    ) -> None:
        self._vault = vault
        self._path = _normalize_vfs_path(path)
        self._is_sidecar = _is_sidecar_path(self._path)
        self._sidecars = sidecars
        self._buf: bytearray | None = None
        self._dirty = False

        if self._is_sidecar:
            if self._path not in self._sidecars:
                self._sidecars[self._path] = bytearray()
            self._buf = self._sidecars[self._path]

    def _ensure_loaded(self) -> bytearray:
        if self._buf is not None:
            return self._buf
        stat = self._vault.fs.stat(self._path)
        if stat is None:
            self._buf = bytearray()
        else:
            self._buf = bytearray(self._vault.fs.read_file(self._path))
        return self._buf

    def xRead(self, amount: int, offset: int) -> bytes:
        if self._is_sidecar or self._buf is not None:
            buf = self._ensure_loaded()
            if offset >= len(buf):
                return b""
            return bytes(buf[offset : offset + amount])
        stat = self._vault.fs.stat(self._path)
        if stat is None or offset >= stat.size:
            return b""
        read_len = min(amount, stat.size - offset)
        return self._vault.fs.read_range(self._path, offset, read_len)

    def xWrite(self, data: bytes, offset: int) -> None:
        buf = self._ensure_loaded()
        end = offset + len(data)
        if end > len(buf):
            buf.extend(b"\x00" * (end - len(buf)))
        buf[offset:end] = data
        self._dirty = True

    def xTruncate(self, newsize: int) -> None:
        buf = self._ensure_loaded()
        if newsize < len(buf):
            del buf[newsize:]
        elif newsize > len(buf):
            buf.extend(b"\x00" * (newsize - len(buf)))
        self._dirty = True

    def xSync(self, flags: int) -> None:
        if not self._is_sidecar and self._dirty and self._buf is not None:
            self._vault.fs.write_file(
                self._path, bytes(self._buf), mime_type="application/x-sqlite3"
            )
            self._dirty = False

    def xClose(self) -> None:
        if not self._is_sidecar and self._dirty and self._buf is not None:
            self._vault.fs.write_file(
                self._path, bytes(self._buf), mime_type="application/x-sqlite3"
            )
            self._dirty = False

    def xFileSize(self) -> int:
        if self._is_sidecar or self._buf is not None:
            return len(self._ensure_loaded())
        stat = self._vault.fs.stat(self._path)
        return stat.size if stat is not None else 0

    def xLock(self, level: int) -> None:
        return None

    def xUnlock(self, level: int) -> None:
        return None

    def xCheckReservedLock(self) -> bool:
        return False

    def xFileControl(self, op: int, ptr: int) -> bool:
        return False

    def xSectorSize(self) -> int:
        return 4096

    def xDeviceCharacteristics(self) -> int:
        return 0


class BuckliteApswVFS:
    """APSW-compatible VFS storing SQLite databases directly inside Bucklite's App-Level VFS."""

    def __init__(self, vault: Vault, name: str = "bucklite") -> None:
        self._vault = vault
        self.name = name
        self._sidecars: dict[str, bytearray] = {}

    def xFullPathname(self, name: str) -> str:
        return _normalize_vfs_path(name)

    def xAccess(self, pathname: str, flags: int) -> bool:
        p = _normalize_vfs_path(pathname)
        if _is_sidecar_path(p):
            return p in self._sidecars
        return self._vault.fs.stat(p) is not None

    def xDelete(self, filename: str, syncdir: bool) -> None:
        p = _normalize_vfs_path(filename)
        if _is_sidecar_path(p):
            self._sidecars.pop(p, None)
            return
        if self._vault.fs.stat(p) is not None:
            self._vault.fs.unlink(p)

    def xOpen(self, name: str, flags: list[int]) -> BuckliteApswFile:
        return BuckliteApswFile(self._vault, name, self._sidecars)


def connect_sqlite(vault: Vault) -> BuckliteConnection:
    """Returns a PEP 249 / sqlite3-compatible connection backed by `vault.db`."""
    return BuckliteConnection(vault.db)


def register_sqlite_vfs(vault: Vault, name: str = "bucklite") -> Any:
    """Registers a Bucklite-backed APSW VFS if `apsw` is installed.

    Returns the registered APSW VFS instance. Raises `ImportError` if `apsw` is not installed.
    """
    import apsw  # type: ignore[import-not-found]

    inner = BuckliteApswVFS(vault, name=name)

    class _RegisteredVFS(apsw.VFS):  # type: ignore[misc]
        def __init__(self) -> None:
            super().__init__(name, "")

        def xFullPathname(self, filename: str) -> str:
            return inner.xFullPathname(filename)

        def xAccess(self, pathname: str, flags: int) -> bool:
            return inner.xAccess(pathname, flags)

        def xDelete(self, filename: str, syncdir: bool) -> None:
            inner.xDelete(filename, syncdir)

        def xOpen(self, name_obj: Any, flags: list[int]) -> Any:
            path = name_obj.filename() if hasattr(name_obj, "filename") else str(name_obj)
            return inner.xOpen(path, flags)

    return _RegisteredVFS()
