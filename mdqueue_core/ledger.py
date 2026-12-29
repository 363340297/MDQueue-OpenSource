"""Local, single-user submission journal; no actual scheduler commands.

The adapter is trusted local deployment code. Its lookup must use an
exact correlation marker and verify scheduler identity and job ownership,
including accounting records for completed jobs. No absence result
authorizes a retry. This module is not a multi-user authorization layer.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Protocol, Sequence
import os
import re
import sqlite3
import stat
import uuid


@dataclass(frozen=True)
class Receipt:
    marker: str
    native_id: str


@dataclass(frozen=True)
class Submission:
    request_id: str
    marker: str
    state: str
    native_id: str | None


class Adapter(Protocol):
    # Stable scheduler/cluster identity, not a host address or credential.
    scope: str

    def dispatch(self, marker: str, payload: bytes) -> Receipt: ...
    def lookup(self, marker: str) -> Sequence[Receipt]: ...


class RequestConflict(ValueError):
    pass


class Journal:
    """Reserve before dispatch; never repeat a dispatch for a reserved ID.

    One private journal per OS account. An identical payload with a
    *different* request ID is an intentional separate job, not a retry.
    A future service must persist request IDs before dispatch and enforce
    directory/output conflicts independently.
    """

    def __init__(self, directory: Path, adapter: Adapter):
        self.adapter = adapter
        self.scope = adapter.scope
        if not isinstance(self.scope, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", self.scope):
            raise ValueError("Invalid adapter scope")
        directory = Path(directory)
        directory.mkdir(mode=0o700, exist_ok=True)
        self._check_private(directory, is_dir=True)
        self.path = directory / "journal.sqlite3"
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW
        try:
            fd = os.open(self.path, flags, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
        self._check_private(self.path, is_dir=False)
        self._check_sidecars(self.path)
        with self._transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS submissions (
                scope TEXT NOT NULL, request_id TEXT NOT NULL,
                digest TEXT NOT NULL, marker TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL CHECK (state IN ('SUBMITTING','UNKNOWN','SUBMITTED')),
                native_id TEXT, PRIMARY KEY(scope, request_id),
                UNIQUE(scope,native_id),
                CHECK ((state = 'SUBMITTED') = (native_id IS NOT NULL))
            )""")

    @staticmethod
    def _check_sidecars(database):
        for suffix in ("-journal", "-wal", "-shm"):
            path = Path(str(database) + suffix)
            try:
                # A concurrent SQLite commit may unlink this optional file
                # during lstat. Retry only that case, never an actual hard link.
                info = path.lstat()
                if info.st_nlink == 0:
                    info = path.lstat()
            except FileNotFoundError:
                continue
            Journal._check_info(info, is_dir=False)

    @staticmethod
    def _check_private(path, *, is_dir):
        Journal._check_info(path.lstat(), is_dir=is_dir)

    @staticmethod
    def _check_info(s, *, is_dir):
        expected = stat.S_ISDIR if is_dir else stat.S_ISREG
        if not expected(s.st_mode) or s.st_uid != os.getuid() or s.st_mode & 0o077:
            raise ValueError("Journal requires a private, current-user-owned directory and files")
        if not is_dir and s.st_nlink != 1:
            raise ValueError("Hard-linked journal refused")

    @contextmanager
    def _transaction(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _request_id(value):
        try:
            parsed = uuid.UUID(value)
        except (ValueError, TypeError, AttributeError):
            raise ValueError("Request ID must be a UUID") from None
        if parsed.version != 4 or str(parsed) != value:
            raise ValueError("Request ID must be a canonical UUID4")
        return value

    def _row(self, db, request_id):
        row = db.execute("SELECT * FROM submissions WHERE scope=? AND request_id=?",
                         (self.scope, request_id)).fetchone()
        if row is None:
            raise KeyError("Unknown request ID")
        return row

    @staticmethod
    def _view(row):
        return Submission(row["request_id"], row["marker"], row["state"], row["native_id"])

    def get(self, request_id: str) -> Submission:
        with self._transaction() as db:
            return self._view(self._row(db, self._request_id(request_id)))

    def submit(self, request_id: str, payload: bytes) -> Submission:
        request_id = self._request_id(request_id)
        if not isinstance(payload, bytes) or not 0 < len(payload) <= 1024 * 1024:
            raise ValueError("Payload must be nonempty bytes, at most one MiB")
        digest = sha256(payload).hexdigest()
        marker = "mdq-" + uuid.uuid4().hex
        with self._transaction() as db:
            row = db.execute("SELECT * FROM submissions WHERE scope=? AND request_id=?",
                             (self.scope, request_id)).fetchone()
            if row is not None:
                if row["digest"] != digest:
                    raise RequestConflict("Request ID already reserved for a different payload")
                return self._view(row)
            db.execute("INSERT INTO submissions VALUES (?,?,?,?,?,NULL)",
                       (self.scope, request_id, digest, marker, "SUBMITTING"))
        # The reservation is committed and durable before entering external code.
        # A crash anywhere from here forward leaves the ID reserved forever.
        try:
            receipt = self.adapter.dispatch(marker, payload)
        except Exception:
            return self._unknown(request_id)
        return self._accept(request_id, receipt)

    def _unknown(self, request_id):
        with self._transaction() as db:
            db.execute("UPDATE submissions SET state='UNKNOWN' WHERE scope=? AND request_id=? "
                       "AND state='SUBMITTING'", (self.scope, request_id))
            return self._view(self._row(db, request_id))

    def _accept(self, request_id, receipt):
        with self._transaction() as db:
            row = self._row(db, request_id)
            if row["state"] == "SUBMITTED":
                # A concurrent reconciliation may already have verified this ID.
                if receipt != Receipt(row["marker"], row["native_id"]):
                    raise RequestConflict("Conflicting scheduler receipt; manual review required")
                return self._view(row)
            valid = (isinstance(receipt, Receipt) and receipt.marker == row["marker"]
                     and isinstance(receipt.native_id, str)
                     and re.fullmatch(r"[1-9][0-9]{0,19}", receipt.native_id))
            if valid:
                bound = db.execute("SELECT request_id FROM submissions WHERE scope=? AND native_id=?",
                                   (self.scope, receipt.native_id)).fetchone()
                if bound is None:
                    db.execute("UPDATE submissions SET state='SUBMITTED', native_id=? "
                               "WHERE scope=? AND request_id=?",
                               (receipt.native_id, self.scope, request_id))
                    return self._view(self._row(db, request_id))
            db.execute("UPDATE submissions SET state='UNKNOWN' WHERE scope=? AND request_id=?",
                       (self.scope, request_id))
            return self._view(self._row(db, request_id))

    def reconcile(self, request_id: str) -> Submission:
        row = self.get(request_id)
        if row.state == "SUBMITTED":
            return row
        try:
            matches = list(self.adapter.lookup(row.marker))
        except Exception:
            return self._unknown(request_id)
        # No search, many matches, invalid marker, or unavailable accounting:
        # retain uncertainty. Never call dispatch from reconciliation.
        if len(matches) != 1:
            return self._unknown(request_id)
        return self._accept(request_id, matches[0])
