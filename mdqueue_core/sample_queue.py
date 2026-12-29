"""Loopback queue for packaged CPU samples. No Slurm or process calls here."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import time

from .accounts import Accounts, AccessDenied
from .ledger import Journal, Receipt, RequestConflict
from .preflight import Workspace


SAMPLES = {"quick": 2000, "standard": 200000}


def private(path):
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("Unsafe state path")
    Journal._check_private(path, is_dir=True)
    return path


def directory(root, owner, request=None):
    if not re.fullmatch("[0-9a-f]{32}", owner):
        raise AccessDenied()
    parent = private(root) / owner
    parent.mkdir(mode=0o700, exist_ok=True)
    ws = Workspace(private(parent))
    if request is None:
        return ws.root
    return ws.root / Journal._request_id(request)


def validate(label, sample):
    if (not isinstance(label, str) or label.strip() != label
            or not re.fullmatch(r"[\w][\w .-]{0,47}", label)
            or not isinstance(sample, str) or sample not in SAMPLES):
        raise ValueError("Invalid task")
    return json.dumps([label, sample, SAMPLES[sample]], ensure_ascii=False).encode()


@contextmanager
def slot(root):
    # One worker per instance. A lost lock is not proof a child has exited.
    path = private(root) / "worker.lock"
    Journal._check_private(path, is_dir=False)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as lock:
        if not os.path.samestat(os.fstat(lock.fileno()), path.lstat()):
            raise ValueError("Worker lock identity changed")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def abandoned(db, now):
    db.execute("""UPDATE cpu_tasks SET state='UNKNOWN',reason='INTERRUPTED',updated=?
                  WHERE state IN ('PREPARING','RUNNING','VERIFYING')""", (now,))


class Admission:
    """The journal dispatches to an application queue only. No user commands."""
    def __init__(self, accounts, owner, request):
        self.accounts, self.owner, self.request = accounts, owner, request
        self.scope = hashlib.sha256(("sample-v1/" + owner).encode()).hexdigest()

    def dispatch(self, marker, payload):
        with self.accounts.transaction() as db:
            row = db.execute("""SELECT id,label,sample FROM cpu_tasks
                WHERE owner=? AND request=? AND marker IS NULL AND state='RESERVED'""",
                (self.owner, self.request)).fetchone()
            if not row or validate(row["label"], row["sample"]) != payload:
                raise RequestConflict()
            db.execute("UPDATE cpu_tasks SET marker=? WHERE id=?", (marker, row["id"]))
            return Receipt(marker, str(row["id"]))

    def lookup(self, marker):
        with self.accounts.transaction() as db:
            rows = db.execute("SELECT id FROM cpu_tasks WHERE owner=? AND request=? AND marker=?",
                              (self.owner, self.request, marker)).fetchall()
        return [Receipt(marker, str(r[0])) for r in rows]


class SampleQueue:
    synthetic = False

    def __init__(self, root, *, new=False):
        if os.getuid() == 0 or os.getuid() != os.geteuid() or os.getgid() != os.getegid():
            raise AccessDenied()
        self.root = private(Path(root))
        lock = self.root / "worker.lock"
        if new:
            if any(self.root.iterdir()):
                raise ValueError("Use an empty private directory")
            lock.touch(mode=0o600, exist_ok=False)
        Journal._check_private(lock, is_dir=False)
        self.accounts = Accounts(self.root)
        with self.accounts.transaction() as db:
            if new:
                db.execute("""CREATE TABLE cpu_tasks(
                    id INTEGER PRIMARY KEY, owner TEXT NOT NULL REFERENCES users(user_id),
                    request TEXT NOT NULL, marker TEXT UNIQUE, label TEXT NOT NULL,
                    sample TEXT NOT NULL, total INTEGER NOT NULL, step INTEGER NOT NULL DEFAULT 0,
                    state TEXT NOT NULL DEFAULT 'RESERVED', reason TEXT, created INTEGER NOT NULL,
                    updated INTEGER NOT NULL, result BLOB, digest TEXT, exit_code INTEGER,
                    UNIQUE(owner,request))""")
                db.execute("""CREATE UNIQUE INDEX cpu_single_slot ON cpu_tasks((1))
                    WHERE state IN ('PREPARING','RUNNING','VERIFYING','UNKNOWN')""")
            else:
                db.execute("SELECT id FROM cpu_tasks LIMIT 1")
                if not db.execute("SELECT 1 FROM users WHERE role='admin'").fetchone():
                    raise AccessDenied()

    def _journal(self, owner, request):
        return Journal(directory(self.root, owner), Admission(self.accounts, owner, request))

    @staticmethod
    def _capacity(db, owner):
        if db.execute("SELECT count(*) FROM cpu_tasks WHERE owner=?", (owner,)).fetchone()[0] >= 100:
            raise RequestConflict()

    def preflight(self, bearer, label, sample):
        validate(label, sample)
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            self._capacity(db, owner)
        directory(self.root, owner)
        return {"total_steps": SAMPLES[sample], "sample": sample}

    def submit(self, bearer, request, label, sample):
        Journal._request_id(request)
        payload = validate(label, sample)
        now = int(time.time())
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            old = db.execute("SELECT * FROM cpu_tasks WHERE owner=? AND request=?",
                             (owner, request)).fetchone()
            if old and (old["label"], old["sample"]) != (label, sample):
                raise RequestConflict()
            if not old:
                task_dir = directory(self.root, owner, request)
                if task_dir.is_symlink() or task_dir.exists():
                    raise RequestConflict()
                self._capacity(db, owner)
                db.execute("""INSERT INTO cpu_tasks(owner,request,label,sample,total,created,updated)
                    VALUES(?,?,?,?,?,?,?)""", (owner, request, label, sample, SAMPLES[sample], now, now))
        if old:
            return self.reconcile(bearer, request)
        row = self._journal(owner, request).submit(request, payload)
        return self._confirm(bearer, row)

    def _confirm(self, bearer, row):
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            if row.state == "SUBMITTED":
                db.execute("""UPDATE cpu_tasks SET state='QUEUED',updated=?
                    WHERE id=? AND owner=? AND request=? AND marker=? AND state='RESERVED'""",
                    (int(time.time()), row.native_id, owner, row.request_id, row.marker))
        return self.get(bearer, row.request_id)

    def reconcile(self, bearer, request):
        current = self.get(bearer, request)
        if current["submission_state"] != "UNKNOWN":
            return current
        owner = self.accounts.principal(bearer).user_id
        try:
            row = self._journal(owner, request).reconcile(request)
        except KeyError:
            return current
        return self._confirm(bearer, row)

    def get(self, bearer, request):
        Journal._request_id(request)
        for task in self.list_tasks(bearer):
            if task["request_id"] == request:
                return task
        raise AccessDenied()

    def list_tasks(self, bearer):
        with slot(self.root) as free, self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            rows = db.execute("SELECT * FROM cpu_tasks WHERE owner=? ORDER BY id DESC", (owner,)).fetchall()
            blocked = bool(db.execute("""SELECT 1 FROM cpu_tasks WHERE state='UNKNOWN'
                OR (? AND state IN ('PREPARING','RUNNING','VERIFYING'))""", (free,)).fetchone())
        result = []
        for r in rows:
            if free and r["state"] in ("PREPARING", "RUNNING", "VERIFYING"):
                r = dict(r, state="UNKNOWN", reason="INTERRUPTED")
            pending = r["state"] == "RESERVED"
            result.append(dict(request_id=r["request"], label=r["label"], sample=r["sample"],
                synthetic=False, submission_state="UNKNOWN" if pending else "SUBMITTED",
                execution_state="UNCONFIRMED" if pending else r["state"], steps=r["step"],
                total_steps=r["total"], reason=r["reason"], created=r["created"], updated=r["updated"],
                exit_code=r["exit_code"], result_sha256=r["digest"],
                waiting_for_review=blocked and r["state"] == "QUEUED"))
        return result

    def result(self, bearer, request):
        Journal._request_id(request)
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            row = db.execute("""SELECT result,digest FROM cpu_tasks
                WHERE owner=? AND request=? AND state='COMPLETED'""", (owner, request)).fetchone()
            if not row or hashlib.sha256(row[0]).hexdigest() != row[1]:
                raise AccessDenied()
            return row[0]
