"""CPU pilot only. Run in a trusted batch supervisor, outside arbitrary job code.

The coordinator is responsible for installed identities, authenticated IPC
and isolation of the private journal from the job. No endpoint or dispatcher.
Only an initial segment can be launched here. Never adopt a running PID.
"""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import sys
import threading
import time
import uuid

from .checkpoint import (ExitEvidence, PauseIntent, _digest, _file, _hash,
                         check_pause)
from .ledger import Journal
from .native import NativeReader, _program
from .observations import JobBinding
from .segment_log import snapshot, verify_segment
from .slot_probe import Allocation, SlotProbe, job_group, released, require


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _boot():
    return str(uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip()))


def _group(proc):
    lines = (proc / "cgroup").read_text().splitlines()
    require(len(lines) == 1)
    hierarchy, controllers, path = lines[0].split(":", 2)
    require(hierarchy == "0" and not controllers and path.startswith("/"))
    return path


def _identity(proc, program, directory, argv, native, *, ready=False):
    require(proc.poll() is None)
    root = Path("/proc") / str(proc.pid)
    status = (root / "stat").read_text().rsplit(") ", 1)[1].split()
    require(status[0] in {"D", "R", "S"} and int(status[1]) == os.getpid())
    fields = (root / "status").read_text()
    if ready:
        # Do not turn an early startup signal into an uncontrolled termination.
        masks = re.findall(r"^SigCgt:[ \t]*([a-fA-F0-9]+)$", fields, re.M)
        require(len(masks) == 1 and int(masks[0], 16) & (1 << (signal.SIGTERM - 1)))
    uid = re.findall(r"^Uid:\s*(.*)$", fields, re.M)
    require(len(uid) == 1 and uid[0].split() == [str(os.getuid())]*4)
    require(os.path.samefile(root / "exe", program) and os.path.samefile(root / "cwd", directory))
    require((root / "cmdline").read_bytes() == b"\0".join(map(os.fsencode, argv)) + b"\0")
    group = _group(root)
    require(group == _group(Path("/proc/self")))
    job_group(group, native)
    require(proc.poll() is None)
    return {"boot": _boot(), "pid": proc.pid, "birth": status[19], "group": group}


@dataclass(frozen=True)
class Origin:
    logical: str
    request: str
    binding_id: str
    version: int
    fingerprint: str
    job: JobBinding
    allocation: Allocation
    payload_sha256: str
    input_sha256: str
    program_sha256: str

    def validate(self):
        Journal._request_id(self.logical)
        Journal._request_id(self.request)
        self.job.validate()
        self.allocation.validate()
        a, b = self.allocation, self.job
        require((a.cluster, a.uid, a.native) == (b.cluster, b.uid, b.native_id))
        require(b.epoch == 1 and re.fullmatch("[a-f0-9]{32}", self.binding_id))
        require(type(self.version) is int and self.version > 0)
        require(all(_digest(x) for x in (self.fingerprint, self.payload_sha256, self.input_sha256, self.program_sha256)))


@contextmanager
def _root(directory, origin):
    Journal._check_private(directory, is_dir=True)
    require(directory.is_absolute() and directory.resolve(strict=True) == directory)
    require(sha256(os.fsencode(directory)).hexdigest() == origin.job.workdir_digest)
    root = os.open(directory, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        info = os.fstat(root)
        require(info.st_uid == os.getuid() and not info.st_mode & 0o077)
        require(os.path.samestat(info, directory.lstat()))
        yield root
        require(os.path.samestat(info, directory.lstat()))
    finally:
        os.close(root)


def _inode(root):
    s = os.fstat(root)
    return [s.st_dev, s.st_ino]


def _input(root, origin):
    with _file(root, "md.tpr") as (fd, info):
        require(_hash(fd, info.st_size) == origin.input_sha256)


def _clock(event, observed):
    elapsed = observed - event["requested"]
    mono = time.monotonic_ns() - event["monotonic"]
    require(0 < elapsed <= 120_000_000_000 and abs(elapsed - mono) < 1_000_000_000)


class Supervisor:
    """Install once from an authenticated exploration reservation, never client data.

    The script running this class must wait for its child, return success only
    after the raw receipt is committed, and never restart a segment on requeue.
    """
    def __init__(self, origin, directory, journal, reader, probe, *, enabled=False):
        require(type(origin) is Origin and type(journal) is Journal)
        require(type(reader) is NativeReader and type(probe) is SlotProbe and type(enabled) is bool)
        origin.validate()
        require(0 < os.getuid() == os.geteuid() == origin.job.uid == probe.uid)
        require(reader.uid == origin.job.uid and reader.build == "2026.3" and reader.pin == origin.program_sha256)
        self.origin, self.directory, self.journal = origin, Path(directory), journal
        self.reader, self.probe, self.enabled = reader, probe, enabled
        self._child = self._pidfd = self._identity = None
        self._parent = os.getpid()
        self._timed_out = False
        self._used = False
        self._lock = threading.Lock()
        self._key = (origin.logical, origin.job.epoch)
        self._argv = (str(reader.program), "mdrun", "-s", "md.tpr", "-deffnm", "md",
                      "-ntmpi", "1", "-ntomp", "1", "-nb", "cpu", "-pin", "off")
        self._install()

    def _install(self):
        with self.journal._transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS controlled_segments(
                logical TEXT, epoch INTEGER, request TEXT UNIQUE, allocation TEXT UNIQUE,
                origin TEXT, directory_id TEXT, status TEXT, action TEXT UNIQUE,
                event TEXT, receipt TEXT, PRIMARY KEY(logical, epoch))""")

    def _record(self, db, status):
        row = db.execute("SELECT * FROM controlled_segments WHERE logical=? AND epoch=?", self._key).fetchone()
        require(row and row["origin"] == canonical(asdict(self.origin)) and row["status"] == status)
        return row

    def _installed(self, root):
        a = self.origin.allocation
        with self.journal._transaction() as db:
            row = self.journal._row(db, self.origin.request)
            require((row["state"], row["marker"], row["native_id"]) == ("SUBMITTED", a.marker, a.native))
            reserved = db.execute("""SELECT * FROM work_reservations
                WHERE scope=? AND request_id=?""", (self.journal.scope, self.origin.request)).fetchone()
            require(reserved and reserved["directory_digest"] == self.origin.job.workdir_digest
                    and reserved["binding_id"] == self.origin.binding_id
                    and reserved["version"] == self.origin.version
                    and reserved["payload_sha256"] == row["digest"] == self.origin.payload_sha256)
        require(self.reader.signature == _program(self.reader.program, self.origin.program_sha256,
                                                   time.monotonic() + 10))
        _input(root, self.origin)

    def _preconditions(self):
        require(os.getpid() == self._parent and self.enabled and sys.platform == "linux" and hasattr(os, "pidfd_open")
                and hasattr(signal, "pidfd_send_signal") and os.getuid() == os.geteuid() == self.origin.job.uid)
        a = self.origin.allocation
        require(os.environ.get("SLURM_JOB_ID") == a.native)
        require(os.environ.get("SLURM_RESTART_COUNT", "0") == "0")
        job_group(_group(Path("/proc/self")), a.native)
        self.probe.running(a, self.directory)

    def _start(self):
        require(self._lock.acquire(blocking=False))
        try:
            return self._launch()
        finally:
            self._lock.release()

    def _launch(self):
        require(self.enabled)
        require(self._child is None and not self._used)
        self._used = True
        self._preconditions()
        a = self.origin.allocation
        with _root(self.directory, self.origin) as root:
            self._installed(root)
            # Standard Slurm streams are created before the batch script.
            names = set(os.listdir(root))
            allowed = {f"slurm-{a.native}.{ext}" for ext in ("out", "err")}
            require("md.tpr" in names and names - {"md.tpr"} <= allowed)
            for name in names & allowed:
                with _file(root, name) as (_, info):
                    require(info.st_size == 0)
            with _file(root, "md.tpr") as (fd, _):
                require(self.reader("tpr", fd).initial_step == 0)
            with self.journal._transaction() as db:
                db.execute("""INSERT INTO controlled_segments
                    (logical,epoch,request,allocation,origin,directory_id,status)
                    VALUES(?,?,?,?,?,?,'START_RESERVED')""",
                           (*self._key, self.origin.request, canonical([a.cluster, a.native]),
                            canonical(asdict(self.origin)), canonical(_inode(root))))
            self._preconditions()
            self._installed(root)
            require(os.path.samestat(os.fstat(root), self.directory.lstat()))
            require(set(os.listdir(root)) == names)
            self._stderr = "stderr-" + self.origin.request + ".log"
            out = os.open(self._stderr, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600, dir_fd=root)
            try:
                self._child = subprocess.Popen(self._argv, cwd=self.directory, stdin=subprocess.DEVNULL,
                                               stdout=subprocess.DEVNULL, stderr=out, close_fds=True,
                                               env={"LC_ALL":"C", "TZ":"UTC", "OMP_NUM_THREADS":"1",
                                                    "GMX_NO_QUOTES":"1", "PATH":os.defpath})
            finally:
                os.close(out)
            self._pidfd = os.pidfd_open(self._child.pid)
            self._identity = _identity(self._child, self.reader.program, self.directory, self._argv, a.native)
            with self.journal._transaction() as db:
                row = self._record(db, "START_RESERVED")
                require(row["directory_id"] == canonical(_inode(root)))
                db.execute("UPDATE controlled_segments SET status='LIVE',event=? WHERE logical=? AND epoch=?",
                           (canonical(self._identity), *self._key))

    def _same_child(self):
        require(self._child is not None and self._pidfd is not None)
        require(self._identity == _identity(self._child, self.reader.program, self.directory,
                                            self._argv, self.origin.allocation.native, ready=True))
        require(not select.select([self._pidfd], [], [], 0)[0])

    def _pause(self):
        # Serialize with wait and closing the descriptor. Never permit fd reuse.
        require(self._lock.acquire(blocking=False))
        try:
            return self._pause_once()
        finally:
            self._lock.release()

    def _pause_once(self):
        require(not self._timed_out)
        self._preconditions()
        self._same_child()
        with _root(self.directory, self.origin) as root:
            self._installed(root)
            event = dict(self._identity, stderr_name=self._stderr,
                         log=snapshot(root, "md.log"), stderr=snapshot(root, self._stderr),
                         previous=snapshot(root, "md.cpt", missing=True),
                         requested=time.time_ns(), monotonic=time.monotonic_ns())
            require(event["stderr"][2] > 0 and event["log"][2] > 0)
            action = str(uuid.uuid4())
            with self.journal._transaction() as db:
                row = self._record(db, "LIVE")
                require(row["directory_id"] == canonical(_inode(root)) and row["event"] == canonical(self._identity))
                db.execute("""UPDATE controlled_segments SET status='INTENT',action=?,event=?
                              WHERE logical=? AND epoch=?""", (action, canonical(event), *self._key))
            # Committed INTENT is never retried, even after a crash before send.
            self._preconditions()
            require(_group(Path("/proc/self")) == event["group"])
            require(os.path.samestat(os.fstat(root), self.directory.lstat()))
            _input(root, self.origin)
            require(snapshot(root, "md.cpt", missing=True) == event["previous"])
            require(time.monotonic_ns() - event["monotonic"] < 5_000_000_000)
            self._same_child()
            signal.pidfd_send_signal(self._pidfd, signal.SIGTERM)
            with self.journal._transaction() as db:
                self._record(db, "INTENT")
                db.execute("UPDATE controlled_segments SET status='SENT' WHERE logical=? AND epoch=?", self._key)
            return action

    def wait(self, timeout):
        with self._lock:
            return self._wait(timeout)

    def _wait(self, timeout):
        """Wait on the direct child. On timeout the owner must continue to wait."""
        require(os.getpid() == self._parent and self._child is not None and type(timeout) in (int, float) and 0 < timeout <= 120)
        try:
            code = self._child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self._timed_out = True
            with self.journal._transaction() as db:
                updated = db.execute("""UPDATE controlled_segments SET status='TIMEOUT'
                              WHERE logical=? AND epoch=? AND status IN ('INTENT','SENT')""", self._key)
                if updated.rowcount == 0:
                    self._timed_out = False
            raise
        if self._pidfd is None:
            return code
        try:
            require(select.select([self._pidfd], [], [], 0)[0])
            if code == 1 and self._identity:
                require(not self._timed_out)
                with self.journal._transaction() as db:
                    row = self._record(db, "SENT")
                    event = json.loads(row["event"])
                    require(all(event[k] == v for k,v in self._identity.items()))
                    now = time.time_ns()
                    _clock(event, now)
                    with _root(self.directory, self.origin) as root:
                        require(canonical(_inode(root)) == row["directory_id"])
                        cpt = snapshot(root, "md.cpt")
                        require(event["requested"] <= cpt[3] <= now)
                        require(not event["previous"] or cpt[4] != event["previous"][4])
                        receipt = canonical(dict(code=code, observed=now, cpt=cpt,
                                                 log=snapshot(root, "md.log"),
                                                 stderr=snapshot(root, self._stderr)))
                    db.execute("UPDATE controlled_segments SET status='WAITED',receipt=? WHERE logical=? AND epoch=?",
                               (receipt, *self._key))
                return 0  # wrapper only. The native code remains 1 in the journal.
            return code
        finally:
            os.close(self._pidfd)
            self._pidfd = None

    def verify(self):
        """Outside the allocation, same trusted host. Re-run this on each redemption."""
        require(sys.platform == "linux" and self._child is None and not self._used)
        with self.journal._transaction() as db:
            row = self._record(db, "WAITED")
        a, b = self.origin.allocation, self.origin.job
        event, receipt = json.loads(row["event"]), json.loads(row["receipt"])
        require(event["boot"] == _boot() and receipt["code"] == 1)
        observed = receipt["observed"]
        require(event["requested"] < observed <= event["requested"] + 120_000_000_000)
        begin, end = self.probe.finished(a, observed // 10**9)
        require(begin <= event["requested"] // 10**9)
        released(event["group"], a.native)
        with _root(self.directory, self.origin) as root:
            self._installed(root)
            require(row["directory_id"] == canonical(_inode(root)))
            for name, key in (("md.cpt", "cpt"), ("md.log", "log"), (event["stderr_name"], "stderr")):
                require(snapshot(root, name) == receipt[key])
            with _file(root, "md.cpt") as (fd, _):
                checkpoint = self.reader("cpt", fd)
            offsets = {r.name:r.offset for r in checkpoint.outputs}
            hashes = verify_segment(root, event, observed, offsets["md.log"])
            require(hashes == [receipt["log"][4], receipt["stderr"][4]])
            prior = event["previous"]
            intent = PauseIntent(b, row["action"], event["pid"], event["birth"], event["requested"],
                                 self.origin.input_sha256, prior[4] if prior else None,
                                 ("md.log", "md.xtc", "md.edr"), "md")
            # These assertions are derived only here, after the independent reads.
            evidence = ExitEvidence(b, intent.action_id, intent.pid, intent.birth, observed,
                                    scheduler_terminal=True, process_absent=True, controlled_stop=True,
                                    fresh_segment_footer=True, fatal_diagnostic=False,
                                    exit_code=receipt["code"], reader_profile="gromacs-2026.3")
            proof = check_pause(self.directory, intent, evidence, self.reader)
            require(proof.checkpoint_sha256 == receipt["cpt"][4] and proof.step == checkpoint.step)
            require(snapshot(root, event["stderr_name"]) == receipt["stderr"])
            require(snapshot(root, "md.log") == receipt["log"])
            return canonical(dict(origin=asdict(self.origin), proof=asdict(proof), directory=_inode(root),
                                  outputs=[asdict(r) for r in checkpoint.outputs], end=end, logs=hashes))
