"""Controller-side single-use handoff. No submit, resume command or retry.

One trusted global admission database per test cluster. ALL ordinary work
must reserve admission here before dispatch. Never expose the controller DB
or its methods to job scripts. Bind worker calls to the verified TLS peer.
"""
from dataclasses import asdict, dataclass
import json
import uuid
import os
import re

from .bindings import AuthenticatedPeer, BindingAuthority
from .ledger import Journal
from .worker import WorkerReceipt
from .slot_probe import Allocation, SlotProbe, require, instant
from .slurm_adapter import IDENTIFIER
from .supervision import Origin, Supervisor, canonical, _root, _inode, _input
from .checkpoint import _file, _validate_outputs, OutputRecord, _digest
from .segment_log import _FATAL, snapshot


@dataclass(frozen=True)
class Handoff:
    logical: str
    epoch: int
    request: str
    proof: str


def _reserve(db, verified):
    data = json.loads(verified)
    origin, proof = data["origin"], data["proof"]
    logical = origin["logical"]
    epoch = origin["job"]["epoch"] + 1
    existing = db.execute("""SELECT * FROM single_resume WHERE logical=? AND epoch=?""",
                          (logical, epoch)).fetchone()
    if existing:
        require(existing["proof"] == verified)
        return existing["request"]
    request = str(uuid.uuid4())
    db.execute("""INSERT INTO single_resume VALUES(?,?,?,?,?,?,?,'READY')""",
               (logical, epoch, request, proof["action_id"], origin["allocation"]["cluster"],
                origin["job"]["workdir_digest"], verified))
    return request


def _take(db, request, verified):
    cursor = db.execute("""UPDATE single_resume SET state='CLAIMED'
        WHERE request=? AND proof=? AND state='READY'""", (request, verified))
    require(cursor.rowcount == 1)
    row = db.execute("SELECT * FROM single_resume WHERE request=?", (request,)).fetchone()
    return Handoff(row["logical"], row["epoch"], request, row["proof"])


def _bound(db, origin, peer):
    require(type(peer) is AuthenticatedPeer and peer.fingerprint == origin.fingerprint)
    row = db.execute("""SELECT b.* FROM worker_bindings b JOIN users u ON u.user_id=b.owner
                      WHERE b.binding_id=? AND b.active=1 AND u.enabled=1""", (origin.binding_id,)).fetchone()
    require(row and (row["owner"], row["uid"], row["cluster"], row["version"], row["fingerprint"]) ==
            (origin.job.owner_id, origin.job.uid, origin.job.cluster, origin.version, peer.fingerprint))


class PriorityGate:
    def __init__(self, authority, *, enabled=False):
        require(type(authority) is BindingAuthority and type(enabled) is bool)
        self.authority = authority
        self.accounts = authority.accounts
        self.enabled = enabled
        with self.accounts.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS managed_exploration(
                logical TEXT PRIMARY KEY, request TEXT UNIQUE, origin TEXT UNIQUE, admin TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS single_resume(
                logical TEXT, epoch INTEGER, request TEXT UNIQUE, action TEXT UNIQUE, cluster TEXT,
                directory TEXT, proof TEXT, state TEXT CHECK(state IN ('READY','CLAIMED')),
                PRIMARY KEY(logical,epoch), UNIQUE(cluster,directory))""")
            db.execute("""CREATE TABLE IF NOT EXISTS resume_dispatch_intent(
                request TEXT PRIMARY KEY REFERENCES single_resume(request),
                payload_digest TEXT NOT NULL, created INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS resume_observed(
                request TEXT PRIMARY KEY, allocation TEXT UNIQUE, step INTEGER, digest TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS ordinary_admission(
                request TEXT PRIMARY KEY, cluster TEXT, allocation TEXT UNIQUE, finished INTEGER)""")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS one_claim_per_cluster
                         ON single_resume(cluster) WHERE state='CLAIMED'""")

    def enroll(self, admin, origin, peer):
        """Explicit administrator provisioning, before the initial batch launch."""
        require(self.enabled and type(origin) is Origin)
        origin.validate()
        with self.accounts.transaction() as db:
            self.authority._admin(db, admin)
            _bound(db, origin, peer)
            account = self.accounts._principal(db, admin)
            grant = db.execute("""SELECT * FROM worker_grants WHERE binding_id=? AND version=?
                    AND request_id=? AND action='submit' AND state='RESOLVED'""",
                    (origin.binding_id, origin.version, origin.request)).fetchone()
            require(grant and grant["payload_sha256"] == origin.payload_sha256)
            receipt = WorkerReceipt(origin.binding_id, origin.version, grant["action_id"],
                                    origin.request, "SUBMITTED", origin.job.native_id)
            require(grant["receipt_digest"] == receipt.digest())
            db.execute("INSERT INTO managed_exploration VALUES(?,?,?,?)",
                       (origin.logical, origin.request, canonical(asdict(origin)), account.user_id))

    def start(self, runner, peer):
        require(self.enabled and type(runner) is Supervisor)
        with self.accounts.transaction() as db:
            _enrolled(db, runner.origin, peer)
            _drained(db, runner.origin.job.cluster)
            runner._start()

    def pause(self, runner, peer):
        require(self.enabled and type(runner) is Supervisor)
        with self.accounts.transaction() as db:
            _enrolled(db, runner.origin, peer)
            require(db.execute("""SELECT 1 FROM ordinary_admission
                               WHERE cluster=? AND finished IS NULL""",
                               (runner.origin.job.cluster,)).fetchone())
            return runner._pause()

    def admit(self, cluster, request):
        with self.accounts.transaction() as db:
            self._admit(db,cluster,request)

    @staticmethod
    def _admit(db,cluster,request):
        """Same transaction as an authenticated controller-side queue entry."""
        require(IDENTIFIER.fullmatch(cluster))
        Journal._request_id(request)
        db.execute("INSERT INTO ordinary_admission VALUES(?,?,NULL,NULL)", (request, cluster))

    def associate(self, request, allocation):
        """Only from the authenticated ordinary-job receipt, including exact submit time."""
        require(type(allocation) is Allocation)
        allocation.validate()
        with self.accounts.transaction() as db:
            row = db.execute("""UPDATE ordinary_admission SET allocation=? WHERE request=?
                              AND cluster=? AND allocation IS NULL""",
                             (canonical(asdict(allocation)), request, allocation.cluster))
            require(row.rowcount == 1)

    def settle(self, request, probe):
        require(type(probe) is SlotProbe)
        with self.accounts.transaction() as db:
            row = db.execute("SELECT * FROM ordinary_admission WHERE request=?", (request,)).fetchone()
            require(row and row["allocation"] and row["finished"] is None)
            a = Allocation(**json.loads(row["allocation"]))
            _, end = probe.finished(a)
            db.execute("UPDATE ordinary_admission SET finished=? WHERE request=?", (end, request))

    def reserve_dispatch(self, verifier, peer, handoff, payload_digest):
        """Last controller-side check before a separately trusted adapter.

        Produces NO scheduler side effect. A crash after commit is ambiguous:
        the request must be looked up, never dispatched again by this method.
        """
        require(self.enabled and type(verifier) is Supervisor and type(handoff) is Handoff)
        require(_digest(payload_digest))
        origin = verifier.origin
        with self.accounts.transaction() as db:
            _enrolled(db, origin, peer)
            _drained(db, origin.job.cluster)
            _claimed(db, handoff)
        verified = verifier.verify()
        require(verified == handoff.proof)
        with self.accounts.transaction() as db:
            _enrolled(db, origin, peer)
            _claimed(db, handoff)
            _drained(db, origin.job.cluster)
            verifier.probe.idle(origin.allocation)
            _dispatch_intent(db, handoff, payload_digest)
        return handoff.request

    def confirm_progress(self, verifier, peer, request, current):
        """Read-only after a future trusted launcher closes its new batch step.

        Does not create a reservation or run anything. Require a separately
        journaled new allocation, exact start step and later primary checkpoint.
        """
        require(self.enabled and type(verifier) is Supervisor and type(current) is Allocation)
        current.validate()
        Journal._request_id(request)
        origin = verifier.origin
        with self.accounts.transaction() as db:
            _enrolled(db, origin, peer)
            row = db.execute("""SELECT * FROM single_resume WHERE request=? AND state='CLAIMED'""",
                             (request,)).fetchone()
            require(row)
            intent = db.execute("SELECT * FROM resume_dispatch_intent WHERE request=?", (request,)).fetchone()
            require(intent)
            handoff = Handoff(row["logical"], row["epoch"], row["request"], row["proof"])
        data = json.loads(handoff.proof)
        require(data["origin"] == asdict(origin))
        _continuation_identity(data, handoff, current)
        with verifier.journal._transaction() as db:
            receipt = verifier.journal._row(db, request)
            require(receipt["digest"] == intent["payload_digest"])
            submitted = verifier.journal._view(receipt)
        require((submitted.state, submitted.marker, submitted.native_id) ==
                ("SUBMITTED", current.marker, current.native))
        start, end = verifier.probe.finished(current)
        require(start >= data["end"] and instant(current.submit) >= intent["created"])
        with _root(verifier.directory, origin) as root:
            require(_inode(root) == data["directory"])
            _input(root, origin)
            err = "stderr-" + request + ".log"
            logs = []
            for name in (err, "md.log"):
                with _file(root, name) as (fd, info):
                    require(0 < info.st_size <= 64 << 20 and start <= info.st_mtime_ns // 10**9 <= end)
                    logs.append(os.pread(fd, info.st_size, 0))
                    require(len(logs[-1]) == info.st_size)
            state = snapshot(root, "md.cpt")
            require(start <= state[3] // 10**9 <= end and state[4] != data["proof"]["checkpoint_sha256"])
            with _file(root, "md.cpt") as (fd, _):
                cpt = verifier.reader("cpt", fd)
            with _file(root, "md.tpr") as (fd, _):
                require(verifier.reader("tpr", fd).atoms == cpt.atoms)
            require(cpt.step <= data["proof"]["target_step"] and state == snapshot(root, "md.cpt"))
            old = {r["name"]:r["offset"] for r in data["outputs"]}
            _continuation(*logs, data["proof"]["step"], old["md.log"], cpt.step)
            require(all(r.name in old and r.offset >= old[r.name] for r in cpt.outputs))
            outputs = _OutputSet(tuple(old))
            _validate_outputs(root, tuple(OutputRecord(**r) for r in data["outputs"]), outputs)
            _validate_outputs(root, cpt.outputs, outputs)
            require(snapshot(root, "md.cpt") == state)
            _input(root, origin)
        with self.accounts.transaction() as db:
            _enrolled(db, origin, peer)
            db.execute("INSERT INTO resume_observed VALUES(?,?,?,?)",
                       (request, canonical(asdict(current)), cpt.step, state[4]))
        return cpt.step

    def reserve(self, verifier, peer):
        require(self.enabled and type(verifier) is Supervisor)
        with self.accounts.transaction() as db:
            _enrolled(db, verifier.origin, peer)
        verified = verifier.verify()
        with self.accounts.transaction() as db:
            _enrolled(db, verifier.origin, peer)
            return _reserve(db, verified)

    def claim(self, verifier, peer, request):
        """Consumes before returning. On crash or lost delivery reconcile, never retry."""
        require(self.enabled and type(verifier) is Supervisor)
        Journal._request_id(request)
        origin = verifier.origin
        with self.accounts.transaction() as db:
            _enrolled(db, origin, peer)
            require(db.execute("SELECT 1 FROM single_resume WHERE request=? AND state='READY'",
                               (request,)).fetchone())
            _drained(db, origin.job.cluster)
        verified = verifier.verify()
        with self.accounts.transaction() as db:
            _enrolled(db, origin, peer)
            _drained(db, origin.job.cluster)
            verifier.probe.idle(origin.allocation)
            return _take(db, request, verified)


@dataclass(frozen=True)
class _OutputSet:
    output_names: tuple


def _claimed(db, handoff):
    require(db.execute("""SELECT 1 FROM single_resume
                       WHERE logical=? AND epoch=? AND request=? AND proof=? AND state='CLAIMED'""",
                       (handoff.logical, handoff.epoch, handoff.request, handoff.proof)).fetchone())


def _dispatch_intent(db, handoff, payload_digest):
    _claimed(db, handoff)
    db.execute("""INSERT INTO resume_dispatch_intent VALUES(?,?,CAST(strftime('%s','now') AS INTEGER))""",
               (handoff.request, payload_digest))


def _drained(db, cluster):
    require(not db.execute("SELECT 1 FROM ordinary_admission WHERE cluster=? AND finished IS NULL",
                           (cluster,)).fetchone())


def _enrolled(db, origin, peer):
    _bound(db, origin, peer)
    require(db.execute("SELECT 1 FROM managed_exploration WHERE logical=? AND origin=?",
                       (origin.logical, canonical(asdict(origin)))).fetchone())


def _continuation(stderr, log, prior_step, previous_log_offset, later_step):
    """Read-back only. A new allocation alone cannot establish continuation."""
    require(type(prior_step) is int and 0 < prior_step < later_step)
    require(0 < previous_log_offset < len(log))
    segment = log[previous_log_offset:]
    require(not _FATAL.search(stderr) and not _FATAL.search(segment))
    require(stderr.count(b"continuing from step") == 1)
    matches = re.findall(rb"\(continuing from step\s+([0-9]+),", stderr)
    require(matches == [str(prior_step).encode()])
    require(segment.count(b"Restarting from checkpoint, appending to previous log file.") == 1)
    require(stderr.endswith(b"\n") and segment.endswith(b"\n"))


def _continuation_identity(data, handoff, current):
    old = data["origin"]
    require(current.cluster == old["job"]["cluster"] and current.uid == old["job"]["uid"])
    require(current.node == old["allocation"]["node"] and instant(current.submit) >= data["end"])
    require(current.native != old["allocation"]["native"] and current.marker != old["allocation"]["marker"])
    require(handoff.logical == old["logical"] and handoff.epoch == old["job"]["epoch"] + 1)
    require(handoff.request != old["request"])
