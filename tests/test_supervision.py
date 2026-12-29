"""No real Slurm command, process control or submission is invoked here."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from hashlib import sha256
from pathlib import Path
import json
import os
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid

from mdqueue_core.accounts import Accounts
from mdqueue_core.bindings import AuthenticatedPeer, BindingAuthority
from mdqueue_core.checkpoint import EvidenceError
from mdqueue_core.ledger import Journal
from mdqueue_core.native import NativeReader
from mdqueue_core.observations import JobBinding
from mdqueue_core.priority_gate import PriorityGate, _reserve, _take, _enrolled, _drained
from mdqueue_core.segment_log import snapshot, verify_segment
from mdqueue_core.slot_probe import (Allocation, SlotProbe, _terminal, instant, job_group)
from mdqueue_core.slurm_adapter import ObservationError, SlurmAdapter
from mdqueue_core.supervision import Supervisor, Origin, canonical, _clock
from mdqueue_core.transport import COMMANDS
from mdqueue_core.worker import WorkerReceipt


def uid():
    return str(uuid.uuid4())


def allocation():
    return Allocation("lab", "cpu", os.getuid(), "42", "mdq-" + uuid.uuid4().hex,
                      "2025-01-01T00:00:00")


def accounting(a):
    begin, end = "2025-01-01T00:00:01", "2025-01-01T00:00:05"
    return "\n".join("|".join([job, a.cluster, str(a.uid), name, a.submit, begin, end,
                               "COMPLETED", "0:0", a.node])
                     for job, name in [(a.native, a.marker), (a.native+".batch", "batch")])


class Private(unittest.TestCase):
    def setUp(self):
        if os.getuid() == 0:
            self.skipTest("Unprivileged only")
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.a = allocation()

    def probe(self, queue="", cpus=0, gres="(null)"):
        cmds = self.root / uid()
        cmds.mkdir(mode=0o700)
        config = "ClusterName = lab\nPrivateData = none\nProctrackType = proctrack/cgroup"
        node = f"NodeName=cpu CPUAlloc={cpus} CPUTot=2 AllocMem=0 State=IDLE Gres={gres} AllocTRES="
        scripts = {"scontrol": f"print({config!r} if sys.argv[1]=='show' else {node!r})",
                   "sacct": f"print({accounting(self.a)!r})",
                   "squeue": f"sys.stdout.write({queue!r})",
                   "sbatch": "raise AssertionError()"}
        for name in COMMANDS:
            path = cmds / name
            path.write_text("#!" + sys.executable + "\nimport sys\n" + scripts[name] + "\n")
            path.chmod(0o500)
        return SlotProbe(cmds, self.root)


class Probes(Private):
    def test_command_pipe_and_idle_checks(self):
        p = self.probe()
        p.idle(self.a)
        self.assertEqual(p.finished(self.a)[0], instant(self.a.submit)+1)
        for args in (("sbatch", "--help"), ("scontrol", "update"), ("sacct", "--jobs=42")):
            with self.assertRaises(ObservationError):
                p(args)
        for other in (self.probe(queue="42|1|other|SUSPENDED|unknown|cpu\n"),
                      self.probe(queue="43|2|other|PENDING|unknown|cpu\n"),
                      self.probe(cpus=1), self.probe(gres="gpu:1")):
            with self.assertRaises(EvidenceError):
                other.idle(self.a)

    def test_terminal_requires_allocation_and_batch_exactly_once(self):
        text = accounting(self.a)
        self.assertEqual(_terminal(text, self.a)[1], instant(self.a.submit)+5)
        for bad in (text + "\n" + text, text.splitlines()[0], "", text.replace(".batch", ".0"),
                    text.replace("0:0|", "1:0|"), text.replace(self.a.marker, "other"),
                    text.replace(self.a.submit, "2024-12-31T12:00:00"),
                    text.replace("COMPLETED", "REQUEUED"), text.replace("COMPLETED", "SUSPENDED")):
            with self.assertRaises(EvidenceError):
                _terminal(bad, self.a)
        with self.assertRaises(EvidenceError):
            _terminal(text, self.a, instant(self.a.submit)+20)

    def test_cgroup_component_and_clock(self):
        self.assertEqual(job_group("/group/job_42/step_batch/user/task_0", "42"), "/group/job_42")
        self.assertEqual(job_group("/group/job_42/step_batch/user/task_special", "42"), "/group/job_42")
        for path in ("/job_42/step_batch/user/task_special_extra", "/job_42/step_batch/task_special", "/job_420/step_batch", "/job_42/step_0", "/job_42/step_batch/../user",
                     "/job_42/job_42/step_batch", "/job_42/step_batch/foo"):
            with self.assertRaises(EvidenceError):
                job_group(path, "42")
        with self.assertRaises(EvidenceError):
            _clock(dict(requested=1, monotonic=1), 121_000_000_001)

    def test_log_scope(self):
        root = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, root)
        log, err = self.root/"md.log", self.root/"err.log"
        request = instant(self.a.submit) * 10**9
        term = b"Received the TERM signal, stopping within 10 steps\n"
        footer = b"Finished mdrun on rank 0 Wed Jan  1 00:00:01 2025\n"
        for case in ("ok", "fatal", "stale", "dup", "truncated", "wrong footer", "rewrite", "perf", "old term"):
            log.write_bytes(b"start\n" + (term if case == "old term" else b""))
            err.write_bytes(b"started\n")
            event = dict(requested=request, log=snapshot(root,"md.log"),
                         stderr=snapshot(root,"err.log"), stderr_name="err.log")
            part = b"start\n" + term
            log.write_bytes(part + (footer.replace(b"01 2025", b"01 2024") if case == "wrong footer" else footer))
            output = b"started\n" + term + b"Performance: 100\n"
            if case == "fatal":
                output += b"Fatal error\n"
            if case == "rewrite":
                output = b"changed\n" + output
            if case == "perf":
                output = output.replace(b"100", b"nan")
            if case == "dup":
                output += term
            err.write_bytes(output[:-1] if case == "truncated" else output)
            for p in (log, err):
                p.chmod(0o600)
                stamp = request + (2 if case != "stale" else -2)*10**9
                os.utime(p, ns=(stamp, stamp))
            if case == "ok":
                self.assertEqual(len(verify_segment(root, event, request+3*10**9, len(part))), 2)
            else:
                with self.subTest(case=case), self.assertRaises(EvidenceError):
                    verify_segment(root, event, request+3*10**9, len(part))


class Controller(Private):
    def setUp(self):
        super().setUp()
        self.acc = Accounts(self.root/"controller")
        self.auth = BindingAuthority(self.acc)
        self.peer = AuthenticatedPeer(sha256(b"fixture").hexdigest())
        pw = secrets.token_urlsafe(24)
        self.acc.bootstrap("fixture_admin", pw)
        self.admin = self.acc.login("fixture_admin", pw).bearer
        user = self.acc.create_member(self.admin, "member", pw)
        member = self.acc.login("member", pw).bearer
        bid = self.auth.register(self.admin, user.user_id, self.a.cluster, os.getuid(), self.peer).binding_id
        request = uid()
        grant = self.auth.issue(member, bid, request, "submit", "a"*64)
        claim = self.auth.claim(self.peer, grant.proof)
        receipt = WorkerReceipt(bid, 1, claim.action_id, request, "SUBMITTED", self.a.native)
        self.auth.resolve(self.peer, claim.action_id, "a"*64, receipt.digest())
        job = JobBinding(user.user_id, self.a.cluster, os.getuid(), self.a.native, 1,
                         sha256(os.fsencode(self.root)).hexdigest())
        self.origin = Origin(uid(), request, bid, 1, self.peer.fingerprint, job, self.a,
                             "a"*64, "b"*64, "c"*64)
        self.gate = PriorityGate(self.auth, enabled=True)
        self.proof = canonical(dict(origin=asdict(self.origin), proof=dict(action_id=uid(), step=40)))

    def test_bind_revoke_and_default_closed(self):
        with self.assertRaises(EvidenceError):
            PriorityGate(self.auth).enroll(self.admin, self.origin, self.peer)
        with self.assertRaises(EvidenceError):
            self.gate.enroll(self.admin, replace(self.origin, payload_sha256="d"*64), self.peer)
        self.gate.enroll(self.admin, self.origin, self.peer)
        with self.acc.transaction() as db:
            _enrolled(db, self.origin, self.peer)
            with self.assertRaises(EvidenceError):
                _enrolled(db, self.origin, AuthenticatedPeer("f"*64))
        self.auth.revoke(self.admin, self.origin.binding_id)
        with self.acc.transaction() as db, self.assertRaises(EvidenceError):
            _enrolled(db, self.origin, self.peer)

    def test_atomic_competing_claims_and_lost_delivery(self):
        self.gate.enroll(self.admin, self.origin, self.peer)
        def reserve(_):
            with self.acc.transaction() as db:
                return _reserve(db, self.proof)
        with ThreadPoolExecutor(max_workers=4) as pool:
            requests = set(pool.map(reserve, range(8)))
        self.assertEqual(len(requests), 1)
        request = requests.pop()
        with self.acc.transaction() as db, self.assertRaises(EvidenceError):
            _reserve(db, self.proof.replace('"step":40', '"step":41'))
        with self.acc.transaction() as db, self.assertRaises(EvidenceError):
            _take(db, request, self.proof + " ")
        def take(_):
            try:
                with self.acc.transaction() as db:
                    return _take(db, request, self.proof)
            except EvidenceError:
                return None
        with ThreadPoolExecutor(max_workers=4) as pool:
            winners = list(filter(None, pool.map(take, range(12))))
        self.assertEqual(len(winners), 1)
        result, = winners
        self.assertEqual((result.request, result.logical, result.epoch), (request, self.origin.logical, 2))
        reopened = Accounts(self.root/"controller")
        with reopened.transaction() as db:
            self.assertEqual(_reserve(db, self.proof), request)
            with self.assertRaises(EvidenceError):
                _take(db, request, self.proof)

    def test_ordinary_backlog_including_unassigned(self):
        r1, r2 = uid(), uid()
        for r in (r1, r2):
            self.gate.admit(self.a.cluster, r)
        self.gate.associate(r1, self.a)
        self.gate.settle(r1, self.probe())
        with self.acc.transaction() as db, self.assertRaises(EvidenceError):
            _drained(db, self.a.cluster)
        self.a = replace(self.a, native="43", marker="mdq-"+uuid.uuid4().hex)
        self.gate.associate(r2, self.a)
        with self.acc.transaction() as db, self.assertRaises(EvidenceError):
            _drained(db, self.a.cluster)
        self.gate.settle(r2, self.probe())
        with self.acc.transaction() as db:
            _drained(db, self.a.cluster)

    def runner(self):
        probe = self.probe()
        journal = Journal(self.root/"journal", SlurmAdapter("lab", probe.owner, probe, None))
        reader = object.__new__(NativeReader)
        reader.build, reader.pin = "2026.3", self.origin.program_sha256
        reader.uid, reader.program = os.getuid(), self.root / "unused"
        return Supervisor(self.origin, self.root, journal, reader, probe)

    def test_no_signal_no_existing_process_adoption(self):
        self.gate.enroll(self.admin, self.origin, self.peer)
        runner = self.runner()
        with patch("mdqueue_core.supervision.signal.pidfd_send_signal", create=True) as send:
            with self.assertRaises(EvidenceError):
                self.gate.start(runner, self.peer)
            self.gate.admit("lab", uid())
            with self.assertRaises(EvidenceError):
                self.gate.pause(runner, self.peer)
            with self.assertRaises(EvidenceError):
                self.gate.reserve(runner, self.peer)
            send.assert_not_called()

    def test_timeout_tombstone_and_no_subsequent_authority(self):
        runner = self.runner()
        with runner.journal._transaction() as db:
            db.execute("""INSERT INTO controlled_segments (logical,epoch,status,origin)
                         VALUES(?,1,'SENT',?)""", (self.origin.logical, canonical(asdict(self.origin))))
        # Only an independent short interpreter. No signal and no Slurm or MD.
        with subprocess.Popen([sys.executable, "-I", "-c", "import time;time.sleep(.25)"]) as child:
            runner._child = child
            with self.assertRaises(subprocess.TimeoutExpired):
                runner.wait(0.01)
            self.assertEqual(runner.wait(5), 0)
        with runner.journal._transaction() as db:
            runner._record(db, "TIMEOUT")
            with self.assertRaises(EvidenceError):
                runner._record(db, "WAITED")

    def test_persist_before_intent_and_no_retry_after_uncertain_signal(self):
        self.gate.enroll(self.admin, self.origin, self.peer)
        self.gate.admit(self.a.cluster, uid())
        runner = self.runner()
        runner._stderr = "fixture.log"
        runner._identity = {"pid": 567, "birth":"123", "group":"fixture"}
        for n in ("md.log", runner._stderr):
            (self.root/n).write_bytes(b"started\n")
        s = self.root.stat()
        with runner.journal._transaction() as db:
            db.execute("""INSERT INTO controlled_segments
                (logical,epoch,status,origin,event,directory_id) VALUES(?,1,'LIVE',?,?,?)""",
                (self.origin.logical, canonical(asdict(self.origin)), canonical(runner._identity),
                 canonical([s.st_dev, s.st_ino])))
        def uncertain(*args):
            with runner.journal._transaction() as db:
                row = runner._record(db, "INTENT")
                self.assertTrue(row["action"])
            raise OSError("synthetic delivery ambiguity")
        # Replace every process/hardware boundary, including the signal itself.
        with patch.object(runner, "_preconditions"), patch.object(runner, "_same_child"), \
                patch.object(runner, "_installed"), patch("mdqueue_core.supervision._input"), \
                patch("mdqueue_core.supervision._group", return_value="fixture"), \
                patch("mdqueue_core.supervision.signal.pidfd_send_signal", create=True,
                      side_effect=uncertain) as send:
            with self.assertRaises(OSError):
                self.gate.pause(runner, self.peer)
            with self.assertRaises(EvidenceError):
                self.gate.pause(runner, self.peer)
            self.assertEqual(send.call_count, 1)

    def test_progress_requires_new_job_and_nonzero_exact_step(self):
        from mdqueue_core.priority_gate import Handoff, _continuation, _continuation_identity
        proof = json.loads(self.proof)
        proof["end"] = instant(self.a.submit) + 10
        handoff = Handoff(self.origin.logical, 2, uid(), canonical(proof))
        other = replace(self.a, native="88", marker="mdq-"+uuid.uuid4().hex,
                        submit="2025-01-01T00:00:12")
        _continuation_identity(proof, handoff, other)
        for bad in (self.a, replace(other, native=self.a.native), replace(other, marker=self.a.marker)):
            with self.assertRaises(EvidenceError):
                _continuation_identity(proof, handoff, bad)
        log = b"prefix\nRestarting from checkpoint, appending to previous log file.\n"
        err = b"2000 steps (continuing from step 40, 0.04 ps).\n"
        _continuation(err, log, 40, 7, 100)
        for args in ((err, log, 40, 7, 40), (err, log, 0, 7, 100),
                     (err, log, 41, 7, 100), (err+err, log, 40, 7, 100),
                     (err, log, 40, 12, 100), (err, log+b"Fatal error\n", 40, 7, 100)):
            with self.assertRaises(EvidenceError):
                _continuation(*args)

    def test_late_admission_changed_proof_and_single_dispatch_reservation(self):
        self.gate.enroll(self.admin, self.origin, self.peer)
        runner = self.runner()
        with patch.object(runner, "verify", return_value=self.proof):
            request = self.gate.reserve(runner, self.peer)
            handoff = self.gate.claim(runner, self.peer, request)
            normal = uid()
            self.gate.admit(self.a.cluster, normal)
            with self.assertRaises(EvidenceError):
                self.gate.reserve_dispatch(runner, self.peer, handoff, "d"*64)
            old = self.a
            self.a = replace(old, native="43", marker="mdq-"+uuid.uuid4().hex)
            self.gate.associate(normal, self.a)
            self.gate.settle(normal, self.probe())
            self.a = old
            with patch.object(runner, "verify", return_value=self.proof+" "):
                with self.assertRaises(EvidenceError):
                    self.gate.reserve_dispatch(runner, self.peer, handoff, "d"*64)
            self.assertEqual(self.gate.reserve_dispatch(runner, self.peer, handoff, "d"*64), request)
            with self.assertRaises(sqlite3.IntegrityError):
                self.gate.reserve_dispatch(runner, self.peer, handoff, "d"*64)
            with self.assertRaises(EvidenceError):
                self.gate.claim(runner, self.peer, request)

    def test_missing_new_or_same_checkpoint_cannot_make_a_wait_receipt(self):
        runner = self.runner()
        runner._identity = {"pid":1, "birth":"1"}
        runner._stderr = "fixture.log"
        for name in ("md.log", runner._stderr):
            (self.root/name).write_bytes(b"started\n")
        s = self.root.stat()
        with runner.journal._transaction() as db:
            event = dict(runner._identity, requested=time.time_ns(), monotonic=time.monotonic_ns(),
                         previous=[0, 0, 0, 0, sha256(b"same").hexdigest()])
            db.execute("""INSERT INTO controlled_segments
                (logical,epoch,status,origin,event,directory_id) VALUES(?,1,'SENT',?,?,?)""",
                (self.origin.logical, canonical(asdict(self.origin)), canonical(event),
                 canonical([s.st_dev, s.st_ino])))
        for case in ("missing", "same"):
            if case == "same":
                (self.root/"md.cpt").write_bytes(b"same")
            with subprocess.Popen([sys.executable, "-I", "-c", "raise SystemExit(1)"]) as child:
                runner._child = child
                runner._pidfd = os.open(os.devnull, os.O_RDONLY)
                with patch("mdqueue_core.supervision.select.select", return_value=([1], [], [])):
                    with self.assertRaises((FileNotFoundError, EvidenceError)):
                        runner.wait(3)
            with runner.journal._transaction() as db:
                self.assertIsNone(runner._record(db, "SENT")["receipt"])

    def test_live_identity_probe_and_requeue_denial(self):
        p = self.probe()
        a = self.a
        active = "|".join([a.native, str(a.uid), a.marker, "RUNNING", a.submit, a.node])
        config = "ClusterName = lab\nPrivateData = none\nProctrackType = proctrack/cgroup"
        fields = (f"JobId=42 JobName={a.marker} JobState=RUNNING NodeList=cpu "
                  f"SubmitTime={a.submit} WorkDir={self.root} Restarts=0 Requeue=0 BatchFlag=1 "
                  f"UserId={p.owner}({a.uid}) NumNodes=1 NumCPUs=2 StartTime={a.submit}")
        node = "NodeName=cpu CPUAlloc=2 CPUTot=2 Gres=(null)"
        def observe(job, queue):
            def output(argv):
                return {"squeue": queue, "node": node, "job": job, "config": config}[
                    argv[0] if argv[0] == "squeue" else argv[3 if argv[1]=="--oneliner" else 2]]
            with patch.object(SlotProbe, "__call__", side_effect=output):
                p.running(a, self.root)
        observe(fields, active)
        for k, v in (("Requeue=0","Requeue=1"), ("Restarts=0","Restarts=1"),
                     ("JobId=42","JobId=420"), ("NumCPUs=2","NumCPUs=1"),
                     (a.submit, "2025-01-01T00:00:01")):
            with self.assertRaises(EvidenceError):
                observe(fields.replace(k, v), active)
        with self.assertRaises(EvidenceError):
            observe(fields, active.replace("RUNNING", "SUSPENDED"))
