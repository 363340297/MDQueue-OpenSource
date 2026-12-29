"""Offline boundaries of the local sample queue. No real processes launched."""
import os
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
from unittest import TestCase, skipIf
from unittest.mock import patch
import uuid

from mdqueue_core.accounts import AccessDenied
from mdqueue_core.ledger import RequestConflict
from mdqueue_core.sample_queue import SampleQueue, Admission, slot
from mdqueue_core.samples import choose, record, run_task, check_frame
from mdqueue_core.service import DemoService


@skipIf(os.getuid() == 0, "Unprivileged account required")
class SampleTests(TestCase):
    def setUp(self):
        d = TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name).resolve()
        self.q = SampleQueue(self.root, new=True)
        with patch("mdqueue_core.accounts.ITERATIONS", 1000):
            phrase = secrets.token_urlsafe(24)
            self.q.accounts.bootstrap("owner", phrase)
            self.a = self.q.accounts.login("owner", phrase).bearer
            self.member = self.q.accounts.create_member(self.a, "member", phrase)
            self.b = self.q.accounts.login("member", phrase).bearer
        self.req = str(uuid.uuid4())

    def submit(self):
        return self.q.submit(self.b, self.req, "气体 1", "quick")

    def test_workspace_and_mode(self):
        with self.assertRaises(ValueError):
            DemoService(self.root)
        with self.assertRaises(ValueError):
            SampleQueue(self.root, new=True)
        with self.assertRaises(ValueError):
            self.q.submit(self.b, "../outside", "task", "quick")
        with self.assertRaises(ValueError):
            self.q.preflight(self.b, "task", "quick;exit")
        with self.assertRaises(ValueError):
            self.q.preflight(self.b, "../x", "quick")
        outside = self.root / "elsewhere"
        outside.mkdir(mode=0o700)
        (self.root / self.member.user_id).symlink_to(outside)
        with self.assertRaises(ValueError):
            self.submit()
        self.assertEqual(list(outside.iterdir()), [])

    def test_disabled_queue_and_revocation(self):
        self.submit()
        self.q.accounts.disable_member(self.a, self.member.user_id)
        with self.assertRaises(AccessDenied):
            self.q.list_tasks(self.b)
        self.assertEqual(choose(self.q), "IDLE")
        self.q.accounts.enable_member(self.a, self.member.user_id)
        with self.assertRaises(AccessDenied):
            self.q.list_tasks(self.b)
        with self.q.accounts.transaction() as db:
            self.assertEqual(db.execute("SELECT state FROM cpu_tasks").fetchone()[0], "BLOCKED")

    def test_one_slot_and_result_isolation(self):
        self.submit()
        self.q.submit(self.a, self.req, "different", "quick")
        with slot(self.root) as acquired:
            self.assertTrue(acquired)
            task = choose(self.q)
            with slot(self.root) as second:
                self.assertFalse(second)
            record(self.q, task, "RUNNING", 123)
            self.assertEqual(self.q.get(self.b, self.req)["steps"], 123)
            record(self.q, task, "COMPLETED", 2000, result=b"sample")
        self.assertEqual(self.q.result(self.b, self.req), b"sample")
        with self.assertRaises(AccessDenied):
            self.q.result(self.a, self.req)
        with self.assertRaises(RequestConflict):
            self.q.submit(self.b, self.req, "changed", "quick")
        self.assertEqual(self.q.get(self.a, self.req)["execution_state"], "QUEUED")

    def test_no_dispatch_on_lost_admission(self):
        dispatch = Admission.dispatch
        def lost(adapter, marker, payload):
            dispatch(adapter, marker, payload)
            raise TimeoutError()
        with patch.object(Admission, "dispatch", lost):
            self.assertEqual(self.submit()["submission_state"], "UNKNOWN")
        self.assertEqual(choose(self.q), "IDLE")
        with patch.object(Admission, "dispatch", side_effect=AssertionError()):
            with self.assertRaises(AccessDenied):
                self.q.reconcile(self.a, self.req)
            self.assertEqual(self.submit()["execution_state"], "QUEUED")
            self.assertEqual(len(self.q.list_tasks(self.b)), 1)

    def test_active_interruption_has_no_auto_retry(self):
        self.submit()
        self.q.submit(self.a, self.req, "other", "quick")
        with slot(self.root):
            record(self.q, choose(self.q), "RUNNING", 55)
        reopened = SampleQueue(self.root)
        self.assertEqual(reopened.get(self.b, self.req)["execution_state"], "UNKNOWN")
        self.assertTrue(reopened.get(self.a, self.req)["waiting_for_review"])
        self.assertEqual(choose(reopened), "UNKNOWN")
        self.assertEqual(self.submit()["execution_state"], "UNKNOWN")

    def test_collision_blocks_new_workspace(self):
        self.submit()
        d = self.root / self.member.user_id / self.req
        d.symlink_to(self.root)
        with patch("subprocess.Popen", side_effect=AssertionError()):
            self.assertEqual(run_task(self.q, choose(self.q), None), "BLOCKED")
        self.assertEqual(self.submit()["reason"], "WORKSPACE")

    def test_failed_status_after_exit(self):
        self.submit()
        record(self.q, choose(self.q), "FAILED", 80, "MDRUN", 7)
        result = self.q.get(self.b, self.req)
        self.assertEqual((result["steps"], result["exit_code"], result["execution_state"]),
                         (80, 7, "FAILED"))
        with self.assertRaises(AccessDenied):
            self.q.result(self.b, self.req)
        self.assertEqual(choose(self.q), "IDLE")

    def test_frame_rejects_wrong_atom_nan_and_truncation(self):
        rows = [f"{i:5}AR      AR{i:5}" + "   0.100" * 6 for i in range(1, 65)]
        data = ("Argon\n64\n" + "\n".join(rows) + "\n3.2 3.2 3.2\n").encode()
        check_frame(data)
        for bad in (data.replace(b"AR", b"HE", 1), data.replace(b"0.100", b"  nan", 1),
                    data[:-5], data.replace(b"   64AR", b"   63AR")):
            with self.assertRaises(ValueError):
                check_frame(bad)
