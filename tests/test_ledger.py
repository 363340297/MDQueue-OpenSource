from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Lock
from tempfile import TemporaryDirectory
from unittest import TestCase
import uuid
from mdqueue_core.ledger import Journal, Receipt, RequestConflict


class FakeScheduler:
    scope = "synthetic"
    def __init__(self):
        self.calls = 0
        self.jobs = {}
        self.mode = None
        self.lock = Lock()
        self.entered = Event()
        self.release = Event()

    def dispatch(self, marker, payload):
        with self.lock:
            self.calls += 1
            receipt = Receipt(marker, str(self.calls))
            self.jobs[marker] = [receipt]
        if self.mode == "timeout":
            raise TimeoutError("simulated lost response")
        if self.mode == "crash":
            raise KeyboardInterrupt()
        if self.mode == "wait":
            self.entered.set()
            if not self.release.wait(5):
                raise TimeoutError()
        if self.mode == "invalid":
            return Receipt(marker + "x", receipt.native_id)
        return receipt

    def lookup(self, marker):
        if self.mode == "outage":
            raise OSError("simulated query outage")
        return self.jobs.get(marker, [])


class JournalTests(TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "state"
        self.adapter = FakeScheduler()
        self.journal = Journal(self.path, self.adapter)
        self.rid = str(uuid.uuid4())
        self.payload = b"synthetic workload"

    def test_sqlite_sidecar_disappears_but_existing_links_are_refused(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        side = Path(str(self.journal.path)+"-journal")
        with patch.object(Path,"lstat",side_effect=[
                SimpleNamespace(st_nlink=0),FileNotFoundError(),FileNotFoundError(),FileNotFoundError()]):
            Journal._check_sidecars(self.journal.path)
        side.hardlink_to(self.journal.path)
        with self.assertRaises(ValueError):
            Journal._check_sidecars(self.journal.path)
        side.unlink()
        side.symlink_to(self.path/"missing")
        with self.assertRaises(ValueError):
            Journal._check_sidecars(self.journal.path)

    def test_restart_duplicate(self):
        first = self.journal.submit(self.rid, self.payload)
        self.assertEqual(first.state, "SUBMITTED")
        self.assertEqual(first, Journal(self.path,self.adapter).submit(self.rid,self.payload))
        self.assertEqual(self.adapter.calls, 1)

    def test_same_id_different_payload_rejected(self):
        self.journal.submit(self.rid,self.payload)
        with self.assertRaises(RequestConflict):
            self.journal.submit(self.rid,b"modified")
        self.assertEqual(self.adapter.calls,1)

    def test_distinct_id_is_intentional_repeat(self):
        first = self.journal.submit(self.rid,self.payload)
        other = self.journal.submit(str(uuid.uuid4()),self.payload)
        self.assertNotEqual(first.native_id, other.native_id)
        self.assertEqual(self.adapter.calls,2)

    def test_timeout_after_accept_and_reconcile(self):
        self.adapter.mode = "timeout"
        result = self.journal.submit(self.rid,self.payload)
        self.assertEqual(result.state,"UNKNOWN")
        reopened = Journal(self.path,self.adapter)
        self.assertEqual(reopened.submit(self.rid,self.payload).state,"UNKNOWN")
        self.assertEqual(reopened.reconcile(self.rid).native_id,"1")
        self.assertEqual(self.adapter.calls,1)

    def test_process_interruption_does_not_repeat_submission(self):
        self.adapter.mode = "crash"
        with self.assertRaises(KeyboardInterrupt):
            self.journal.submit(self.rid,self.payload)
        reopened = Journal(self.path,self.adapter)
        self.assertEqual(reopened.submit(self.rid,self.payload).state,"SUBMITTING")
        self.assertEqual(reopened.reconcile(self.rid).state,"SUBMITTED")
        self.assertEqual(self.adapter.calls,1)

    def test_concurrent_duplicates(self):
        self.adapter.mode = "wait"
        with ThreadPoolExecutor(max_workers=8) as pool:
            first = pool.submit(self.journal.submit,self.rid,self.payload)
            self.assertTrue(self.adapter.entered.wait(5))
            try:
                others = list(pool.map(lambda _: Journal(self.path,self.adapter).submit(
                    self.rid,self.payload),range(8)))
                self.assertTrue(all(x.state == "SUBMITTING" for x in others))
            finally:
                self.adapter.release.set()
            self.assertEqual(first.result().state,"SUBMITTED")
        self.assertEqual(self.adapter.calls,1)

    def test_absence_outage_and_multiple_matches_remain_uncertain(self):
        self.adapter.mode = "timeout"
        row = self.journal.submit(self.rid,self.payload)
        self.adapter.jobs[row.marker] = []
        self.assertEqual(self.journal.reconcile(self.rid).state,"UNKNOWN")
        self.adapter.jobs[row.marker] = [Receipt(row.marker,"1"),Receipt(row.marker,"2")]
        self.assertEqual(self.journal.reconcile(self.rid).state,"UNKNOWN")
        self.adapter.mode = "outage"
        self.assertEqual(self.journal.reconcile(self.rid).state,"UNKNOWN")
        self.assertEqual(self.journal.submit(self.rid,self.payload).state,"UNKNOWN")
        self.assertEqual(self.adapter.calls,1)

    def test_invalid_marker(self):
        self.adapter.mode = "invalid"
        self.assertEqual(self.journal.submit(self.rid,self.payload).state,"UNKNOWN")
        self.assertEqual(self.journal.reconcile(self.rid).state,"SUBMITTED")

    def test_native_identifier_already_bound(self):
        first = self.journal.submit(self.rid,self.payload)
        self.adapter.mode = "timeout"
        rid = str(uuid.uuid4())
        second = self.journal.submit(rid,self.payload)
        self.adapter.jobs[second.marker] = [Receipt(second.marker,first.native_id)]
        self.assertEqual(self.journal.reconcile(rid).state,"UNKNOWN")

    def test_private_directory_and_symlink(self):
        public = Path(self.temp.name) / "public"
        public.mkdir(mode=0o755)
        public.chmod(0o755)
        with self.assertRaises(ValueError):
            Journal(public,self.adapter)
        linked = Path(self.temp.name)/"linked"
        linked.symlink_to(self.path)
        with self.assertRaises(ValueError):
            Journal(linked,self.adapter)

    def test_invalid_input_no_dispatch(self):
        with self.assertRaises(ValueError):
            self.journal.submit("not-a-uuid",self.payload)
        with self.assertRaises(ValueError):
            self.journal.submit(self.rid,b"")
        self.assertEqual(self.adapter.calls,0)
