"""Opt-in with the same disposable fixture as test_native. No Slurm interaction."""
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import shutil
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import skipUnless, TestCase
from uuid import uuid4

from mdqueue_core.intake import Intake, take, work_once, digest, slot
from mdqueue_core.ledger import RequestConflict
from mdqueue_core.web import LocalServer


@skipUnless(os.environ.get("MDQ_NATIVE_FIXTURE") and os.getuid()!=0,"Opt-in private synthetic TPR")
class IntakeTest(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.secret = secrets.token_urlsafe(24)
        self.create = ("member", self.secret, Path(os.environ["MDQ_READER_PROGRAM"]),
                       os.environ["MDQ_READER_PIN"], os.environ["MDQ_READER_BUILD"])
        self.q = Intake(self.root,create=self.create)
        self.f = self.q.inbox/"input.tpr"
        shutil.copyfile(Path(os.environ["MDQ_NATIVE_FIXTURE"])/"md.tpr",self.f)
        self.f.chmod(0o600)
        self.key = self.q.load(self.f.name)
        self.session = self.q.accounts.login("member",self.secret).bearer

    def add(self,priority="normal"):
        rid = str(uuid4())
        self.q.submit(self.session,rid,"Task",self.key,priority)
        return rid

    def test_private_input_and_pinned_directories(self):
        self.assertEqual(self.q.load(self.f.name),self.key)
        for name in ("../input.tpr","/input.tpr","x.sh","x;id.tpr"):
            with self.assertRaises(ValueError):
                self.q.load(name)
        (self.q.inbox/"link.tpr").symlink_to(self.f)
        with self.assertRaises(OSError):
            self.q.load("link.tpr")
        os.link(self.f,self.q.inbox/"hard.tpr")
        with self.assertRaises(ValueError):
            self.q.load(self.f.name)
        (self.q.inbox/"hard.tpr").unlink()
        self.f.write_bytes(b"corrupt")
        with self.assertRaises(ValueError):
            self.q.load(self.f.name)
        self.q.jobs.rename(self.root/"old")
        self.q.jobs.mkdir(mode=0o700)
        with self.assertRaises(ValueError):
            Intake(self.root)

    def test_order_unknown_and_idempotence(self):
        first = self.add("exploration")
        self.q.submit(self.session,first,"Task",self.key,"exploration")
        with self.assertRaises(RequestConflict):
            self.q.submit(self.session,first,"Task",self.key,"normal")
        self.assertEqual(len(self.q.list_tasks(self.session)),1)
        normal = self.add()
        with slot(self.root) as free:
            self.assertTrue(free)
            self.assertEqual(take(self.q)["request"],normal)
            self.assertEqual(work_once(self.q),"BUSY")
        opened = Intake(self.root)
        self.assertEqual(opened.reconcile(self.session,normal)["execution_state"],"UNKNOWN")
        self.assertEqual(work_once(opened),"UNKNOWN")
        self.assertTrue(opened.reconcile(self.session,first)["waiting_for_review"])
        self.assertEqual(list(opened.jobs.iterdir()),[])

    def test_http_only_registered_fields(self):
        with LocalServer(self.q,0) as srv:
            t=Thread(target=srv.serve_forever,daemon=True)
            t.start()
            try:
                def post(payload):
                    h=HTTPConnection(*srv.server_address,timeout=5)
                    h.request("POST","/api/tasks",json.dumps(payload),{"Origin":srv.origin,
                              "Content-Type":"application/json","Authorization":"Bearer "+self.session})
                    response=h.getresponse()
                    response.read()
                    h.close()
                    return response.status
                job=dict(label="Task",input_id=self.key,priority="normal",request_id=str(uuid4()))
                for key in ("uid","program","path","command","steps","sample","shell"):
                    self.assertEqual(post(dict(job,**{key:"untrusted"})),400)
                self.assertEqual(post(dict(job,priority="admin")),400)
                self.assertEqual(post(dict(job,input_id=str(uuid4()))),409)
                self.assertEqual(post(job),200)
                self.assertEqual(post(job),200)
                self.assertEqual(len(self.q.list_tasks(self.session)),1)
                self.assertEqual(list(self.q.jobs.iterdir()),[])
            finally:
                srv.shutdown()
                t.join(3)

    def test_stale_work_directory_refused(self):
        request = self.add()
        path=self.q.jobs/request
        path.mkdir(mode=0o700)
        (path/"md.cpt").write_bytes(b"old")
        self.assertEqual(work_once(self.q),"BLOCKED")
        self.assertEqual((path/"md.cpt").read_bytes(),b"old")
        self.assertEqual(work_once(self.q),"IDLE")

    @skipUnless(os.environ.get("MDQ_RUN_SYNTHETIC_CPU")=="1","Explicit opt-in to CPU mdrun")
    def test_snapshot_executes_once(self):
        request=self.add()
        original=digest(self.f.read_bytes())
        self.f.write_bytes(b"changed")
        self.assertEqual(work_once(self.q),"COMPLETED")
        self.assertEqual(work_once(self.q),"IDLE")
        wd=self.q.jobs/request
        self.assertEqual(digest((wd/"md.tpr").read_bytes()),original)
        self.assertEqual(Intake(self.root).result(self.session,request),(wd/"md.gro").read_bytes())
