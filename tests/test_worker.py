from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from dataclasses import replace
from hashlib import sha256
import os
import pwd
import secrets
import uuid

from mdqueue_core.accounts import Accounts,AccessDenied
from mdqueue_core.bindings import BindingAuthority,AuthenticatedPeer
from mdqueue_core.ledger import RequestConflict
from mdqueue_core.preflight import Workspace
from mdqueue_core.slurm_adapter import SlurmAdapter
from mdqueue_core.worker import LocalWorker


class FixtureTransport:
    def __init__(self,owner):
        self.owner=owner
        self.marker=None
        self.calls=0
        self.lost=False

    def __call__(self,argv,data):
        if argv[0]=="scontrol":return "ClusterName = demo_cluster"
        if argv[0]=="sbatch":
            self.calls+=1
            self.marker=next(a[11:] for a in argv if a.startswith("--job-name="))
            if self.lost:raise TimeoutError()
            return "42;demo_cluster"
        if argv[0]=="squeue":
            return "42|"+self.owner+"|"+self.marker if self.marker else ""
        if argv[0]=="sacct":return ""
        raise AssertionError("Synthetic scheduler received unexpected command")


class WorkerTests(TestCase):
    def setUp(self):
        if not os.getuid():self.skipTest("Nonprivileged account required")
        self.temp=TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        accounts=Accounts(self.root/"auth")
        phrase=secrets.token_urlsafe(24)
        accounts.bootstrap("demo_admin",phrase)
        self.admin=accounts.login("demo_admin",phrase).bearer
        principal=accounts.create_member(self.admin,"demo_member",phrase)
        self.bearer=accounts.login("demo_member",phrase).bearer
        self.auth=BindingAuthority(accounts)
        self.peer=AuthenticatedPeer(sha256(b"synthetic cert").hexdigest())
        self.binding=self.auth.register(self.admin,principal.user_id,"demo_cluster",os.getuid(),self.peer)
        data=self.root/"work";data.mkdir(mode=0o700)
        (data/"job").mkdir(mode=0o700)
        (data/"job"/"run.sh").write_text("#!/bin/bash\necho synthetic\n")
        self.ws=Workspace(data)
        self.workload=self.ws.load(Path("job"),"run.sh").encode()
        self.fake=FixtureTransport(pwd.getpwuid(os.getuid()).pw_name)
        self.adapter=SlurmAdapter("demo_cluster",self.fake.owner,self.fake,self.ws.check)
        self.worker=LocalWorker(self.binding,self.ws,self.adapter,self.root/"worker",dispatch_enabled=True)

    def claim(self,action="submit",payload=None):
        if payload is None:payload=self.workload
        grant=self.auth.issue(self.bearer,self.binding.binding_id,str(uuid.uuid4()),action,sha256(payload).hexdigest())
        return self.auth.claim(self.peer,grant.proof)

    def test_owner_claim_preflight_and_exact_receipt(self):
        pre=self.claim("preflight")
        self.assertEqual(self.worker.execute(pre,self.workload).state,"PREFLIGHT_OK")
        self.assertEqual(self.fake.calls,0)
        claim=self.claim()
        receipt=self.worker.execute(claim,self.workload)
        self.assertEqual((receipt.state,receipt.native_id),("SUBMITTED","42"))
        self.auth.resolve(self.peer,claim.action_id,claim.payload_sha256,receipt.digest())
        self.assertEqual(self.worker.execute(claim,self.workload),receipt)
        self.assertEqual(self.fake.calls,1)

    def test_lost_reply_then_restart_reconcile_no_dispatch(self):
        self.fake.lost=True
        claim=self.claim()
        receipt=self.worker.execute(claim,self.workload)
        self.assertEqual(receipt.state,"UNKNOWN")
        reopen=LocalWorker(self.binding,self.ws,self.adapter,self.root/"worker",dispatch_enabled=True)
        restored=reopen.reconcile(claim,self.workload)
        self.assertEqual(restored.native_id,"42")
        self.assertEqual(self.fake.calls,1)

    def test_wrong_claim_scope_and_tampered_payload(self):
        claim=self.claim()
        with self.assertRaises(AccessDenied):
            self.worker.execute(replace(claim,binding=replace(self.binding,version=2)),self.workload)
        with self.assertRaises(AccessDenied):
            self.worker.execute(claim,self.workload+b"x")
        self.assertEqual(self.fake.calls,0)

    def test_distinct_request_same_directory_fails_closed(self):
        a=self.claim()
        self.worker.execute(a,self.workload)
        with self.assertRaises(RequestConflict):self.worker.execute(self.claim(),self.workload)
        self.assertEqual(self.fake.calls,1)

    def test_dispatch_disabled_and_no_reconciliation_without_reservation(self):
        worker=LocalWorker(self.binding,self.ws,self.adapter,self.root/"disabled")
        claim=self.claim()
        with self.assertRaises(AccessDenied):worker.execute(claim,self.workload)
        with self.assertRaises(AccessDenied):worker.reconcile(claim,self.workload)
        self.assertEqual(self.fake.calls,0)

    def test_local_worker_identity_mismatch(self):
        with self.assertRaises(AccessDenied):
            LocalWorker(replace(self.binding,uid=self.binding.uid+1),self.ws,self.adapter,self.root/"bad")

    def test_directory_outside_permitted_root(self):
        from mdqueue_core.slurm_adapter import Workload
        bad=Workload(str(self.root), "#!/bin/bash\necho synthetic\n").encode()
        claim=self.claim(payload=bad)
        with self.assertRaises(ValueError):self.worker.execute(claim,bad)
        self.assertEqual(self.fake.calls,0)
