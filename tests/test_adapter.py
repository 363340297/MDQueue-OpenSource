from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import os
import uuid

from mdqueue_core.ledger import Journal
from mdqueue_core.slurm_adapter import SlurmAdapter, Workload, ObservationError
from mdqueue_core.preflight import Workspace


class FakeTransport:
    def __init__(self):
        self.cluster = "demo_cluster"
        self.owner = "demo_user"
        self.active = []
        self.history = []
        self.calls = []
        self.mode = None

    def __call__(self, argv, data):
        self.calls.append((argv,data))
        if argv[0] == "scontrol":
            return "ClusterName = " + self.cluster + "\n"
        if argv[0] == "sbatch":
            marker = next(x.split("=",1)[1] for x in argv if x.startswith("--job-name="))
            self.active.append(("42",self.owner,marker))
            if self.mode == "timeout":
                raise TimeoutError()
            return "42;"+self.cluster+"\n"
        if argv[0] == "squeue":
            assert any(x.startswith("--name=mdq-") for x in argv)
            return "\n".join("|".join(r) for r in self.active)
        if argv[0] == "sacct":
            assert any(x.startswith("--name=mdq-") for x in argv)
            assert "--format=JobIDRaw%30,User%64,Cluster%64,JobName%64,Submit%32" in argv
            if self.mode == "accounting_down":
                raise OSError()
            return "\n".join("|".join(r) for r in self.history)
        raise AssertionError("Unexpected command")


class AdapterTests(TestCase):
    def setUp(self):
        self.t = TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.root = Path(self.t.name).resolve()
        self.workspace = Workspace(self.root)
        (self.root/"job").mkdir(mode=0o700)
        self.script = self.root/"job"/"run.sh"
        self.script.write_text("#!/bin/bash\nprintf 'synthetic workload\\n'\n")
        self.job = self.workspace.load(Path("job"),"run.sh",cpus=4,gpus=0)
        self.fake = FakeTransport()
        self.adapter = SlurmAdapter(self.fake.cluster,self.fake.owner,self.fake,
                                    self.workspace.check,
                                    now=lambda: datetime(2026,1,10,tzinfo=timezone.utc))
        self.ledger = Journal(self.root/"state",self.adapter)
        self.rid = str(uuid.uuid4())

    def test_exact_dispatch_and_query_no_real_commands(self):
        row = self.ledger.submit(self.rid,self.job.encode())
        self.assertEqual(row.state,"SUBMITTED")
        self.assertEqual(row.native_id,"42")
        args, data = next(x for x in self.fake.calls if x[0][0]=="sbatch")
        self.assertIn("--job-name="+row.marker,args)
        self.assertIn("--export=NIL",args)
        self.assertIn("--cpus-per-task=4",args)
        self.assertFalse(any(v.startswith("--gpu") for v in args))
        self.assertEqual(data,self.job.script.encode())
        self.assertTrue(any("--local" in a for a,_ in self.fake.calls if a[0]=="sacct"))

    def test_gpu_denied_before_transport(self):
        for value in (1,16,-1,True):
            with self.assertRaises(ValueError):
                self.workspace.load(Path("job"),"run.sh",cpus=4,gpus=value)
        self.assertEqual(self.fake.calls,[])

    def test_lost_reply_completed_job_recovered(self):
        self.fake.mode = "timeout"
        row = self.ledger.submit(self.rid,self.job.encode())
        self.assertEqual(row.state,"UNKNOWN")
        self.fake.active.clear()
        self.fake.history.append(("42",self.fake.owner,self.fake.cluster,row.marker,"2026-01-10T00:00:00"))
        self.assertEqual(self.ledger.reconcile(self.rid).native_id,"42")
        self.assertEqual(sum(a[0]=="sbatch" for a,_ in self.fake.calls),1)

    def test_query_failure_preserves_uncertainty(self):
        self.fake.mode = "accounting_down"
        self.assertEqual(self.ledger.submit(self.rid,self.job.encode()).state,"UNKNOWN")
        self.assertEqual(self.ledger.reconcile(self.rid).state,"UNKNOWN")
        self.assertEqual(sum(a[0]=="sbatch" for a,_ in self.fake.calls),1)

    def test_wrong_cluster_no_dispatch(self):
        self.fake.cluster = "different"
        self.assertEqual(self.ledger.submit(self.rid,self.job.encode()).state,"UNKNOWN")
        self.assertFalse(any(a[0]=="sbatch" for a,_ in self.fake.calls))

    def test_wrong_owner_and_ambiguous(self):
        marker="mdq-"+uuid.uuid4().hex
        self.fake.active.append(("42","other_user",marker))
        with self.assertRaises(ObservationError):
            self.adapter.lookup(marker)
        self.fake.active=[("42",self.fake.owner,marker),("43",self.fake.owner,marker)]
        self.assertEqual(len(self.adapter.lookup(marker)),2)

    def test_duplicate_native_id_history_rejected(self):
        m="mdq-"+uuid.uuid4().hex
        self.fake.history=[("42",self.fake.owner,self.fake.cluster,m,"2026-01-08T00:00:00"),
                           ("42",self.fake.owner,self.fake.cluster,m,"2026-01-09T00:00:00")]
        with self.assertRaises(ObservationError):
            self.adapter.lookup(m)

    def test_history_and_active_same_job_merge(self):
        m="mdq-"+uuid.uuid4().hex
        self.fake.active=[("42",self.fake.owner,m)]
        self.fake.history=[("42",self.fake.owner,self.fake.cluster,m,"2026-01-09T00:00:00")]
        self.assertEqual(len(self.adapter.lookup(m)),1)

    def test_external_directory_and_script_symlink(self):
        with self.assertRaises(ValueError):
            self.workspace.check(Workload(str(self.root.parent),self.job.script))
        (self.root/"job"/"link.sh").symlink_to(self.script)
        with self.assertRaises(OSError):
            self.workspace.load(Path("job"),"link.sh")
        (self.root/"alias").symlink_to(self.root/"job")
        with self.assertRaises(OSError):
            self.workspace.load(Path("alias"),"run.sh")

    def test_fifo_link_and_insecure_modes(self):
        fifo=self.root/"job"/"fifo"
        os.mkfifo(fifo)
        with self.assertRaises(ValueError):
            self.workspace.load(Path("job"),"fifo")
        hard=self.root/"job"/"hard.sh"
        os.link(self.script,hard)
        with self.assertRaises(ValueError):
            self.workspace.load(Path("job"),"run.sh")
        hard.unlink()
        self.script.chmod(0o666)
        with self.assertRaises(ValueError):
            self.workspace.load(Path("job"),"run.sh")

    def test_no_directives_invalid_payload_or_resource_injection(self):
        for script in ("#!/bin/bash\n#SBATCH --array=1-3\n","#!/bin/bash\r\n"):
            with self.assertRaises(ValueError):
                Workload(str(self.root/"job"),script).encode()
        with self.assertRaises(ValueError):
            Workload(str(self.root/"job"),self.job.script,cpus=True).encode()
        with self.assertRaises(ValueError):
            Workload.decode(b'{"script":"invalid"}')
        self.assertFalse(any(a[0]=="sbatch" for a,_ in self.fake.calls))
