from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase,mock
import os
import pwd
import sys
import uuid
from mdqueue_core.transport import BoundLocalTransport,COMMANDS
from mdqueue_core.slurm_adapter import SlurmAdapter,ObservationError
from mdqueue_core.ledger import Journal
from mdqueue_core.preflight import Workspace


class TransportTests(TestCase):
    def setUp(self):
        if os.getuid()==0:
            self.skipTest("Transport requires an unprivileged test account")
        self.t=TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.root=Path(self.t.name).resolve()
        self.commands=self.root/"commands";self.commands.mkdir(mode=0o700)
        self.home=self.root/"private";self.home.mkdir(mode=0o700)
        self.owner=pwd.getpwuid(os.getuid()).pw_name
        self.marker="mdq-"+uuid.uuid4().hex
        for command in COMMANDS:
            self.write(command,"print('fixture')")

    def write(self,name,body):
        path=self.commands/name
        path.write_text("#!"+sys.executable+"\n"+body+"\n")
        path.chmod(0o700)

    def test_minimal_env_no_shell_and_no_arbitrary_command(self):
        self.write("scontrol","import os,sys\nassert sys.argv[1:]==['show','config']\nassert 'MDQ_FIXTURE_PRIVATE' not in os.environ\nprint('ClusterName = fixture')")
        tr=BoundLocalTransport(self.commands,self.home)
        with mock.patch.dict(os.environ,{"MDQ_FIXTURE_PRIVATE":"synthetic"}):
            self.assertIn("ClusterName",tr(("scontrol","show","config")))
        for args in (("sh","-c","echo forbidden"),("scontrol","update","job=1"),
                     ("squeue","--clusters=other")):
            with self.assertRaises(ObservationError):tr(args)

    def test_gpu_flag_rejected_even_when_armed(self):
        tr=BoundLocalTransport(self.commands,self.home,allow_dispatch=True)
        argv=("sbatch","--parsable","--job-name="+self.marker,"--chdir="+str(self.home),
              "--export=NIL","--ntasks=1","--cpus-per-task=4","--time=20",
              "--output=slurm-%j.out","--error=slurm-%j.err")
        payload=b"#!/bin/bash\\nexit 0\\n"
        self.assertEqual(tr._validate(argv,payload),"sbatch")
        with self.assertRaises(ValueError):
            tr._validate(argv+("--gpus=1",),payload)

    def test_fixed_identity_and_command_mutation(self):
        tr=BoundLocalTransport(self.commands,self.home)
        with self.assertRaises(ValueError):
            SlurmAdapter("fixture","other_identity",tr,lambda _:None)
        self.write("scontrol","print('modified')")
        with self.assertRaises(ObservationError):tr(("scontrol","show","config"))

    def test_symlink_and_write_permissions_rejected(self):
        (self.commands/"scontrol").unlink()
        (self.commands/"scontrol").symlink_to(self.commands/"squeue")
        with self.assertRaises(ValueError):BoundLocalTransport(self.commands,self.home)
        (self.commands/"scontrol").unlink()
        self.write("scontrol","print('fixture')")
        (self.commands/"scontrol").chmod(0o777)
        with self.assertRaises(ValueError):BoundLocalTransport(self.commands,self.home)

    def test_timeout_and_output_cap_are_generic(self):
        self.write("scontrol","import time\ntime.sleep(2)")
        tr=BoundLocalTransport(self.commands,self.home,timeout=.1)
        with self.assertRaisesRegex(ObservationError,"Local command refused"):
            tr(("scontrol","show","config"))
        self.write("scontrol","print('x'*10000)")
        tr=BoundLocalTransport(self.commands,self.home,max_output=100)
        with self.assertRaises(ObservationError):tr(("scontrol","show","config"))

    def test_no_stderr_or_exit_details_escape(self):
        self.write("scontrol","import sys\nprint('synthetic diagnostic',file=sys.stderr)\nsys.exit(2)")
        tr=BoundLocalTransport(self.commands,self.home)
        with self.assertRaises(ObservationError) as err:
            tr(("scontrol","show","config"))
        self.assertNotIn("synthetic diagnostic",str(err.exception))

    def test_fixture_subprocess_integration_with_journal(self):
        self.write("scontrol","print('ClusterName = fixture')")
        self.write("sbatch","import sys,pathlib\nassert sys.stdin.read().startswith('#!/bin/bash')\nm=next(x[11:] for x in sys.argv if x.startswith('--job-name='))\npathlib.Path('fixture-receipt').write_text(m)\nprint('42;fixture')")
        self.write("squeue","import pathlib\np=pathlib.Path('fixture-receipt')\nif p.exists():print('42|"+self.owner+"|'+p.read_text())")
        self.write("sacct","print('',end='')")
        (self.root/"work").mkdir(mode=0o700)
        (self.root/"work"/"job").mkdir(mode=0o700)
        (self.root/"work"/"job"/"script.sh").write_text("#!/bin/bash\necho synthetic\n")
        w=Workspace(self.root/"work")
        workload=w.load(Path("job"),"script.sh")
        # Refused by default. Explicit fixture dispatch is never a real job.
        tr=BoundLocalTransport(self.commands,self.home)
        adapter=SlurmAdapter("fixture",self.owner,tr,w.check)
        old=Journal(self.root/"old",adapter).submit(str(uuid.uuid4()),workload.encode())
        self.assertEqual(old.state,"UNKNOWN")
        self.assertFalse((self.home/"fixture-receipt").exists())
        tr=BoundLocalTransport(self.commands,self.home,allow_dispatch=True)
        adapter=SlurmAdapter("fixture",self.owner,tr,w.check)
        journal=Journal(self.root/"new",adapter)
        request=str(uuid.uuid4())
        row=journal.submit(request,workload.encode())
        self.assertEqual(row.native_id,"42")
        self.assertEqual(journal.submit(request,workload.encode()),row)
        self.assertEqual((self.home/"fixture-receipt").read_text(),row.marker)
