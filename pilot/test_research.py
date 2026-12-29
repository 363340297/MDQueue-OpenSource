"""Research policy and admission checks using offline peers only."""
import os, tempfile, unittest, uuid
from pathlib import Path
from unittest.mock import patch
import test_ordinary as small
import node, pilot as p, continuous as c
from mdqueue_core import research as q, slot_probe as sp


def profile():
    return dict(small.profile(),minutes=360,limits=dict(q.MAXIMA),
                research=dict(file_mib=256,task_mib=4096,volume_mib=8192))


class Policy(unittest.TestCase):
    def test_template(self):
        cfg=profile()
        c.limits(cfg)
        req=p.ident()
        job=p.batch(cfg,"Nb"+uuid.UUID(req).hex,req)
        self.assertEqual((job.cpus,job.minutes,job.gpus),(2,360,0))
        self.assertIn("--cpus-per-task=2",p.command(job,"mdq-"+uuid.uuid4().hex))
        for bad in [dict(minutes=361),dict(ordinary_threads=1),dict(limits=dict(q.MAXIMA,steps=1000001)),
                    dict(research=dict(cfg["research"],file_mib=257)),dict(research={})]:
            with self.assertRaises(ValueError):c.limits(dict(cfg,**bad))
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"work").mkdir(mode=0o700)
            with self.assertRaises(ValueError):q.volume(root,cfg["research"])

    def test_stream(self):
        with tempfile.TemporaryFile() as f:
            fd=f.fileno()
            f.write(b"x\n"*(q.BLOCK//2-2)+b"Fatal error:\nFinished mdrun\n")
            f.flush()
            with self.assertRaises(ValueError):q.log(fd,os.fstat(fd),2)
            with self.assertRaises(ValueError):list(q.blocks(fd,1,q.BLOCK))
            f.seek(0)
            f.truncate()
            f.write(b"Using 2 OpenMP threads\n")
            f.flush()
            q.log(fd,os.fstat(fd),2,stderr=True)
            with self.assertRaises(ValueError):q.log(fd,os.fstat(fd),4,stderr=True)

    def test_abnormal_parent(self):
        a=p.Allocation("cpuq","cpuone",21001,"18","mdq-"+uuid.uuid4().hex,"2025-01-01T00:00:00")
        class Probe:
            _cluster=lambda self,alloc:None
            def __call__(self,args):
                return "" if args==sp._QUEUE else self.report
        probe=Probe()
        for state in ("TIMEOUT","OUT_OF_MEMORY","FAILED","CANCELLED by 42"):
            probe.report=f"18|cpuq|21001|{a.marker}|{a.submit}|{a.submit}|{a.submit}|{state}|1:0|cpuone"
            with self.assertRaises(TimeoutError):sp.SlotProbe.finished(probe,a,stop_on_failure=True)
            probe.report=probe.report.replace("21001","21002")
            with self.assertRaises(ValueError):sp.SlotProbe.finished(probe,a,stop_on_failure=True)


@unittest.skipIf(os.getuid()==0,"unprivileged only")
class Admission(unittest.TestCase):
    api=small.preview.Repeat.api
    login=small.preview.Repeat.login
    body=small.preview.Repeat.body
    tick=small.preview.Repeat.tick
    accept=small.preview.Repeat.accept
    reopen=small.preview.Repeat.reopen

    def setUp(self):
        original=node.Board
        def create(cfg,new=False):
            for k in ("ordinary_threads","minutes","limits","research"):
                cfg[k]=profile()[k]
            return original(cfg,new=new)
        with patch.object(node,"Board",side_effect=create):
            small.preview.Repeat.setUp(self)

    def test_reserved(self):
        self.accept(self.b,self.body(self.b))
        self.assertEqual(self.api("inputs",self.a)["window"],"CAPACITY")
        self.api("tasks",self.a,self.body(self.a),409)
        self.assertEqual(self.sent,[])

    def test_uncertain(self):
        small.preview.Repeat.test_lost(self)

    def test_parent_timeout_halts(self):
        body=self.body(self.a)
        self.accept(self.a,body)
        def timeout(a,*,stop_on_failure=False):
            self.assertTrue(stop_on_failure)
            raise TimeoutError()
        with patch.object(p.SlotProbe,"finished",side_effect=timeout):
            with self.assertRaises(TimeoutError):self.tick()
        with self.assertRaises(ValueError):self.reopen()
        self.assertEqual(self.api("tasks",self.a,body)["execution_state"],"UNKNOWN")
        self.assertEqual(len(self.sent),1)

    def test_complete(self):
        body=self.body(self.b)
        self.accept(self.b,body)
        def terminal(a,*,stop_on_failure=False):
            return (small.preview.instant(a.submit),)*2
        with patch.object(p.SlotProbe,"finished",side_effect=terminal):
            self.assertTrue(self.tick())
        self.reopen()
        self.assertEqual(self.api("tasks",self.b,body)["execution_state"],"COMPLETED")
        self.assertEqual(self.api("inputs",self.a)["window"],"CAPACITY")
        self.assertFalse(self.tick())
        self.assertEqual(len(self.sent),1)


class Results(unittest.TestCase):
    def test_max_frame_over_socket(self):
        import socket
        from concurrent.futures import ThreadPoolExecutor
        n=q.MAXIMA["atoms"]
        with tempfile.TemporaryFile() as f:
            f.write(f"test\n{n}\n".encode())
            for i in range(1,n+1):
                f.write((f"{'A':15}{i:5d}"+"   1.000"*6+"\n").encode())
            f.write(b" 1 1 1\n")
            f.flush()
            q.gro(f.fileno(),f.tell(),n)
            f.seek(0)
            frame=f.read().decode()
        x,y=socket.socketpair()
        with x,y,patch.object(p,"MESSAGE_LIMIT",5<<20),ThreadPoolExecutor(1) as pool:
            x.settimeout(10)
            y.settimeout(10)
            future=pool.submit(p.send,x,{"ok":frame})
            self.assertEqual(p.receive(y),{"ok":frame})
            future.result()

    def test_directory_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
            try:
                for i in range(3):
                    with (path/str(i)).open("xb") as f:f.truncate(q.MIB)
                self.assertGreaterEqual(q.bytes_used(fd,profile()["research"]),3*q.MIB)
                with self.assertRaises(ValueError):q.bytes_used(fd,dict(file_mib=1,task_mib=2))
            finally:
                os.close(fd)


class MountEvidence(unittest.TestCase):
    def test_one_private_volume_only(self):
        from types import SimpleNamespace as Record
        from unittest.mock import Mock
        import stat
        root=Mock()
        root.stat.return_value.st_dev=1
        work=Mock()
        work.lstat.return_value=Record(st_mode=stat.S_IFDIR|0o700,st_uid=os.getuid(),st_dev=2)
        class Home:
            def __truediv__(self,part):
                if part!="work":raise AssertionError()
                return work
            stat=root.stat
        work.__str__=Mock(return_value="/isolated/work")
        r=profile()["research"]
        fs=Record(f_blocks=8192,f_frsize=q.MIB,f_bavail=8192,f_favail=130)
        row="30 20 0:2 / /isolated/work rw - ext4 /dev/vdb rw"
        with patch.object(os.path,"ismount",return_value=True),patch.object(os,"statvfs",return_value=fs),\
             patch.object(Path,"read_text",return_value=row) as text:
            self.assertEqual(q.volume(Home(),r),2)
            for bad in (row+"\n"+row.replace("isolated","other"),row.replace(" / "," /subset "),
                        row+"\n"+row.replace("0:2","0:3").replace("/work","/work/sub")):
                text.return_value=bad
                with self.assertRaises(ValueError):q.volume(Home(),r)
            text.return_value=row
            fs.f_bavail-=1
            with self.assertRaises(ValueError):q.volume(Home(),r)
            fs.f_bavail+=1
            fs.f_blocks+=1
            with self.assertRaises(ValueError):q.volume(Home(),r)
