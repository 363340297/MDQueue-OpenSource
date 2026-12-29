"""Offline ordinary node admission and fixed template checks. No native dispatch."""
import os,sys,unittest,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import node
import continuous as c
import pilot as p
import test_continuous as preview
from unittest.mock import patch
from mdqueue_core.ai_gateway import grant,invoke


def profile(n=2):
    return dict(node_mode=True,dynamic=True,ordinary_threads=n,minutes=60,run=p.ident(),
                root="/scratch",pin="a"*64,image="b"*64,limits=dict(c.ORDINARY))


class Budget(unittest.TestCase):
    def test_only_declared_profiles(self):
        for n in (2,4):
            cfg=profile(n)
            c.limits(cfg)
            req=p.ident()
            job=p.batch(cfg,"Nb"+uuid.UUID(req).hex,req)
            self.assertEqual((job.cpus,job.minutes,job.gpus),(n,60,0))
            self.assertIn("--cpus-per-task="+str(n),p.command(job,"mdq-"+uuid.uuid4().hex))
            self.assertEqual(p.allocation_flags(job),("--exclusive","--no-requeue","--nodes=1","--mem=2048M"))
            other=dict(cfg,limits=dict(c.ORDINARY,jobs=2))
            self.assertNotEqual(job.encode(),p.batch(other,"Nb"+uuid.UUID(req).hex,req).encode())
            for role in ("A","R"):
                with self.assertRaises(ValueError):
                    p.batch(dict(cfg,cycle=req,lead="b"),role,req)
        for n in (None,True,1,3,5,"2",2.0):
            with self.assertRaises(ValueError):c.limits(profile(n))
        for k,v in c.ORDINARY.items():
            with self.assertRaises(ValueError):c.limits(dict(profile(),limits=dict(c.ORDINARY,**{k:v+1})))

    def test_actual_threads(self):
        from dynamic import verified_threads
        msg=b"Using 4 OpenMP threads\n"
        verified_threads(msg,4)
        for wrong in (b"",b"Using 1 OpenMP thread\n",msg*2):
            with self.assertRaises(ValueError):verified_threads(wrong,4)

    def test_allocation_mismatch(self):
        job={"NumCPUs":"4","CPUs/Task":"4","NumTasks":"1","TimeLimit":"01:00:00","MinMemoryNode":"2G"}
        args=[profile(4),job,"4",set(range(4)),2<<30,4<<30]
        c.allocation_evidence(*args)
        for ix,value in [(2,"2"),(3,{0,1}),(4,0),(4,(2<<30)+1),(5,1)]:
            bad=args.copy()
            bad[ix]=value
            with self.assertRaises(ValueError):c.allocation_evidence(*bad)
        for k in job:
            with self.assertRaises(ValueError):
                c.allocation_evidence(args[0],dict(job,**{k:"unexpected"}),*args[2:])


@unittest.skipIf(os.getuid()==0,"unprivileged only")
class Admission(unittest.TestCase):
    api=preview.Repeat.api
    login=preview.Repeat.login
    body=preview.Repeat.body
    tick=preview.Repeat.tick
    accept=preview.Repeat.accept

    def test_bound_normal_only(self):
        original=node.Board
        def create(cfg,new=False):
            cfg.update(ordinary_threads=2,minutes=60,limits=dict(c.ORDINARY))
            return original(cfg,new=new)
        with patch.object(node,"Board",side_effect=create):
            preview.Repeat.setUp(self)
        self.assertEqual(self.api("mode")["ordinary_threads"],2)
        self.assertEqual(self.api("me",self.b)["template"],"member")
        self.api("tasks",self.b,self.body(self.b,"exploration"),401)
        body=self.body(self.b)
        cap=grant(self.q,self.b,"read",2)["secret"]
        info=invoke(self.q,cap,"preflight_task",{k:v for k,v in body.items() if k!="request_id"})["data"]
        self.assertEqual((info["cpu"],info["seconds"],info["gpu"]),(2,3600,0))
        self.accept(self.b,body)
        self.assertTrue(self.tick())
        self.assertEqual(self.api("tasks",self.b,body)["execution_state"],"COMPLETED")
        self.assertEqual(len(self.sent),1)


if __name__=="__main__":
    unittest.main()
