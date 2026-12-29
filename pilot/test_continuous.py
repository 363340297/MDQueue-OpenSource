"""Real loopback, sqlite, controller, grants and lease transactions. Synthetic Slurm and OS peers."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import test_dynamic as fixture
import continuous as c
import node
import pilot as p
from unittest.mock import patch
import unittest, os, json, time
from dataclasses import asdict
from mdqueue_core.slot_probe import instant


@unittest.skipIf(os.getuid()==0,"non-root only")
class Repeat(unittest.TestCase):
    api=fixture.Dynamic.api
    login=fixture.Dynamic.login
    body=fixture.Dynamic.body
    accept=fixture.Dynamic.accept

    def setUp(self):
        original=fixture.d.Board
        def create(cfg,new=False):
            cfg.update(node_mode=True,enabled=True,minutes=8,limits=dict(c.HARD))
            return node.Board(cfg,new=new)
        with patch.object(fixture.d,"Board",side_effect=create):
            fixture.Dynamic.setUp(self)
        self.msg={}
        self.sent=[]
        self.alloc={}
        self.arrival=False
        self.fault=None
        self.patches=[]
        self.assertIs(original,c.Queue.__base__)
        def send(uid,msg):
            self.msg[uid]=json.loads(p.canonical(msg))
        def receive(uid):
            msg=self.msg.pop(uid)
            op,role=msg['op'],msg['role']
            assert p.owner(self.c,role)==('a' if uid==self.uids['a'] else 'b')
            if op=='prep':
                value=dict(directory='1-2',input=msg['spec']['digest'])
            elif op=='submit':
                self.sent.append([role,msg['request'],msg['cycle']])
                if self.fault=='lost':raise TimeoutError()
                n=str(len(self.sent))
                a=p.Allocation(p.CLUSTER,p.NODE,uid,n,'mdq-'+p.uuid.uuid4().hex,'2025-01-01T00:00:'+n.zfill(2))
                self.alloc[n]=a
                value=asdict(a)
            elif op=='started':
                n=msg['allocation']['native']
                value=dict(id=n,group=f'/slurm/job_{n}/step_batch')
            elif op=='live':value=True
            elif op=='natural':
                if self.arrival:
                    self.assertEqual(self.api('inputs',self.a)['window'],'AVAILABLE')
                    self.accept(self.a,self.body(self.a))
                    self.arrival=False
                    value=False
                else:value=True
            elif op=='clock':value=20
            elif op in ('pause','go'):
                if op=='pause':self.pauses+=1
                value=True
            elif op=='verify':
                value='PRIMARY_MISSING' if self.fault=='missing' else p.canonical(dict(
                    origin=msg['origin'],end=instant(msg['allocation']['submit']),
                    proof=dict(step=30,target_step=300000,action_id=msg['request'])))
            elif op=='result':
                value=dict(checkpoint='e'*64,start_step=30,final_step=300000,verified_outputs=3)
            elif op=='frame':
                value=fixture.frame()
            else:raise AssertionError(op)
            return {'ok':value}

        for k,f in [('send',send),('receive',receive),('released',lambda *args:None),
                    ('_allocation',lambda _,row,uid:self.alloc[row.native_id])]:
            self.stack.enter_context(patch.object(p,k,side_effect=f))
        self.stack.enter_context(patch.object(p.SlotProbe,'idle'))
        self.stack.enter_context(patch.object(p.SlotProbe,'finished',side_effect=lambda a:(instant(a.submit),)*2))

    def reopen(self):
        self.q=node.Board(self.c)
        self.q.lock_lost()

    def tick(self):
        self.q.accounts.operator=node.Operator(os.getuid())
        return c.advance(self.q,self.uids,self.q.accounts.operator)

    def test_two_pauses_normal_only_restart(self):
        first=self.body(self.b,'exploration')
        later=self.body(self.b,'exploration')
        ordinary=self.body(self.a)
        for t,body in [(self.b,first),(self.b,later),(self.a,ordinary)]:self.accept(t,body)
        self.reopen()
        self.assertTrue(self.tick())
        self.assertEqual(self.sent[0][1],ordinary['request_id'])
        for i,body in enumerate((first,later)):
            self.reopen()
            self.arrival=True
            self.assertTrue(self.tick())
            self.assertEqual([r[0][0] for r in self.sent[-3:]],['A','N','R'])
            self.assertEqual(self.sent[-1][2],body['request_id'])
            self.assertEqual(self.sent[-3][1],body['request_id'])
            self.assertNotEqual(self.sent[-1][1],body['request_id'])
            r=self.api('tasks',self.b,body)
            self.assertEqual((r['execution_state'],r['priority'],r['saved'],r['resumed']),
                             ('COMPLETED','exploration',30,30))
            self.assertEqual(len(r['attempts']),2)
            self.api('result',self.a,dict(request_id=body['request_id']),401)
        self.reopen()
        self.assertFalse(self.tick())
        self.assertEqual(len(set(v[1] for v in self.sent)),7)
        self.assertEqual(self.pauses,2)
        self.assertEqual(len(list(self.q.root.glob('*.lookup'))),7)
        with self.q.accounts.transaction() as db:
            for table,count in [('entries',5),('attempts',7),('single_resume',2),('resume_dispatch_intent',2),
                                ('pause_decision',2),('resume_observed',2),('cycles',3)]:
                self.assertEqual(db.execute('select count(*) from '+table).fetchone()[0],count)
            self.assertEqual(db.execute("SELECT count(*) FROM single_resume WHERE state='VERIFIED'").fetchone()[0],2)
        self.assertEqual(self.api('result',self.b,dict(request_id=first['request_id'])),fixture.frame().encode())
        self.api('tasks',self.b,dict(first,label='conflict'),409)
        self.assertFalse(self.tick())

    def test_refresh_visibility(self):
        old=self.body(self.a)
        self.accept(self.a,old)
        def scan(uid):
            if uid==self.uids['b']:
                return {'ok':[dict(name="lead.tpr",digest="c"*64,atoms=64,steps=300000,inbox="1-2",work="1-3")]}
            return {'ok':[dict(name="quick.tpr",digest="e"*64,atoms=64,steps=2000,inbox="1-2",work="1-3")]}
        def refresh():
            with patch.object(p,"send"),patch.object(p,"receive",side_effect=scan):
                self.q.catalog(self.uids)
        with self.assertRaises(ValueError):refresh()
        self.assertTrue(self.tick())
        refresh()
        self.assertEqual(self.api("inputs",self.b)["inputs"][0]["id"],self.inputs[self.b])
        key=self.api("inputs",self.a)["inputs"][0]["id"]
        self.assertNotEqual(key,old['input_id'])
        self.api("tasks",self.a,self.body(self.a),401)
        self.assertEqual(self.api('tasks',self.a,old)['execution_state'],'COMPLETED')
        self.accept(self.a,dict(self.body(self.a),input_id=key))
        self.assertTrue(self.tick())
        self.assertEqual(len(self.sent),2)

    def test_grant_preflight(self):
        from mdqueue_core.ai_gateway import grant, invoke
        secret=grant(self.q,self.a,"read",3)["secret"]
        fields=self.body(self.a)
        fields.pop("request_id")
        info=invoke(self.q,secret,"preflight_task",fields)["data"]
        self.assertEqual((info["seconds"],info["gpu"],info["reserved"]),(480,0,False))
        with self.assertRaises(c.AccessDenied):
            invoke(self.q,secret,"submit_task",self.body(self.a))
        self.assertFalse(self.tick())

    def test_crash_before_archive(self):
        self.accept(self.a,self.body(self.a))
        self.q.claim(self.admin)
        with self.q.accounts.transaction() as db:
            db.execute("UPDATE instance SET phase='DONE'")
        with self.assertRaises(ValueError):self.reopen()
        self.assertEqual(self.api('inputs',self.a)['window'],'HALT')
        self.assertFalse(self.sent)

    def test_controller_loop_and_idle_exit(self):
        # Exercise the actual foreground controller, with no real OS signal.
        for token,priority in [(self.b,"exploration"),(self.a,"normal"),(self.b,"exploration")]:
            self.accept(token,self.body(token,priority))
        signals={}
        def register(sig,fn):
            signals[sig]=fn
        def idle(seconds):
            self.assertEqual(seconds,2)
            signals[node.signal.SIGTERM]()
        def recv(uid):
            if self.msg.get(uid)=={"op":"ping"}:
                self.msg.pop(uid)
                return {"ok":True}
            return receiver(uid)
        receiver=p.receive
        with patch.object(node.signal,"signal",side_effect=register),patch.object(node.time,"sleep",side_effect=idle),patch.object(p,"receive",side_effect=recv):
            node.controller(self.q)(self.uids)
        self.assertEqual([item[0][0] for item in self.sent],["N","A","A"])
        self.reopen()
        self.assertFalse(self.tick())
        self.assertFalse(self.msg)

    def test_maintenance_preserves_receipts(self):
        job=self.body(self.a)
        self.accept(self.a,job)
        self.q.maintenance(True)
        self.reopen()
        self.assertEqual(self.api('inputs',self.a)['window'],'MAINTENANCE')
        self.api('tasks',self.a,self.body(self.a),409)
        self.assertTrue(self.tick())
        self.assertEqual(self.api('tasks',self.a,job)['execution_state'],'COMPLETED')
        self.assertFalse(self.tick())
        self.q.maintenance(False)
        self.assertEqual(self.api('inputs',self.a)['window'],'AVAILABLE')
        self.assertEqual(len(self.sent),1)

    def test_permission_revoked_before_claim(self):
        self.accept(self.a,self.body(self.a))
        self.api('members/disable',self.admin,dict(user_id=self.members[0]['user_id']))
        with self.assertRaises(ValueError):self.tick()
        with self.assertRaises(ValueError):self.reopen()
        with self.assertRaises(ValueError):self.q.maintenance(False)
        self.assertEqual(self.api('inputs',self.b)['window'],'HALT')
        self.assertFalse(self.sent)

    def test_config_and_launcher(self):
        config=dict(enabled=False,cluster="cpuq",node="cpuone",users=dict(a=21001,b=21002,ctl=21003),
                    lead="b",run=p.ident(),pin="a"*64,image="b"*64,gmx="/opt/gromacs/bin/gmx",minutes=8,limits=c.HARD)
        node.validate(config)
        with self.assertRaises(ValueError):node.dispatch(config,["run","--dispatch"])
        for bad in (dict(enabled=1),dict(users=dict(a=21001,b=21001,ctl=21003)),dict(minutes=11),dict(executable="x")):
            with self.assertRaises(ValueError):node.validate(dict(config,**bad))
        request=p.ident()
        a=dict(self.c,cycle=request)
        self.assertNotEqual(p.handshake(a,"a"),p.handshake(dict(a,minutes=7),"a"))
        first=p.batch(a,"A",request)
        second=p.batch(a,"R",p.ident())
        self.assertEqual((first.cpus,first.gpus,first.minutes),(1,0,8))
        self.assertEqual(first.directory,second.directory)
        self.assertNotEqual(first.encode(),second.encode())
        self.assertIn("node.py batch A "+request+" "+request,first.script)
        with self.assertRaises(ValueError):p.batch(a,"Na"+p.uuid.uuid4().hex,request)

    def test_status_after_timeout(self):
        import io
        from contextlib import redirect_stdout

        def status():
            with redirect_stdout(io.StringIO()) as stream:
                node.dispatch(self.c, ["status"])
            return json.loads(stream.getvalue())

        self.accept(self.a,self.body(self.a))
        self.accept(self.b,self.body(self.b))
        with self.q.accounts.transaction() as db:
            db.execute("UPDATE instance SET phase='RUN',beat=?",(int(time.time()),))
            db.execute("UPDATE entries SET state='RUNNING',step=10600 WHERE request=?",(self.ids[0],))
            db.execute("""INSERT INTO attempts(role,slot,request,native,sent)
                       SELECT 'N',slot,request,'1',1 FROM entries WHERE request=?""",(self.ids[0],))
        self.assertEqual(status()["jobs"],{"RUNNING":1,"QUEUED":1})
        for phase,beat in [("RUN",int(time.time())-91),("RUN",int(time.time())+600),("HALT",None)]:
            with self.q.accounts.transaction() as db:
                db.execute("UPDATE instance SET phase=?,beat=?",(phase,beat))
            report=status()
            self.assertEqual(report,dict(phase=phase,window="HALT",stale=True,
                last_recorded_nonfinal={"RUNNING":1,"QUEUED":1},last_heartbeat_unix=beat,
                jobs={"UNKNOWN":1,"BLOCKED":1},action="RECONCILE_ONLY"))
            for who,state in [(self.a,"UNKNOWN"),(self.b,"BLOCKED")]:
                row,=self.api("tasks",who)["tasks"]
                self.assertEqual(row["execution_state"],state)
            with self.q.accounts.transaction() as db:
                self.assertEqual(tuple(db.execute("SELECT state,step FROM entries WHERE request=?",
                                                 (self.ids[0],)).fetchone()),("RUNNING",10600))
                self.assertEqual(db.execute("SELECT count(*) FROM attempts").fetchone()[0],1)
        with self.q.accounts.transaction() as db:
            db.execute("UPDATE entries SET state='COMPLETED' WHERE request=?",(self.ids[0],))
            db.execute("UPDATE entries SET state='FAILED' WHERE request=?",(self.ids[1],))
        self.assertEqual(status()["jobs"],{"COMPLETED":1,"FAILED":1})
        self.assertFalse(self.sent)

    def test_lost(self):
        body=self.body(self.a)
        self.accept(self.a,body)
        self.fault='lost'
        with self.assertRaises(TimeoutError):self.tick()
        with self.assertRaises(ValueError):self.reopen()
        self.assertEqual(self.api('tasks',self.a,body)['execution_state'],'UNKNOWN')
        self.api('tasks',self.a,self.body(self.a),409)
        self.assertEqual(len(self.sent),1)

    def test_missing(self):
        self.accept(self.b,self.body(self.b,'exploration'))
        self.arrival=True
        self.fault='missing'
        with self.assertRaises(p.MissingPrimary):self.tick()
        with self.assertRaises(ValueError):self.reopen()
        self.assertEqual(len(self.sent),1)

    def test_crash_after_claim(self):
        self.accept(self.a,self.body(self.a))
        self.q.claim(self.admin)
        with self.assertRaises(ValueError):self.reopen()
        self.api('tasks',self.a,self.body(self.a),409)
        self.assertFalse(self.sent)

    def test_natural_limits(self):
        self.api('tasks',self.a,self.body(self.a,'exploration'),401)
        self.accept(self.b,self.body(self.b,'exploration'))
        self.assertTrue(self.tick())
        self.reopen()
        self.assertFalse(self.tick())
        self.assertEqual(len(self.sent),1)
        for k,v in c.HARD.items():
            with self.assertRaises(ValueError):c.limits(dict(self.c,limits=dict(c.HARD,**{k:v+1})))


if __name__=='__main__':
    unittest.main()
