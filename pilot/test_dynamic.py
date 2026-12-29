"""Real loopback, accounts, gate and controller. Explicitly simulated UIDs and Slurm."""
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch
import json
import os
import secrets
import sys
import tempfile
import threading
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parent))
import test_bridge as base
from test_bridge import config, frame, b, p, instant, COMMANDS
import dynamic as d


@unittest.skipIf(os.getuid()==0,"Unprivileged loopback only")
class Dynamic(unittest.TestCase):
    api = base.Integration.api
    login = base.Integration.login

    def setUp(self):
        self.stack=ExitStack()
        self.addCleanup(self.stack.close)
        self.root=Path(self.stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        self.c=dict(config(self.root),dynamic=True,lead="b")
        folder=self.root/"bin"
        folder.mkdir(mode=0o700)
        for cmd in COMMANDS:
            path=folder/cmd
            path.write_text("#!"+sys.executable+"\nraise SystemExit(90)\n")
            path.chmod(0o500)
        self.stack.enter_context(patch.object(p,"BIN",folder))
        self.stack.enter_context(patch("mdqueue_core.accounts.ITERATIONS", 1000))
        self.q=d.Board(self.c,new=True)
        self.pw={n:secrets.token_urlsafe(24) for n in ("manager","alpha","bravo")}
        self.q.accounts.bootstrap("manager",self.pw["manager"])
        self.server=b.LocalServer(self.q,0)
        self.addCleanup(self.server.server_close)
        threading.Thread(target=self.server.serve_forever,args=(.03,),daemon=True).start()
        self.addCleanup(self.server.shutdown)
        self.admin=self.login("manager")
        self.members=[self.api("members",self.admin,dict(name=n,passphrase=self.pw[n]),201)
                      for n in ("alpha","bravo")]
        self.a,self.b=self.login("alpha"),self.login("bravo")
        self.q.assign(self.admin,["alpha","bravo"])
        self.ids=[]
        self.uids={k:self.c["users"][k] for k in ("a","b")}
        self.stack.enter_context(patch.object(p,"peer_uid",side_effect=lambda uid:uid))
        self.report=self.stack.enter_context((self.root/"test-events").open("x"))


        def spec(uid):
            lead=uid==self.uids["b"]
            return {"ok":[dict(name="lead.tpr" if lead else "quick.tpr",atoms=64,
                digest=("c" if lead else "d")*64,steps=300000 if lead and "ordinary_threads" not in self.c else 2000,
                inbox="1-2",work="1-3")]}
        with patch.object(p,"send"),patch.object(p,"receive",side_effect=spec):
            self.q.catalog(self.uids)
        self.inputs={k:self.api("inputs",k)["inputs"][0]["id"] for k in (self.a,self.b)}
        self.pauses=0

    def body(self,token,priority="normal"):
        return dict(request_id=p.ident(),label="登记测试",input_id=self.inputs[token],priority=priority)

    def accept(self,token,body):
        self.api("preflight",token,{k:v for k,v in body.items() if k!="request_id"})
        response=self.api("tasks",token,body)
        self.assertEqual(response["receipt"],"LOCAL")
        self.assertEqual(self.api("tasks",token,body),response)
        self.ids.append(body["request_id"])

    def scenario(self,count,fault=None):
        body=self.body(self.b,"exploration")
        self.accept(self.b,body)
        self.api("tasks",self.a,self.body(self.a),409)
        t=d.DynamicTrial(self.c,self.uids,self.report,self.admin)
        allocations={}
        submitted=[]
        messages={}
        states=[]

        def send(uid,msg):
            messages[uid]=json.loads(p.canonical(msg))

        def receive(uid):
            m=messages.pop(uid)
            role,op=m["role"],m["op"]
            self.assertEqual(uid,self.uids[p.owner(self.c,role)])
            if op=="prep":
                value=dict(input=m["spec"]["digest"],directory="2-3")
            elif op=="live":
                value=True
            elif op=="natural":
                value=count==0
            elif op=="submit":
                if fault=="lost":
                    raise TimeoutError()
                submitted.append(role)
                n=str(len(submitted))
                if role!="R":
                    self.assertEqual(m["claim"]["request_id"],m["request"])
                self.assertEqual(m["binding"]["uid"],uid)
                a=p.Allocation(p.CLUSTER,p.NODE,uid,n,"mdq-"+p.uuid.uuid4().hex,"2025-01-01T00:00:"+n.zfill(2))
                allocations[n]=a
                value=asdict(a)
            elif op in ("go","pause"):
                if op=="pause":
                    self.pauses+=1
                value=True
            elif op=="started":
                n=m["allocation"]["native"]
                value=dict(id=n,group=f"/slurm/job_{n}/step_batch")
            elif op=="verify" and fault=="missing":
                value="PRIMARY_MISSING"
            elif op=="verify":
                value=p.canonical(dict(origin=asdict(t.o),end=t.times["A"][1],
                      proof=dict(step=30,target_step=300000,action_id=self.ids[1])))
            elif op=="result":
                value=dict(checkpoint="e"*64,start_step=30,final_step=300000,verified_outputs=3)
            elif op=="clock":
                value=20
            elif op=="frame":
                value=frame() if fault!="frame" else "corrupt"
            else:
                self.fail(op)
            return {"ok":value}

        for name,fn in (("send",send),("receive",receive),("released",lambda *a:None),
                        ("_allocation",lambda _,row,uid:allocations[row.native_id])):
            self.stack.enter_context(patch.object(p,name,side_effect=fn))
        self.stack.enter_context(patch.object(p.SlotProbe,"idle"))
        self.stack.enter_context(patch.object(p.SlotProbe,"finished",side_effect=lambda a:(instant(a.submit),)*2))

        event=t.event
        def record(stage,**kw):
            event(stage,**kw)
            states.append(self.api("reconcile",self.b,dict(request_id=self.ids[0])))
            if stage=="batch_entered" and kw["role"]=="A":
                self.api("tasks",self.a,self.body(self.a),409)
            if stage=="admission_open" and count:
                self.assertEqual(submitted,["A"])
                self.accept(self.a,self.body(self.a))
                if fault=="revoke":
                    self.api("members/disable",self.admin,dict(user_id=self.members[0]["user_id"]))
            if stage=="batch_entered" and kw["role"].startswith("N") and len(submitted)==2:
                for i in range(1,count):
                    token=self.b if i%2 else self.a
                    self.accept(token,self.body(token))
                if count==d.LIMIT:
                    self.assertEqual(self.api("inputs",self.b)["window"],"FULL")
                    self.api("tasks",self.a,self.body(self.a),409)
            if stage=="admission_closed":
                self.api("tasks",self.a,self.body(self.a),409)
        t.event=record
        if fault:
            with self.assertRaises((ValueError,PermissionError,TimeoutError,p.MissingPrimary)):
                t.run()
            t.event("blocked")
            with self.assertRaises(ValueError):
                d.DynamicTrial(self.c,self.uids,self.report,self.admin)
            self.assertNotIn("R",submitted)
            if fault=="frame":
                with self.q.accounts.transaction() as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM ordinary_admission WHERE finished IS NULL").fetchone()[0],1)
            current=self.api("tasks",self.b,body)
            self.assertEqual(current["execution_state"],"UNKNOWN")
            if fault in ("lost","revoke"):
                self.assertEqual(self.pauses,0)
                self.assertEqual(current["receipt"],"UNCERTAIN" if fault=="lost" else "SLURM")
            return
        t.run()
        expected=["A"]+[("Nb" if i%2 else "Na")+req.replace("-","") for i,req in enumerate(self.ids[1:])]
        self.assertEqual(submitted,expected+(["R"] if count else []))
        self.assertEqual(self.pauses,int(bool(count)))
        self.assertEqual(self.api("inputs",self.a)["window"],"DONE")
        task=d.Board(self.c).reconcile(self.b,self.ids[0])
        self.assertEqual(task["steps"],300000)
        self.assertEqual(task["resumed"],30 if count else None)
        self.assertEqual(len(task["attempts"]),2 if count else 1)
        self.assertEqual(self.api("result",self.b,dict(request_id=self.ids[0])),frame().encode())
        for token in (self.admin,self.a):
            self.api("result",token,dict(request_id=self.ids[0]),401)
        with self.q.accounts.transaction() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM ordinary_admission WHERE finished IS NOT NULL").fetchone()[0],count)
            self.assertEqual(db.execute("SELECT count(*) FROM single_resume").fetchone()[0],int(count>0))
            self.assertEqual(db.execute("SELECT count(*) FROM entries WHERE state='COMPLETED'").fetchone()[0],count+1)
        if count:
            self.assertTrue(any(r["saved"]==30 and r["resumed"] is None for r in states))
            self.assertNotEqual(task["attempts"][1]["request"],self.ids[0])

    def test_console_and_same_port_reopen(self):
        import dashboard_client as client
        from http.client import HTTPConnection
        req=p.ident()
        def local(conn,method,path,body,headers):
            self.assertEqual(headers["Origin"],"http://127.0.0.1:8767")
            headers["Origin"]=self.server.origin
            return original(conn,method,path,body,headers)
        original=HTTPConnection.request
        with patch.object(client.p,"guard",return_value=self.c),patch.object(sys.stdin,"isatty",return_value=True), \
                patch.object(client,"HTTPConnection",side_effect=lambda host,port,timeout:
                    HTTPConnection(host,self.server.server_port,timeout=timeout)), \
                patch.object(HTTPConnection,"request",local),patch.object(client,"getpass",return_value=self.pw["bravo"]), \
                patch("builtins.print"):
            client.main([p.FLAG,"inputs","bravo"])
            client.main([p.FLAG,"enqueue","bravo","lead.tpr","exploration","request",req])
            client.main([p.FLAG,"inspect","bravo"])
            with self.q.accounts.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM ordinary_admission").fetchone()[0],0)
        port=self.server.server_port
        with self.assertRaises(OSError):
            b.LocalServer(self.q,port)
        self.server.shutdown()
        self.server.server_close()
        with b.LocalServer(d.Board(self.c),port) as reopened:
            threading.Thread(target=reopened.serve_forever,args=(.03,),daemon=True).start()
            try:
                self.assertEqual(self.api("tasks",self.b)["tasks"][0]["request_id"],req)
                self.assertEqual(self.api("inputs",self.b)["window"],"ARMED")
            finally:
                reopened.shutdown()

    def test_headless_waits_for_live_window_once(self):
        import dashboard_client as client
        self.accept(self.b,self.body(self.b,"exploration"))
        trial=d.DynamicTrial(self.c,self.uids,self.report,self.admin)
        req=p.ident()
        sent=[]
        def on_poll(_):
            with trial.acc.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM ordinary_admission").fetchone()[0],0)
                db.execute("UPDATE window SET stage='ACCEPTING'")
        def route(name,fields=None,token=None):
            if name=="tasks" and fields:
                sent.append(fields["request_id"])
            return self.api(name,token,fields)
        with patch.object(client.p,"guard",return_value=self.c),patch.object(sys.stdin,"isatty",return_value=True), \
                patch.object(client,"api",side_effect=route),patch.object(client.time,"sleep",side_effect=on_poll), \
                patch.object(client,"getpass",return_value=self.pw["alpha"]),patch("builtins.print"):
            client.main([p.FLAG,"await-normal","alpha","quick.tpr","normal","later",req])
        self.assertEqual(sent,[req])
        with trial.acc.transaction() as db:
            self.assertEqual(db.execute("SELECT request FROM ordinary_admission").fetchone()[0],req)

    def test_natural(self):
        self.scenario(0)

    def test_single_arrival(self):
        self.scenario(1)

    def test_live_fifo_both_members(self):
        self.scenario(d.LIMIT)

    def test_missing_checkpoint(self):
        self.scenario(1,"missing")

    def test_bad_normal_result(self):
        self.scenario(1,"frame")

    def test_lost_dispatch(self):
        self.scenario(1,"lost")

    def test_revoked_before_signal(self):
        self.scenario(1,"revoke")

    def test_binding_and_request(self):
        self.api("tasks",self.a,self.body(self.a,"exploration"),401)
        self.api("tasks",self.b,self.body(self.a,"exploration"),401)
        body=self.body(self.b,"exploration")
        self.api("tasks",self.b,dict(body,uid=0),400)
        self.accept(self.b,body)
        self.api("tasks",self.b,dict(body,label="changed"),409)
        with self.assertRaises(ValueError):
            d.DynamicTrial(self.c,dict(self.uids,b=self.uids["a"]),self.report,self.admin)


if __name__=="__main__":
    unittest.main()
