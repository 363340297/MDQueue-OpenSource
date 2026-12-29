"""Actual loopback admission and SQLite, simulated peers, scheduler and science."""
from contextlib import ExitStack
from dataclasses import asdict
from http.client import HTTPConnection
from pathlib import Path
import json
import os
import secrets
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bridge as b
import pilot as p
from mdqueue_core.slot_probe import instant
from mdqueue_core.transport import COMMANDS


def config(root):
    for role, sub in (("ctl","state"), ("a","work"), ("b","work")):
        (root/role/sub).mkdir(mode=0o700, parents=True)
        (root/role).chmod(0o700)
    return dict(root=str(root), users={"ctl":os.getuid(),"a":os.getuid()+1,"b":os.getuid()+2},
                boot=p.ident(), image="b"*64, pin="f"*64, run=p.ident(), case="normal", dashboard=True)


def frame():
    rows = [f"{i:5}AR      AR{i:5}" + "   0.100"*6 for i in range(1,65)]
    return "Argon\n64\n" + "\n".join(rows) + "\n3.2 3.2 3.2\n"


@unittest.skipIf(os.getuid()==0, "Unprivileged test process only")
class Integration(unittest.TestCase):
    def setUp(self):
        self.stack=ExitStack()
        self.addCleanup(self.stack.close)
        self.root=Path(self.stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        self.c=config(self.root)
        folder=self.root/"bin"
        folder.mkdir(mode=0o700)
        for cmd in COMMANDS:
            path=folder/cmd
            path.write_text("#!"+sys.executable+"\nraise SystemExit(90)\n")
            path.chmod(0o500)
        self.stack.enter_context(patch.object(p,"BIN",folder))
        self.stack.enter_context(patch("mdqueue_core.accounts.ITERATIONS", 1000))
        self.q=b.Dashboard(self.c,new=True)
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
        self.api("tasks",self.a,self.body("explore"),400)
        self.q.assign(self.admin,["alpha","bravo"])
        self.ids=[]
        self.uids={k:self.c["users"][k] for k in ("a","b")}
        self.stack.enter_context(patch.object(p,"peer_uid",side_effect=lambda uid:uid))
        self.report=self.stack.enter_context((self.root/"test-events").open("x"))

    def body(self,kind):
        return dict(request_id=p.ident(),label="排队测试",sample=kind)

    def login(self,name):
        return self.api("login",None,dict(name=name,passphrase=self.pw[name]))["bearer"]

    def api(self,path,token=None,data=None,status=200):
        client=HTTPConnection("127.0.0.1",self.server.server_port,timeout=5)
        headers={"Origin":self.server.origin,"Content-Type":"application/json"}
        if token:
            headers["Authorization"]="Bearer "+token
        try:
            client.request("GET" if data is None else "POST","/api/"+path,
                           None if data is None else json.dumps(data),headers)
            response=client.getresponse()
            raw=response.read()
            self.assertEqual(response.status,status,path)
            return raw if response.getheader("Content-Type")=="application/octet-stream" else json.loads(raw)
        finally:
            client.close()

    def register(self):
        for role in "ABC":
            token=self.a if role=="A" else self.b
            body=self.body("explore" if role=="A" else "ordinary")
            self.ids.append(body["request_id"])
            self.api("preflight",token,{k:body[k] for k in ("sample","label")})
            got=self.api("tasks",token,body)
            self.assertEqual((got["receipt"],got["reason"],got["steps"]),("LOCAL","OPERATOR",None))
            self.assertEqual(self.api("tasks",token,body),got)
        self.assertEqual(self.api("tasks",self.admin)["tasks"],[])

    def trial(self):
        return b.WebTrial(self.c,self.uids,self.report,self.admin)

    def test_console_client_against_loopback_with_fixture_identity(self):
        import dashboard_client as client
        with patch.object(client.p,"guard",return_value=self.c), patch.object(
                sys.stdin,"isatty",return_value=True), patch.object(
                client,"HTTPConnection",side_effect=lambda host,port,timeout:HTTPConnection(
                    host,self.server.server_port,timeout=timeout)), patch.object(
                client,"getpass",return_value=self.pw["bravo"]), patch("builtins.print"):
            # Preserve exact Host and Origin checks on the random test port.
            original=HTTPConnection.request
            def local(conn,method,path,body,headers):
                self.assertEqual(headers["Origin"],"http://127.0.0.1:8767")
                headers["Origin"]=self.server.origin
                return original(conn,method,path,body,headers)
            with patch.object(HTTPConnection,"request",local):
                args=[p.FLAG,"register","bravo","--confirm-fixed-batch"]
                client.main(args)
                client.main([p.FLAG,"inspect","bravo"])
                with self.assertRaises(ValueError):
                    client.main(args)
        self.assertEqual(len(self.api("tasks",self.b)["tasks"]),2)

    def test_http_boundaries_and_revocation(self):
        self.assertEqual(self.api("me",self.a)["template"],"explore")
        body=self.body("ordinary")
        self.api("tasks",self.a,body,400)
        for field in ("uid","owner","path","script","binding","directory","command","priority"):
            self.api("tasks",self.b,{**body,field:"x"},400)
        for op in ("run","bind","dispatch","claim","resume","work-once"):
            self.api(op,self.admin,{},404)
        self.register()
        self.api("tasks",self.b,self.body("ordinary"),409)
        self.api("reconcile",self.b,dict(request_id=self.ids[0]),401)
        t=self.trial()
        uid=self.members[0]["user_id"]
        self.api("members/disable",self.admin,dict(user_id=uid))
        self.api("members/enable",self.admin,dict(user_id=uid))
        self.api("tasks",self.a,status=401)
        self.assertIsNone(self.api("me",self.login("alpha"))["template"])
        with self.assertRaises(ValueError):
            t.submit("A")

    def test_wrong_peer_and_lost_contact(self):
        self.register()
        with self.assertRaises(ValueError):
            b.WebTrial(self.c,dict(self.uids,a=self.uids["b"]),self.report,self.admin)
        t=self.trial()
        with patch.object(p,"send",side_effect=TimeoutError()) as send:
            with self.assertRaises(TimeoutError):
                t.submit("A")
            with self.assertRaises(ValueError):
                t.send_request("A","submit",{})
            t.event("blocked")
            q=b.Dashboard(self.c)
            task=q.reconcile(self.a,self.ids[0])
            self.assertEqual((task["receipt"],task["execution_state"],task["steps"]),
                             ("UNCERTAIN","UNKNOWN",None))
            self.assertEqual(q.submit(self.a,self.ids[0],"排队测试","explore"),task)
            with self.assertRaises((ValueError,PermissionError)):
                self.trial()
            self.assertEqual(send.call_count,1)

    def test_stale_heartbeat_keeps_observation_and_refuses_second_run(self):
        self.register()
        t=self.trial()
        t.event("dispatch_intent",role="A",request=self.ids[0],epoch=1)
        with self.q.accounts.transaction() as db:
            db.execute("UPDATE instance SET beat=0")
            db.execute("UPDATE entries SET step=50,observed=100 WHERE slot='A'")
        lost=self.api("tasks",self.a)["tasks"][0]
        self.assertEqual((lost["execution_state"],lost["steps"],lost["observed"]),("UNKNOWN",50,100))
        self.assertEqual(self.api("tasks",self.b)["tasks"][0]["execution_state"],"BLOCKED")
        with self.assertRaises(ValueError):
            self.trial()

    def test_ordinary_first_with_real_http_and_synthetic_evidence(self):
        self.register()
        t=self.trial()
        allocations={}
        submitted=[]
        messages={}
        states=[]

        def send(uid,msg):
            messages[uid]=json.loads(p.canonical(msg))

        def receive(uid):
            m=messages.pop(uid)
            role,op=m["role"],m["op"]
            self.assertEqual(uid,self.uids[p.ROLE[role]])
            if op=="prep":
                value="a"*64
            elif op=="submit":
                submitted.append(role)
                n=str(len(submitted))
                if role!="R":
                    self.assertEqual(m["claim"]["request_id"],self.ids["ABC".index(role)])
                self.assertEqual(m["binding"]["uid"],uid)
                a=p.Allocation(p.CLUSTER,p.NODE,uid,n,"mdq-"+p.uuid.uuid4().hex,"2025-01-01T00:00:0"+n)
                allocations[n]=a
                value=asdict(a)
            elif op in ("go","pause"):
                value=True
            elif op=="started":
                n=m["allocation"]["native"]
                value=dict(id=n,group=f"/slurm/job_{n}/step_batch")
            elif op=="verify":
                value=p.canonical(dict(origin=asdict(t.o),end=t.times["A"][1],
                      proof=dict(step=30,target_step=6000000,action_id=self.ids[1])))
            elif op=="result":
                value=dict(checkpoint="e"*64,start_step=30,final_step=6000000,verified_outputs=3)
            elif op=="clock":
                value=10000
            elif op=="frame":
                value=frame()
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
            states.append(self.api("tasks",self.a)["tasks"][0])
        t.event=record
        t.run()
        self.assertEqual(submitted,list("ABCR"))
        self.assertTrue(any(s["execution_state"]=="PAUSED" and s["saved"]==30 and s["resumed"] is None for s in states))
        self.assertTrue(any(s["execution_state"]=="RESUME_CHECK" and s["resumed"] is None for s in states))
        task=b.Dashboard(self.c).reconcile(self.a,self.ids[0])
        self.assertEqual([r["native"] for r in task["attempts"]],["1","4"])
        self.assertEqual((task["steps"],task["resumed"],task["execution_state"]),(6000000,30,"COMPLETED"))
        self.assertNotIn("uid",json.dumps(task))
        self.assertNotIn(str(self.root),json.dumps(task))
        self.assertEqual(self.api("result",self.a,dict(request_id=self.ids[0])),frame().encode())
        for token in (self.admin,self.b):
            self.api("result",token,dict(request_id=self.ids[0]),401)

    def test_real_local_worker_synthetic_transport_and_read_only_audit(self):
        # Real UID on this test machine only. No Slurm executable can be selected.
        who,role,req="a","A",p.ident()
        uid=os.getuid()
        self.c["users"][who]=uid
        binding=p.Binding("d"*32,"e"*32,p.CLUSTER,uid,1,True)
        p.jobdir(self.c,role).mkdir(mode=0o700)
        sent=[]
        def transport(tr,argv,data=None):
            tr._validate(argv,data)
            if argv[0]=="scontrol":
                return "ClusterName = "+p.CLUSTER
            if argv[0]=="sbatch":
                sent.append(argv[2][11:])
                return "101"
            if argv[0]=="squeue":
                return "101|"+tr.owner+"|"+sent[0]
            return ""
        with patch.object(p.BoundLocalTransport,"__call__",transport):
            worker=p.worker(self.c,role,req,binding,armed=True)
            payload=p.batch(self.c,role,req).encode()
            claim=p.Claim("c"*32,binding,req,"submit",p.digest(payload))
            first=worker.execute(claim,payload)
            self.assertEqual(first.native_id,"101")
            self.assertEqual(worker.execute(claim,payload),first)
            before=worker.journal.path.read_bytes()
            status=b.audit_worker(self.c,who,dict(role=role,request=req,binding=asdict(binding)))
            self.assertEqual(status,{"status":"MATCH_ONLY","native":"101"})
            self.assertEqual(worker.journal.path.read_bytes(),before)
            self.assertEqual(len(sent),1)


if __name__=="__main__":
    unittest.main()
