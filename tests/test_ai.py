"""No network outside loopback, no MCP dependency, no simulation launch."""
import json
import os
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import TestCase,skipUnless
from unittest.mock import patch
from uuid import uuid4

from mdqueue_core.accounts import AccessDenied
from mdqueue_core.ai_cli import operator,load,save
from mdqueue_core.ai_gateway import grant,invoke
from mdqueue_core.ledger import RequestConflict
from mdqueue_core.web import LocalServer
import test_intake as fixture


@skipUnless(os.environ.get("MDQ_NATIVE_FIXTURE") and os.getuid()!=0,"Opt-in private synthetic TPR")
class API(TestCase):
    setUp=fixture.IntakeTest.setUp

    def test_scope_lifetime_and_rate(self):
        item=grant(self.q,self.session,"read",2)
        args=dict(request_id=str(uuid4()),label="ok",input_id=self.key,priority="normal")
        secret=item["secret"]
        with self.assertRaises(AccessDenied):
            self.q.accounts.principal(secret)
        with self.assertRaises(AccessDenied):
            invoke(self.q,secret,"submit_task",args)
        with self.assertRaises(ValueError):
            invoke(self.q,secret,"inspect_input",dict(input_id=self.key,uid=0))
        for _ in range(58):
            self.assertEqual(invoke(self.q,secret,"get_queue_status",{})["data"]["total"],0)
        with self.assertRaises(RequestConflict):
            invoke(self.q,secret,"list_tasks",{})
        self.q.accounts.now=lambda:item["expires"]
        with self.assertRaises(AccessDenied):
            invoke(self.q,secret,"list_tasks",{})

    def test_operator_cli_default_revocation_private_file(self):
        with TemporaryDirectory() as tmp:
            path=Path(tmp).resolve()/"grant.json"
            with patch("sys.stdin.isatty",return_value=True),patch("mdqueue_core.ai_cli.getpass",return_value=self.secret),patch("builtins.print"):
                operator(self.q,["grant","member",str(path)])
                item=load(path)
                self.assertEqual(item["scope"],"read")
                with self.assertRaises(FileExistsError):
                    save(path,{})
                self.assertEqual(invoke(self.q,item["secret"],"list_tasks",{})["data"]["tasks"],[])
                operator(self.q,["revoke","member",item["id"]])
                with self.assertRaises(AccessDenied):
                    invoke(self.q,item["secret"],"list_tasks",{})
                path.chmod(0o644)
                with self.assertRaises(ValueError):
                    load(path)

    def test_original_queue_precedence_and_quota(self):
        secret=grant(self.q,self.session,"submit",10)["secret"]
        args=dict(label="small",input_id=self.key,priority="exploration")
        ids=[str(uuid4()) for _ in range(9)]
        for i,rid in enumerate(ids[:8]):
            if i:
                args["priority"]="normal"
            invoke(self.q,secret,"submit_task",dict(args,request_id=rid))
        with self.assertRaises(RequestConflict):
            invoke(self.q,secret,"submit_task",dict(args,request_id=ids[-1]))
        invoke(self.q,secret,"submit_task",dict(args,request_id=ids[1]))
        self.assertEqual(len(self.q.list_tasks(self.session)),8)
        self.assertEqual(fixture.take(self.q)["request"],ids[1])

    def test_off_by_default_and_cross_route(self):
        token=grant(self.q,self.session,"read",2)["secret"]
        for enabled in (False,True):
            with LocalServer(self.q,0,ai=enabled) as server:
                t=Thread(target=server.serve_forever,args=(.02,),daemon=True)
                t.start()
                try:
                    for path,method,body,expected in (
                        ("/api/ai/v1","POST",dict(tool="list_tasks",arguments={}),200 if enabled else 401),
                        ("/api/tasks","GET",None,401),
                        ("/api/tasks","POST",dict(input_id=self.key,label="x",priority="normal",request_id=str(uuid4())),401)):
                        client=HTTPConnection("127.0.0.1",server.server_port,timeout=5)
                        try:
                            client.request(method,path,json.dumps(body) if body else None,
                                {"Authorization":"Bearer "+token,"Origin":server.origin,"Content-Type":"application/json"})
                            reply=client.getresponse()
                            self.assertEqual(reply.status,expected)
                            self.assertNotIn(token.encode(),reply.read())
                        finally:
                            client.close()
                finally:
                    server.shutdown()
                    t.join()
        self.assertFalse(self.q.list_tasks(self.session))
