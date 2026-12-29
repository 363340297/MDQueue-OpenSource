from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import TestCase
import json
import secrets
import uuid
from mdqueue_core.service import DemoService
from mdqueue_core.web import LocalServer
from mdqueue_core.local_demo import step


class WebTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp=TemporaryDirectory()
        cls.service=DemoService(Path(cls.temp.name))
        phrase=secrets.token_urlsafe(24)
        cls.service.accounts.bootstrap("demo_admin",phrase)
        cls.phrase=phrase
        cls.server=LocalServer(cls.service,port=0)
        cls.worker=Thread(target=cls.server.serve_forever,daemon=True)
        cls.worker.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.worker.join(timeout=5)
        cls.server.server_close()
        cls.temp.cleanup()

    def request(self,method,path,data=None,bearer=None,headers=None,raw=None):
        actual={"Host":self.server.authority}
        if method=="POST":
            actual.update({"Origin":self.server.origin,"Content-Type":"application/json"})
        if bearer: actual["Authorization"]="Bearer "+bearer
        if headers:actual.update(headers)
        body=raw if raw is not None else json.dumps(data).encode() if data is not None else None
        conn=HTTPConnection("127.0.0.1",self.server.server_port,timeout=5)
        try:
            conn.request(method,path,body=body,headers=actual)
            response=conn.getresponse()
            raw=response.read()
            value=json.loads(raw) if "application/json" in response.getheader("Content-Type","") else raw
            return response.status,value,dict(response.getheaders())
        finally:
            conn.close()

    def login(self,name,phrase):
        code,value,_=self.request("POST","/api/login",{"name":name,"passphrase":phrase})
        self.assertEqual(code,200)
        return value["bearer"]

    def create_member(self):
        admin=self.login("demo_admin",self.phrase)
        name="demo_"+uuid.uuid4().hex[:12]
        phrase=secrets.token_urlsafe(24)
        code,data,_=self.request("POST","/api/members",{"name":name,"passphrase":phrase},admin)
        self.assertEqual(code,201)
        return admin,self.login(name,phrase),data

    def test_static_and_headers(self):
        for route in ("/","/app.js","/style.css"):
            code,body,h=self.request("GET",route)
            self.assertEqual(code,200)
            self.assertIn("no-store",h["Cache-Control"])
            self.assertIn("frame-ancestors 'none'",h["Content-Security-Policy"])
            self.assertNotIn("Access-Control-Allow-Origin",h)
            self.assertGreater(len(body),100)
        self.assertEqual(self.request("GET","/../accounts.sqlite3")[0],404)

    def test_host_and_cross_origin(self):
        self.assertEqual(self.request("GET","/",headers={"Host":"example.invalid"})[0],403)
        self.assertEqual(self.request("POST","/api/login",{},headers={"Origin":"https://example.invalid"})[0],403)
        self.assertEqual(self.request("POST","/api/login",{},headers={"Sec-Fetch-Site":"cross-site"})[0],403)
        self.assertEqual(self.request("POST","/api/login",{},headers={"Origin":"null"})[0],403)
        self.assertEqual(self.request("OPTIONS","/api/login")[0],405)

    def test_invalid_body_and_field_limits(self):
        for raw in (b"not json",b"[]",b'{"name":"a","name":"b"}'):
            self.assertEqual(self.request("POST","/api/login",raw=raw)[0],400)
        self.assertEqual(self.request("POST","/api/login",raw=b" "*9000)[0],413)
        self.assertEqual(self.request("POST","/api/login",{},headers={"Content-Type":"text/plain"})[0],415)
        self.assertEqual(self.request("POST","/api/login",{"name":"demo_admin","passphrase":self.phrase,"role":"admin"})[0],400)

    def test_auth_and_logout(self):
        self.assertEqual(self.request("GET","/api/tasks")[0],401)
        bearer=self.login("demo_admin",self.phrase)
        self.assertEqual(self.request("GET","/api/me",bearer=bearer)[1]["role"],"admin")
        self.assertEqual(self.request("POST","/api/logout",{},bearer)[0],200)
        self.assertEqual(self.request("GET","/api/me",bearer=bearer)[0],401)

    def test_real_http_multiuser_idempotent_isolation(self):
        admin,member,_=self.create_member()
        rid=str(uuid.uuid4())
        body={"request_id":rid,"label":"synthetic study","steps":100,"priority":"normal"}
        first=self.request("POST","/api/tasks",body,member)
        self.assertEqual(first[0],200)
        self.assertEqual(self.request("POST","/api/tasks",body,member)[1],first[1])
        self.assertEqual(self.request("POST","/api/tasks",{**body,"steps":101},member)[0],409)
        self.assertEqual(self.request("POST","/api/reconcile",{"request_id":rid},admin)[0],401)
        self.assertNotIn(rid,{r["request_id"] for r in self.request("GET","/api/tasks",bearer=admin)[1]["tasks"]})
        self.assertEqual(self.request("POST","/api/tasks",{**body,"owner":"other"},member)[0],400)
        self.assertEqual(self.request("POST","/api/step",{},member)[0],404)
        self.assertEqual(self.request("POST","/api/members",{"name":"demo_extra","passphrase":secrets.token_urlsafe(24)},member)[0],401)

    def test_member_disable_revokes(self):
        admin,member,data=self.create_member()
        self.assertEqual(self.request("POST","/api/members/disable",{"user_id":data["user_id"]},member)[0],401)
        self.assertEqual(self.request("POST","/api/members/disable",{"user_id":data["user_id"]},admin)[0],200)
        self.assertEqual(self.request("GET","/api/tasks",bearer=member)[0],401)

    def test_trusted_local_step_not_web_accessible(self):
        # Independent state so other test order never changes arbitration.
        with TemporaryDirectory() as tmp:
            service=DemoService(Path(tmp))
            phrase=secrets.token_urlsafe(24)
            service.accounts.bootstrap("demo_admin",phrase)
            bearer=service.accounts.login("demo_admin",phrase).bearer
            from mdqueue_core.service import DemoTask
            request=str(uuid.uuid4())
            service.submit(bearer,request,DemoTask("synthetic",10,"normal"))
            self.assertEqual(step(service)["action"],"start")
            for _ in range(10):step(service)
            self.assertEqual(service.get(bearer,request)["execution_state"],"COMPLETED")
            self.assertEqual(step(service)["action"],"idle")
