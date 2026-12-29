from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import secrets
import uuid

from mdqueue_core.accounts import Accounts, AccessDenied, SESSION_SECONDS, LOGIN_WINDOW
from mdqueue_core.ledger import RequestConflict
from mdqueue_core.service import DemoService, DemoTask


class AccountServiceTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp=TemporaryDirectory()
        cls.root=Path(cls.temp.name)
        cls.clock=[1_800_000_000]
        cls.service=DemoService(cls.root,now=lambda:cls.clock[0])
        cls.accounts=cls.service.accounts
        cls.admin_phrase=secrets.token_urlsafe(24)
        cls.member_phrase=secrets.token_urlsafe(24)
        cls.admin=cls.accounts.bootstrap("demo_admin",cls.admin_phrase)
        cls.admin_session=cls.accounts.login("demo_admin",cls.admin_phrase).bearer
        cls.one=cls.accounts.create_member(cls.admin_session,"demo_one",cls.member_phrase)
        cls.two=cls.accounts.create_member(cls.admin_session,"demo_two",cls.member_phrase)
        cls.first=cls.accounts.login("demo_one",cls.member_phrase).bearer
        cls.second=cls.accounts.login("demo_two",cls.member_phrase).bearer

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_bootstrap_once_no_defaults_and_member_not_admin(self):
        with self.assertRaises(AccessDenied):
            self.accounts.bootstrap("another",secrets.token_urlsafe(24))
        with self.assertRaises(AccessDenied):
            self.accounts.create_member(self.first,"another",secrets.token_urlsafe(24))
        with self.assertRaises(AccessDenied):
            self.accounts.login("missing",secrets.token_urlsafe(24))

    def test_bootstrap_concurrency(self):
        with TemporaryDirectory() as tmp:
            accounts=Accounts(Path(tmp))
            def attempt(i):
                try:
                    accounts.bootstrap("demo_init"+str(i),secrets.token_urlsafe(24))
                    return True
                except AccessDenied:
                    return False
            with ThreadPoolExecutor(max_workers=4) as pool:
                self.assertEqual(sum(pool.map(attempt,range(4))),1)

    def test_salted_verifiers_and_session_not_plaintext(self):
        with self.accounts.transaction() as db:
            rows=db.execute("SELECT salt,verifier FROM users WHERE role='member'").fetchall()
            self.assertNotEqual(rows[0][0],rows[1][0])
            self.assertNotEqual(rows[0][1],rows[1][1])
            digests=[r[0] for r in db.execute("SELECT digest FROM sessions")]
            self.assertNotIn(self.first.encode(),digests)
        self.assertNotIn(self.first,repr(self.accounts.login("demo_one",self.member_phrase)))

    def test_logout_revokes_and_restart_retains_valid_session(self):
        new=self.accounts.login("demo_one",self.member_phrase).bearer
        reopened=Accounts(self.root,now=lambda:self.clock[0])
        self.assertEqual(reopened.principal(new),self.one)
        reopened.logout(new)
        with self.assertRaises(AccessDenied):
            self.accounts.principal(new)

    def test_expired_session(self):
        with TemporaryDirectory() as tmp:
            counter=[1_800_000_000]
            accounts=Accounts(Path(tmp),now=lambda:counter[0])
            phrase=secrets.token_urlsafe(24)
            accounts.bootstrap("demo_owner",phrase)
            session=accounts.login("demo_owner",phrase)
            counter[0]+=SESSION_SECONDS
            with self.assertRaises(AccessDenied):
                accounts.principal(session.bearer)

    def test_rate_limit_and_disable_revocation(self):
        phrase=secrets.token_urlsafe(24)
        who=self.accounts.create_member(self.admin_session,"demo_limit",phrase)
        for _ in range(5):
            with self.assertRaises(AccessDenied):
                self.accounts.login("demo_limit",secrets.token_urlsafe(24))
        with self.assertRaises(AccessDenied):
            self.accounts.login("demo_limit",phrase)
        # Advance only a separate Accounts clock, not the shared class clock.
        later=Accounts(self.root,now=lambda:self.clock[0]+LOGIN_WINDOW+1)
        session=later.login("demo_limit",phrase)
        later.disable_member(self.admin_session,who.user_id)
        with self.assertRaises(AccessDenied):
            later.principal(session.bearer)
        with self.assertRaises(AccessDenied):
            self.accounts.disable_member(self.admin_session,self.admin.user_id)

    def test_cross_account_task_isolation_even_admin(self):
        rid=str(uuid.uuid4())
        task=DemoTask("synthetic study",1000,"exploration")
        result=self.service.submit(self.first,rid,task)
        self.assertEqual(result["submission_state"],"SUBMITTED")
        for bearer in (self.second,self.admin_session,secrets.token_urlsafe(32)):
            for action in (self.service.get,self.service.reconcile):
                with self.assertRaises(AccessDenied):
                    action(bearer,rid)
        other=self.service.submit(self.second,rid,task)
        self.assertNotEqual(result["synthetic_job_id"],other["synthetic_job_id"])
        self.assertEqual(self.service.get(self.first,rid),result)
        self.assertEqual(self.service.get(self.second,rid),other)

    def test_concurrent_idempotency(self):
        rid=str(uuid.uuid4())
        task=DemoTask("repeated request",600,"normal")
        with ThreadPoolExecutor(max_workers=6) as pool:
            results=list(pool.map(lambda _:self.service.submit(self.first,rid,task),range(12)))
        fixed=self.service.get(self.first,rid)
        self.assertEqual(fixed["submission_state"],"SUBMITTED")
        self.assertTrue(all(r["synthetic_job_id"] in (None,fixed["synthetic_job_id"]) for r in results))
        self.assertEqual(self.service.submit(self.first,rid,task),fixed)
        with self.assertRaises(RequestConflict):
            self.service.submit(self.first,rid,DemoTask("different workload",600,"normal"))

    def test_listing_and_unauthenticated_submit(self):
        rid=str(uuid.uuid4())
        with self.assertRaises(AccessDenied):
            self.service.submit(secrets.token_urlsafe(32),rid,DemoTask("offline",1,"normal"))
        self.service.submit(self.first,rid,DemoTask("offline",1,"normal"))
        self.assertIn(rid,{r["request_id"] for r in self.service.list_tasks(self.first)})
        self.assertNotIn(rid,{r["request_id"] for r in self.service.list_tasks(self.second)})
        self.assertNotIn(rid,{r["request_id"] for r in self.service.list_tasks(self.admin_session)})

    def test_persistence_no_execution_and_invalid_workload(self):
        rid=str(uuid.uuid4())
        task=DemoTask("another scenario",200,"normal")
        result=self.service.submit(self.first,rid,task)
        reopened=DemoService(self.root,now=lambda:self.clock[0])
        self.assertEqual(reopened.get(self.first,rid),result)
        self.assertEqual(reopened.reconcile(self.first,rid),result)
        with self.assertRaises(ValueError):
            self.service.submit(self.first,str(uuid.uuid4()),DemoTask("../outside",1,"normal"))
