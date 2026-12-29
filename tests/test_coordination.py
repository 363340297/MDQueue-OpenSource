from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import secrets
import uuid
from mdqueue_core.accounts import AccessDenied
from mdqueue_core.service import DemoService,DemoTask
from mdqueue_core.coordination import SlotObservation as Observation,Event


def digest(value):
    return sha256(value.encode()).hexdigest()


class CoordinationTests(TestCase):
    def setUp(self):
        self.temp=TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.service=DemoService(self.root)
        accounts=self.service.accounts
        phrase=secrets.token_urlsafe(24)
        accounts.bootstrap("demo_admin",phrase)
        admin=accounts.login("demo_admin",phrase).bearer
        accounts.create_member(admin,"demo_student",phrase)
        self.explorer=admin
        self.student=accounts.login("demo_student",phrase).bearer
        self.control=self.service.coordinator

    def task(self,bearer,priority):
        rid=str(uuid.uuid4())
        result=self.service.submit(bearer,rid,DemoTask("synthetic study",100,priority))
        return rid,result["synthetic_job_id"]

    def assign(self):
        return self.control.observe_and_plan(Observation.idle())

    def active(self,decision):
        return Observation.occupied(decision.native_id,decision.epoch)

    def event(self,d,kind,steps,exited=False,checkpoint=None):
        return Event(d.native_id,d.epoch,d.version,kind,steps,exited,checkpoint)

    def test_normal_before_exploration(self):
        _,a=self.task(self.explorer,"exploration")
        _,b=self.task(self.student,"normal")
        chosen=self.assign()
        self.assertEqual(chosen.native_id,b)
        self.assertNotEqual(chosen.native_id,a)
        self.assertEqual(self.control.observe_and_plan(self.active(chosen)).action,"continue")

    def test_verified_yield_and_same_logical_resume(self):
        rid,a=self.task(self.explorer,"exploration")
        start=self.assign()
        _,b=self.task(self.student,"normal")
        ask=self.control.observe_and_plan(self.active(start))
        self.assertEqual(ask.action,"request_checkpoint")
        self.assertEqual(self.assign().action,"blocked")
        self.assertEqual(self.control.observe_and_plan(self.active(ask)).action,"waiting_for_checkpoint_and_exit")
        receipt=self.event(ask,"yield",40,True,digest("checkpoint"))
        self.assertTrue(self.control.apply(receipt))
        self.assertFalse(self.control.apply(receipt))
        self.assertEqual(self.service.get(self.explorer,rid)["execution_state"],"PAUSED")
        normal=self.assign()
        self.assertEqual(normal.native_id,b)
        self.assertTrue(self.control.apply(self.event(normal,"complete",100,True)))
        resumed=self.assign()
        self.assertEqual((resumed.action,resumed.native_id,resumed.epoch),("resume",a,2))
        self.assertFalse(self.control.apply(receipt))
        result=self.service.get(self.explorer,rid)
        self.assertEqual((result["steps"],result["epoch"]),(40,2))

    def test_no_exit_or_bad_checkpoint_blocks(self):
        self.task(self.explorer,"exploration")
        d=self.assign()
        self.task(self.student,"normal")
        ask=self.control.observe_and_plan(self.active(d))
        self.assertTrue(self.control.apply(self.event(ask,"yield",20,False,digest("checkpoint"))))
        self.assertEqual(self.assign().action,"blocked")
        self.assertEqual(self.control.observe_and_plan(self.active(ask)).action,"blocked")

    def test_incomplete_checkpoint_is_review(self):
        self.task(self.explorer,"exploration")
        d=self.assign()
        self.task(self.student,"normal")
        ask=self.control.observe_and_plan(self.active(d))
        self.assertTrue(self.control.apply(self.event(ask,"yield",20,True,None)))
        self.assertEqual(self.assign().action,"blocked")

    def test_unknown_owner_or_observation(self):
        self.task(self.explorer,"normal")
        self.assertEqual(self.control.observe_and_plan(Observation.uncertain()).action,"blocked")
        d=self.assign()
        self.assertEqual(self.control.observe_and_plan(Observation.occupied("9999",d.epoch)).action,"blocked")
        self.assertEqual(self.control.observe_and_plan(Observation.occupied(d.native_id,d.epoch+1)).action,"blocked")
        self.assertEqual(self.control.observe_and_plan(self.active(d)).action,"continue")

    def test_failure_without_exit_blocks_confirmed_failure_never_retried(self):
        rid,_=self.task(self.explorer,"normal")
        d=self.assign()
        self.assertTrue(self.control.apply(self.event(d,"failure",10,True)))
        self.assertEqual(self.service.get(self.explorer,rid)["execution_state"],"FAILED")
        self.assertEqual(self.assign().action,"idle")
        self.task(self.explorer,"normal")
        d=self.assign()
        self.assertTrue(self.control.apply(self.event(d,"failure",10,False)))
        self.assertEqual(self.assign().action,"blocked")

    def test_restart_version_and_concurrency(self):
        rid,_=self.task(self.explorer,"exploration")
        self.task(self.student,"exploration")
        with ThreadPoolExecutor(max_workers=8) as pool:
            decisions=list(pool.map(lambda _:self.assign(),range(16)))
        started=[d for d in decisions if d.action=="start"]
        self.assertEqual(len(started),1)
        d=started[0]
        reopen=DemoService(self.root)
        controller=reopen.coordinator
        event=self.event(d,"progress",30)
        self.assertTrue(controller.apply(event))
        self.assertFalse(controller.apply(event))
        status=reopen.get(self.explorer,rid)
        self.assertEqual((status["execution_state"],status["steps"]),("RUNNING",30))
        self.assertEqual(controller.observe_and_plan(Observation.idle()).action,"blocked")
        self.assertEqual(controller.observe_and_plan(self.active(d)).action,"continue")

    def test_other_user_cannot_read_execution_state(self):
        rid,_=self.task(self.explorer,"exploration")
        self.assign()
        with self.assertRaises(AccessDenied):
            self.service.get(self.student,rid)

    def test_untracked_receipt_blocks_instead_of_guessing(self):
        self.task(self.explorer,"normal")
        principal=self.service.accounts.principal(self.explorer)
        with self.service.accounts.transaction() as db:
            db.execute("INSERT INTO simulation_receipts(owner,marker) VALUES(?,?)",
                       (principal.user_id,uuid.uuid4().hex))
        self.assertEqual(self.assign().action,"blocked")

    def test_incomplete_completion_and_stale_progress_refused(self):
        self.task(self.explorer,"normal")
        d=self.assign()
        self.assertTrue(self.control.apply(self.event(d,"progress",50)))
        self.assertFalse(self.control.apply(self.event(d,"progress",60)))
        live=self.control.observe_and_plan(self.active(d))
        self.assertFalse(self.control.apply(self.event(live,"progress",40)))
        self.assertTrue(self.control.apply(self.event(live,"complete",70,True)))
        self.assertEqual(self.assign().action,"blocked")
