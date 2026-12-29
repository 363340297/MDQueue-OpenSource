from datetime import datetime,timezone
from hashlib import sha256
from unittest import TestCase
import uuid
from mdqueue_core.observations import JobBinding,StageEstimates,job_view,resource_summary

def stamp(t):return datetime.fromtimestamp(t,timezone.utc).isoformat()

class RuntimeTests(TestCase):
    def setUp(self):
        self.now=1_800_000_000
        self.owner=uuid.uuid4().hex
        self.binding=JobBinding(self.owner,"demo_cluster",1001,"42",1,sha256(b"synthetic").hexdigest())
        self.estimates=StageEstimates()
        self.run={"uid":1001,"native_id":"42","epoch":1,"in_slurm":True,
                  "workdir_digest":self.binding.workdir_digest,"pid":123,"birth":"1000",
                  "stage_id":"stage_a","stage":"md","state":"running","readable":True,
                  "resumed":True,"modified_at":stamp(self.now),
                  "progress":{"initial_step":0,"target_step":1000,"step":100,"dt_ps":.002,
                              "percent":99,"time_ps":.2},
                  "unwanted_title":"synthetic hidden detail","unwanted_path":"synthetic path"}

    def frame(self,*runs,**fields):
        return {"schema":1,"cluster":"demo_cluster","collector_uid":1001,
                "observed_at":stamp(self.now),"runs":list(runs),**fields}

    def view(self,frame,now=None,owner=None):
        return job_view(self.binding,owner or self.owner,frame,self.estimates,now or self.now)

    def test_exact_owner_binding_and_minimal_output(self):
        r=self.view(self.frame(self.run))
        self.assertEqual(r["observation"],"MATCHED")
        self.assertEqual(r["progress"]["percent"],10)
        self.assertNotIn("pid",r);self.assertNotIn("workdir_digest",r)
        self.assertNotIn("synthetic hidden",str(r))
        with self.assertRaises(PermissionError):
            self.view(self.frame(self.run),owner=uuid.uuid4().hex)

    def test_mismatches_and_ambiguous_never_fallback(self):
        for field,value in (("uid",1002),("native_id","43"),("epoch",2),
                            ("workdir_digest","a"*64),("in_slurm",False)):
            r=self.view(self.frame({**self.run,field:value}))
            self.assertEqual(r["observation"],"UNMATCHED")
            self.assertIsNone(r["progress"])
        self.assertEqual(self.view(self.frame(self.run,self.run))["observation"],"AMBIGUOUS")
        self.assertEqual(self.view(self.frame(self.run,collector_uid=1002))["observation"],"UNAVAILABLE")

    def test_stale_frame_retains_no_misattributed_data(self):
        self.assertEqual(self.view(self.frame(self.run),now=self.now+301)["observation"],"UNAVAILABLE")
        r=self.view(self.frame({**self.run,"modified_at":stamp(self.now-400)}))
        self.assertTrue(r["progress_stale"])
        self.assertEqual(r["eta"]["reason"],"LOG_STALE")

    def test_observed_eta_resumed_two_samples_stage_isolated(self):
        a=self.view(self.frame(self.run))
        self.assertEqual(a["eta"]["status"],"WARMING_UP")
        self.now+=100
        b={**self.run,"modified_at":stamp(self.now),"progress":{**self.run["progress"],"step":300}}
        result=self.view(self.frame(b))
        self.assertEqual(result["eta"]["remaining_seconds"],350)
        self.assertEqual(result["eta"]["scope"],"current_stage")
        self.assertEqual(self.view(self.frame({**b,"stage_id":"stage_b"}))["eta"]["status"],"WARMING_UP")
        self.assertEqual(self.view(self.frame({**b,"birth":"2000"}))["eta"]["status"],"WARMING_UP")

    def test_target_waits_for_exit_and_paused_log_not_estimated(self):
        target={**self.run,"progress":{**self.run["progress"],"step":1000},
                "native_finish_at":stamp(self.now+100)}
        self.assertEqual(self.view(self.frame(target))["eta"]["reason"],"TARGET_OBSERVED_AWAIT_EXIT")
        self.assertEqual(self.view(self.frame({**self.run,"state":"paused"}))["eta"]["status"],"UNAVAILABLE")

    def test_clock_inconsistent_and_readability(self):
        for step in (True,100.5,1001):
            r=self.view(self.frame({**self.run,"progress":{**self.run["progress"],"step":step}}))
            self.assertFalse(r["progress"]["clock_valid"])
            self.assertIsNone(r["progress"]["percent"])
        self.assertIsNone(self.view(self.frame({**self.run,"readable":False}))["progress"])

    def test_native_and_since_start_stage_estimates(self):
        r=self.view(self.frame({**self.run,"native_finish_at":stamp(self.now+120)}))
        self.assertEqual(r["eta"]["source"],"gromacs_native")
        self.assertEqual(r["eta"]["remaining_seconds"],120)
        r=self.view(self.frame({**self.run,"resumed":False,"started_at":stamp(self.now-100)}))
        self.assertEqual(r["eta"]["source"],"since_start_average")

    def test_malformed_oversized_frames(self):
        r=self.view(self.frame({**self.run,"stage":[],"progress":{**self.run["progress"],"dt_ps":10**500}}))
        self.assertFalse(r["progress"]["clock_valid"])
        self.assertEqual(self.view(self.frame(self.run,schema=True))["observation"],"UNAVAILABLE")
        self.assertEqual(self.view(self.frame(*([self.run]*129)))["observation"],"UNAVAILABLE")

    def test_resource_sanitization(self):
        frame={"cluster":"demo_cluster","observed_at":stamp(self.now),"cpu_percent":50,
               "gpu_percent":101,"memory_used_bytes":200,"memory_total_bytes":100,
               "disk_used_bytes":100,"disk_total_bytes":200,"processes":["synthetic private"]}
        r=resource_summary(frame,"demo_cluster",self.now)
        self.assertEqual(r["cpu_percent"],50);self.assertIsNone(r["gpu_percent"])
        self.assertIsNone(r["memory"]);self.assertEqual(r["disk"]["used_bytes"],100)
        self.assertNotIn("processes",r)
        self.assertEqual(resource_summary(frame,"different",self.now)["status"],"UNAVAILABLE")
