from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256,md5
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import os
import time
import uuid

from mdqueue_core.checkpoint import (InputRead,OutputRecord,CheckpointRead,PauseIntent,ExitEvidence,
                                     EvidenceRegistry,EvidenceError,check_pause)
from mdqueue_core.observations import JobBinding


class CheckpointTests(TestCase):
    def setUp(self):
        if os.getuid()==0:self.skipTest("Requires unprivileged test worker")
        self.temp=TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        self.work=self.root/"work";self.work.mkdir(mode=0o700)
        self.input=b"synthetic complete input"
        self.cpt=b"synthetic complete checkpoint"
        self.log=b"synthetic output record"
        (self.work/"run.tpr").write_bytes(self.input)
        requested=time.time_ns()-2_000_000_000
        (self.work/"run.cpt").write_bytes(self.cpt)
        (self.work/"run.log").write_bytes(self.log+b"extra output after checkpoint")
        self.binding=JobBinding(uuid.uuid4().hex,"demo_cluster",max(1,os.getuid()),"42",1,
                                sha256(str(self.work).encode()).hexdigest())
        self.intent=PauseIntent(self.binding,str(uuid.uuid4()),42,"1234",requested,
                                sha256(self.input).hexdigest(),sha256(b"older").hexdigest(),
                                ("run.log",),"run")
        self.exit=ExitEvidence(self.binding,self.intent.action_id,42,"1234",time.time_ns()+1_000_000_000,
                               True,True,True,True,False,1,"gromacs-2026.3")
        self.record=OutputRecord("run.log",len(self.log),len(self.log),md5(self.log,usedforsecurity=False).hexdigest())

    def reader(self,kind,fd):
        content=os.read(fd,1024)
        if kind=="tpr":
            return InputRead(content==self.input,0,1000)
        return CheckpointRead(content==self.cpt,400,(self.record,))

    def check(self,intent=None,exit_evidence=None,reader=None):
        return check_pause(self.work,intent or self.intent,exit_evidence or self.exit,reader or self.reader)

    def test_complete_fixture_window_and_target(self):
        proof=self.check()
        self.assertEqual((proof.step,proof.target_step),(400,1000))
        self.assertEqual(proof.checkpoint_sha256,sha256(self.cpt).hexdigest())

    def test_modified_input_corrupt_cpt_and_incomplete_reader(self):
        (self.work/"run.tpr").write_bytes(b"changed")
        with self.assertRaises(EvidenceError):self.check()
        (self.work/"run.tpr").write_bytes(self.input)
        (self.work/"run.cpt").write_bytes(b"corrupt")
        with self.assertRaises(EvidenceError):self.check()
        (self.work/"run.cpt").write_bytes(self.cpt)
        def reader(kind,fd):
            result=self.reader(kind,fd)
            return replace(result,complete=False)
        with self.assertRaises(EvidenceError):self.check(reader=reader)

    def test_modified_output_and_short_file(self):
        (self.work/"run.log").write_bytes(b"x"*len(self.log))
        with self.assertRaises(EvidenceError):self.check()
        (self.work/"run.log").write_bytes(self.log[:5])
        with self.assertRaises(EvidenceError):self.check()

    def test_old_checkpoint_fails_even_with_fresh_timestamp(self):
        with self.assertRaises(EvidenceError):
            self.check(intent=replace(self.intent,previous_checkpoint_sha256=sha256(self.cpt).hexdigest()))
        old=self.intent.requested_ns-1_000_000_000
        os.utime(self.work/"run.cpt",ns=(old,old))
        with self.assertRaises(EvidenceError):self.check()

    def test_missing_primary_does_not_resume_from_previous(self):
        (self.work/"run.cpt").rename(self.work/"run_prev.cpt")
        with self.assertRaises(EvidenceError):self.check()

    def test_no_control_intent_stale_epoch_or_fatal_exit(self):
        for change in ({"process_absent":False},{"scheduler_terminal":False},
                       {"controlled_stop":False},{"fresh_segment_footer":False},
                       {"fatal_diagnostic":True},{"exit_code":2},{"birth":"999"},
                       {"action_id":str(uuid.uuid4())},
                       {"binding":replace(self.binding,epoch=2)}):
            with self.assertRaises(EvidenceError):self.check(exit_evidence=replace(self.exit,**change))

    def test_target_reached_not_pause(self):
        def r(kind,fd):
            base=self.reader(kind,fd)
            return replace(base,step=1000) if kind=="cpt" else base
        with self.assertRaises(EvidenceError):self.check(reader=r)

    def test_symlink_or_unsafe_output_names(self):
        log=self.work/"run.log";log.rename(self.work/"other.log")
        log.symlink_to(self.work/"other.log")
        with self.assertRaises(EvidenceError):self.check()
        with self.assertRaises(EvidenceError):
            self.check(intent=replace(self.intent,output_names=("run.log","../foreign")))

    def test_receipt_persisted_restart_and_epoch_reuse(self):
        registry=EvidenceRegistry(self.root/"registry")
        registry.consume(self.work,self.intent,self.exit,self.reader)
        reopened=EvidenceRegistry(self.root/"registry")
        with self.assertRaises(EvidenceError):
            reopened.consume(self.work,self.intent,self.exit,self.reader)
        replacement=str(uuid.uuid4())
        with self.assertRaises(EvidenceError):
            reopened.consume(self.work,replace(self.intent,action_id=replacement),
                             replace(self.exit,action_id=replacement),self.reader)

    def test_concurrent_consume_only_once(self):
        registry=EvidenceRegistry(self.root/"state")
        def attempt(_):
            try:
                registry.consume(self.work,self.intent,self.exit,self.reader)
                return True
            except EvidenceError:return False
        with ThreadPoolExecutor(max_workers=6) as pool:
            self.assertEqual(sum(pool.map(attempt,range(12))),1)

    def test_output_window_uses_byte_offset_not_file_tail(self):
        data=b"A"*(1024*1024+50)
        offset=len(data)
        (self.work/"run.log").write_bytes(data+b"appended after cpt")
        original=self.record
        self.record=replace(original,offset=offset,checksum_bytes=1024*1024,
                            checksum_md5=md5(data[-1024*1024:],usedforsecurity=False).hexdigest())
        self.assertEqual(self.check().step,400)
        with (self.work/"run.log").open("r+b") as f:
            f.seek(offset-5);f.write(b"wrong")
        with self.assertRaises(EvidenceError):self.check()

    def test_uid_mismatch_refused_even_when_other_evidence_matches(self):
        other=replace(self.binding,uid=self.binding.uid+1)
        with self.assertRaises(EvidenceError):
            self.check(intent=replace(self.intent,binding=other),exit_evidence=replace(self.exit,binding=other))

    def test_reader_change_during_read(self):
        def r(kind,fd):
            result=self.reader(kind,fd)
            if kind=="cpt":(self.work/"run.cpt").write_bytes(b"another checkpoint")
            return result
        with self.assertRaises(EvidenceError):self.check(reader=r)
