import subprocess
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock
from mdqueue_core.progress import parse_progress, read_progress
from mdqueue_core.slurm import list_jobs, parse_squeue, SQUEUE

CLOCK = "nsteps = 1000\ninit-step = 100\ndt = 0.002\ntinit = 0\n"
class ProgressTests(TestCase):
    def test_observed_progress(self):
        p = parse_progress(CLOCK, "Step Time\n600 1.2\n")
        self.assertTrue(p.clock_valid); self.assertEqual(p.percent,50.0)
        self.assertEqual(p.target_step,1100)
    def test_complete_clock_not_completion(self):
        p = parse_progress(CLOCK,"Step Time\n1100 2.2\n")
        self.assertEqual(p.percent,100.0)
        self.assertNotIn("completed",p.to_dict())
    def test_bad_settings_and_partial_restart(self):
        self.assertFalse(parse_progress(CLOCK,"Step Time\n600 1.2\nnsteps = 25\n").clock_valid)
        self.assertFalse(parse_progress("nsteps = 10.5\ndt = 0.002\n","Step Time\n2 0.004").clock_valid)
        self.assertFalse(parse_progress("nsteps = 100\ndt = 0\n","Step Time\n2 0.004").clock_valid)
    def test_file_and_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/"sample.log"
            p.write_text(CLOCK+"Step Time\n600 1.2\n")
            self.assertEqual(read_progress(p).percent,50.0)
            link = Path(tmp)/"linked.log"; link.symlink_to(p)
            with self.assertRaises(ValueError): read_progress(link)
class SlurmTests(TestCase):
    def test_only_minimal_fields(self):
        fake = Mock(return_value=subprocess.CompletedProcess([],0,"23|RUNNING|05:10\n24_1|PENDING|0:00\n",""))
        self.assertEqual(len(list_jobs(fake)),2)
        fake.assert_called_once_with(list(SQUEUE),capture_output=True,text=True,check=True,timeout=10,shell=False)
        self.assertNotIn("username",parse_squeue("1|RUNNING|0:10")[0].to_dict())
    def test_error_output_does_not_escape(self):
        fake = Mock(side_effect=subprocess.CalledProcessError(1,[],stderr="untrusted"))
        with self.assertRaisesRegex(RuntimeError,"Slurm query failed"): list_jobs(fake)
    def test_invalid_rows(self):
        with self.assertRaises(ValueError): parse_squeue("junk")
