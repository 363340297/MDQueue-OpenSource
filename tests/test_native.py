"""Offline process boundaries and optional native reads of disposable fixtures."""
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import unittest
import uuid

from mdqueue_core.checkpoint import EvidenceError, ExitEvidence, PauseIntent, check_pause
from mdqueue_core.native import NativeReader, _Dump, _diagnostics, _record, _run
from mdqueue_core.observations import JobBinding


class ReaderBoundaries(unittest.TestCase):
    def setUp(self):
        if not os.getuid():
            self.skipTest("Unprivileged workers only")
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.command = self.root / "gmx"
        self.command.write_text(
            "#!" + sys.executable + "\nimport sys\n"
            "assert sys.argv[1:] == ['--version']\n"
            "print('GROMACS version: 2026.3')\nprint('Precision: mixed')\n")
        self.command.chmod(0o500)
        self.pin = hashlib.sha256(self.command.read_bytes()).hexdigest()

    def test_explicit_pin_version_directory_and_permissions(self):
        with self.assertRaises(EvidenceError):
            NativeReader(self.command, "0"*64, self.root)
        with self.assertRaises(EvidenceError):
            NativeReader(self.command, self.pin, self.root, build="2026.30")
        with self.assertRaises(EvidenceError):
            NativeReader(self.command, self.pin, self.root, build="2026.3-Homebrew")
        alt = self.root / "other"
        alt.symlink_to(self.command)
        with self.assertRaises(EvidenceError):
            NativeReader(alt, self.pin, self.root)
        self.command.chmod(0o775)
        with self.assertRaises(EvidenceError):
            NativeReader(self.command, self.pin, self.root)

    def test_only_read_only_owned_regular_descriptors(self):
        r = NativeReader(self.command, self.pin, self.root)
        f = self.root / "example"
        f.write_bytes(b"bad header")
        with f.open("rb+") as fd:
            for kind in ("tpr", "cpt", "--help"):
                with self.assertRaises(EvidenceError):
                    r(kind, fd.fileno())
        with f.open("rb") as fd:
            fd.seek(3)
            with self.assertRaises(EvidenceError):
                r("tpr", fd.fileno())
            self.assertEqual(fd.tell(), 3)
        self.assertEqual(set(self.root.iterdir()), {self.command, f})

    def test_pipe_limit_timeout_and_exit(self):
        for snippet in ("import time; time.sleep(5)", "print('x'*65536)",
                        "import sys; sys.stderr.write('x'*65536)",
                        "print('partial',end='')", "raise SystemExit(1)"):
            with self.subTest(snippet=snippet), self.assertRaises(EvidenceError):
                _run(Path(sys.executable), ("-I", "-c", snippet), self.root,
                     time.monotonic() + 0.4, 2048, lambda row: None)

    def test_parser_rejects_partial_duplicate_ambiguous_or_nonfinite(self):
        for rows in (["step = 33", "step = 34"], ["x (6):", "x[1]=1"],
                     ["v (6):", "v[0]=nan"], ["x (6):", "x[0]=1e999"],
                     ["number of output files = 1", "file_checksum_size = 4"],
                     ["file_offset_low = 90"]):
            d = _Dump("cpt", "2026.3")
            with self.assertRaises(EvidenceError):
                for row in rows:
                    d.line(row)
        with self.assertRaises(EvidenceError):
            _diagnostics("Checkpoint file corrupted/truncated\n", "cpt", "2026.3")

    def test_high_word_and_signed_low_word(self):
        r = _record(["run.xtc", "1", "-1", "1048576", "a"*32])
        self.assertEqual(r.offset, 2**33-1)
        for name, hi, lo in (("../run", "1", "0"), ("run", "-1", "0"),
                             ("run", "0", "4294967296")):
            with self.assertRaises(EvidenceError):
                _record([name, hi, lo, "1048576", "a"*32])


@unittest.skipUnless(os.environ.get("MDQ_NATIVE_FIXTURE"), "Opt-in synthetic fixture only")
class NativeFixture(unittest.TestCase):
    """Use a disposable 64-atom MD fixture. No mdrun or scheduler calls.

    Only the artifacts are real. The controller fields are placeholders.
    """
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.work = self.root / "work"
        self.work.mkdir(mode=0o700)
        self.scratch = self.root / "scratch"
        self.scratch.mkdir(mode=0o700)
        before = time.time_ns() - 2_000_000_000
        for ext in ("tpr", "cpt", "log", "xtc", "edr"):
            name = "md." + ext
            dest = self.work / name
            shutil.copyfile(Path(os.environ["MDQ_NATIVE_FIXTURE"]) / name, dest)
            dest.chmod(0o600)
        self.reader = NativeReader(os.environ["MDQ_READER_PROGRAM"], os.environ["MDQ_READER_PIN"],
                                   self.scratch, build=os.environ["MDQ_READER_BUILD"])
        b = JobBinding(uuid.uuid4().hex, "fixture", os.getuid(), "1", 1,
                       hashlib.sha256(str(self.work).encode()).hexdigest())
        self.intent = PauseIntent(b, str(uuid.uuid4()), 1, "1", before,
                                  hashlib.sha256((self.work/"md.tpr").read_bytes()).hexdigest(),
                                  None, ("md.log", "md.xtc", "md.edr"), "md")
        self.event = ExitEvidence(b, self.intent.action_id, 1, "1", time.time_ns() + 10**9,
                                  True, True, True, True, False, 1, "gromacs-2026.3")

    def test_native_gate_and_output_corruption(self):
        proof = check_pause(self.work, self.intent, self.event, self.reader)
        self.assertEqual((proof.step, proof.target_step), (1000, 2000))
        with (self.work/"md.xtc").open("r+b") as out:
            out.write(b"bad")
        with self.assertRaises(EvidenceError):
            check_pause(self.work, self.intent, self.event, self.reader)
        self.assertEqual(list(self.scratch.iterdir()), [])

    def test_native_rejects_missing_and_corrupt(self):
        for kind in ("cpt", "tpr"):
            path = self.work / ("md." + kind)
            saved = path.read_bytes()
            path.unlink()
            with self.assertRaises(EvidenceError):
                check_pause(self.work, self.intent, self.event, self.reader)
            for data in (b"", b"bad", saved[:-1], saved[:len(saved)//2], saved+b"junk",
                         saved[:8]+b"?" + saved[9:]):
                path.write_bytes(data)
                path.chmod(0o600)
                with path.open("rb") as f, self.assertRaises(EvidenceError):
                    self.reader(kind, f.fileno())
            path.write_bytes(saved)
        self.assertEqual(list(self.scratch.iterdir()), [])

    def test_valid_header_invalid_end_and_output_cap(self):
        path = self.work / "md.cpt"
        data = path.read_bytes()
        path.write_bytes(data + data[-4:])
        with path.open("rb") as f, self.assertRaises(EvidenceError):
            self.reader("cpt", f.fileno())
        path.write_bytes(data)
        limited = NativeReader(self.reader.program, self.reader.pin, self.scratch,
                               build=self.reader.build, limit=1024)
        with path.open("rb") as f, self.assertRaises(EvidenceError):
            limited("cpt", f.fileno())
        self.assertEqual(list(self.scratch.iterdir()), [])

    def test_native_mismatch_and_replaced_inode(self):
        def wrong_atoms(kind, fd):
            item = self.reader(kind, fd)
            return replace(item, atoms=65) if kind == "cpt" else item
        with self.assertRaises(EvidenceError):
            check_pause(self.work, self.intent, self.event, wrong_atoms)

        def replace_inode(kind, fd):
            item = self.reader(kind, fd)
            if kind == "cpt":
                p = self.work / "md.cpt"
                new = self.work / "other"
                new.write_bytes(p.read_bytes())
                new.replace(p)
            return item
        with self.assertRaises(EvidenceError):
            check_pause(self.work, self.intent, self.event, replace_inode)
