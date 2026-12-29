"""Opt-in, read-only, single-precision 2026.3 MD artifact reader.

Configure a canonical executable, its independently approved SHA-256 and a
private scratch directory outside jobs. The worker and installation (including
libraries) must be trusted and isolated from arbitrary jobs. Never accept
these settings from a client. Does not establish process or scheduler exit.
"""
import fcntl
import hashlib
import math
import os
from pathlib import Path
import re
import selectors
import signal
import stat
import struct
import subprocess
import tempfile
import time

from .checkpoint import (CheckpointRead, EvidenceError, InputRead, MAX_INPUT,
                         OutputRecord, WINDOW, _digest, _name, _signature)

_MAX_DUMP = 128 << 20
_MAX_LINE = 65536
_PROFILES = ("2026.3", "2026.3-Homebrew")
_NUMBER = r"[-+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[Ee][-+]?[0-9]+)?"
_TRIPLE = re.compile(r"\{\s*(" + _NUMBER + r"),\s*(" + _NUMBER + r"),\s*(" + _NUMBER + r")\}")
_SCALAR = re.compile("(" + _NUMBER + ")")
_FIELDS = ("integrator", "nsteps", "init-step", "natoms", "#atoms", "buffer size",
           "step", "t", "checkpoint file version", "GROMACS version",
           "GROMACS double precision", "Is modular simulator checkpoint",
           "number of output files")
_COLUMNS = ("output filename", "file_offset_high", "file_offset_low",
            "file_checksum_size", "file_checksum")


def _require(ok):
    if not ok:
        raise EvidenceError("Native evidence unavailable or unsupported")


def _deadline(end):
    left = end - time.monotonic()
    _require(left > 0)
    return left


def _number(value, low=0, high=2**53):
    _require(re.fullmatch(r"-?(?:0|[1-9][0-9]{0,18})", value))
    n = int(value)
    _require(low <= n <= high)
    return n


def _copy_hash(fd, size, end, dest=None):
    digest = hashlib.sha256()
    for pos in range(0, size, WINDOW):
        _deadline(end)
        count = min(WINDOW, size - pos)
        data = os.pread(fd, count, pos)
        _require(len(data) == count)
        if dest is not None:
            _require(dest.write(data) == count)
        digest.update(data)
    _require(not os.pread(fd, 1, size))
    return digest.hexdigest()


def _program(path, pin, end):
    _require(path.is_absolute() and path.resolve(strict=True) == path)
    for parent in path.parents:
        s = parent.lstat()
        _require(stat.S_ISDIR(s.st_mode) and s.st_uid in (0, os.getuid()))
        _require(not s.st_mode & 0o022 or (s.st_uid == 0 and s.st_mode & stat.S_ISVTX))
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        s = os.fstat(fd)
        _require(stat.S_ISREG(s.st_mode) and s.st_uid in (0, os.getuid())
                 and s.st_nlink == 1 and 0 < s.st_size <= MAX_INPUT
                 and s.st_mode & 0o111 and not s.st_mode & 0o6022)
        _require(_copy_hash(fd, s.st_size, end) == pin)
        _require(_signature(s) == _signature(os.fstat(fd)) == _signature(path.lstat()))
        return _signature(s)
    finally:
        os.close(fd)


def _run(program, args, directory, end, limit, consume):
    # Only called with the three literal argument lists below. Drain both
    # channels independently. Never record a dump or return diagnostics.
    env = {"LC_ALL": "C", "TZ": "UTC", "GMX_NO_QUOTES": "1", "OMP_NUM_THREADS": "1",
           "HOME": str(directory), "TMPDIR": str(directory), "PATH": os.defpath}
    proc = subprocess.Popen([str(program), *args], cwd=directory, env=env,
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, close_fds=True, start_new_session=True)
    err, partial = bytearray(), b""
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(proc.stdout, selectors.EVENT_READ)
            sel.register(proc.stderr, selectors.EVENT_READ)
            while sel.get_map():
                for key, _ in sel.select(_deadline(end)):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        sel.unregister(key.fd)
                        continue
                    limit -= len(chunk)
                    _require(limit >= 0 and b"\0" not in chunk)
                    if key.fileobj is proc.stderr:
                        err.extend(chunk)
                        _require(len(err) <= _MAX_LINE)
                        continue
                    rows = (partial + chunk).split(b"\n")
                    partial = rows.pop()
                    _require(len(partial) <= _MAX_LINE)
                    for row in rows:
                        _require(len(row) <= _MAX_LINE)
                        consume(row.decode("utf-8").strip())
        _require(proc.wait(timeout=_deadline(end)) == 0 and not partial)
        return err.decode("utf-8")
    finally:
        try:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)  # Only our own dump session.
                except (ProcessLookupError, PermissionError):
                    if proc.poll() is None:
                        proc.kill()
                proc.wait(timeout=2)
        finally:
            proc.stdout.close()
            proc.stderr.close()


def _record(values):
    name, hi, lo, length, digest = values
    _require(_name(name) and re.fullmatch("[0-9a-f]{32}", digest))
    offset = (_number(hi, 0, 2**31 - 1) << 32) | (_number(lo, -2**31, 2**31 - 1) & 0xffffffff)
    _require(_number(length, 1, WINDOW) == min(offset, WINDOW))
    return OutputRecord(name, offset, int(length), digest)


def _cpt_end(records):
    # Non-modular v23: XDR output table, empty auxiliary block, end magic.
    result = bytearray(struct.pack(">I", len(records)))
    for record in records:
        name = record.name.encode("ascii")
        result.extend(struct.pack(">I", len(name)) + name + bytes(-len(name) % 4))
        result.extend(struct.pack(">QI16I", record.offset, record.checksum_bytes,
                                  *bytes.fromhex(record.checksum_md5)))
    return result + struct.pack(">QI", 0, 0x29F2B)


class _Dump:
    """Stream every vector entry in order. Retain only small scalar metadata."""
    def __init__(self, kind, build):
        self.tpr = kind == "tpr"
        self.build = build
        self.fields = {}
        self.vectors = []
        self.remaining = 0
        self.columns = []
        self.records = []
        self.last = ""
        self.groups = 0
        self.first = []

    def line(self, line):
        if not line:
            return
        if len(self.first) < 2:
            self.first.append(line)
        self.last = line
        if self.remaining:
            label, size = self.vectors[-1]
            index = size - self.remaining
            row = re.fullmatch(label + r"\[\s*([0-9]+)\]\s*=\s*(.+)", line)
            _require(row and row[1] == str(index))
            numbers = (_TRIPLE if self.tpr else _SCALAR).fullmatch(row[2])
            _require(numbers and all(math.isfinite(float(v)) for v in numbers.groups()))
            self.remaining -= 1
            return
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if "number of output files" in self.fields:
            _require(sep and key == _COLUMNS[len(self.columns)] and len(self.records) < 64)
            self.columns.append(value)
            if len(self.columns) == len(_COLUMNS):
                self.records.append(_record(self.columns))
                self.columns.clear()
            return
        if not self.tpr:
            _require(not re.search(r"(?i)(?<![a-z0-9_])(?:nan|inf(?:inity)?)(?![a-z0-9_])", line))
        if key in _FIELDS:
            _require(sep and key not in self.fields and len(value) <= 64)
            self.fields[key] = value
            return
        _require(key not in _COLUMNS and not re.match(r"^[xv]\[", line))
        if line == "Group statistics":
            self.groups += 1
        vector = re.fullmatch(r"([xv]) \(([0-9]+)" + ("x3" if self.tpr else "") + r"\):", line)
        if vector:
            _require(len(self.vectors) < 2)
            self.remaining = _number(vector[2], 1, 10000000)
            self.vectors.append((vector[1], self.remaining))

    def finish(self, fd, size, end):
        f = self.fields
        atoms = _number(f["#atoms"], 1, 3000000)
        count = atoms if self.tpr else 3 * atoms
        _require(not self.remaining and self.vectors == [("x", count), ("v", count)])
        if self.tpr:
            _require(set(f) == set(_FIELDS[:6]))
            _require(self.first == ["input.tpr:", "inputrec:"] and self.groups == 1)
            _require(re.fullmatch(r"QMMM\s*:.*\(total " + str(atoms) + r" atoms\)", self.last))
            _require(f["integrator"] == "md" and _number(f["natoms"]) == atoms)
            initial = _number(f["init-step"])
            steps = _number(f["nsteps"], 1, 2**53 - initial)
            _require(_number(f["buffer size"], 1, MAX_INPUT) == _body_size(fd, size, self.build, atoms))
            return InputRead(True, initial, steps, atoms)
        _require(set(f) == {"integrator", "#atoms", *_FIELDS[6:]})
        _require(self.first[0] == "GROMACS version = " + self.build and f["integrator"] == "0"
                 and f["checkpoint file version"] == "23" and f["GROMACS double precision"] == "0"
                 and f["Is modular simulator checkpoint"] == "0" and self.groups == 0)
        _require(_SCALAR.fullmatch(f["t"]) and math.isfinite(float(f["t"])))
        step = _number(f["step"], 1)
        n = _number(f["number of output files"], 1, 64)
        _require(not self.columns and len(self.records) == len({r.name for r in self.records}) == n)
        tail = _cpt_end(self.records)
        _require(size > len(tail) and os.pread(fd, len(tail), size - len(tail)) == tail)
        # dump may ignore trailing garbage, including a second copy of its own footer.
        overlap = b""
        for pos in range(0, size - len(tail), WINDOW):
            _deadline(end)
            length = min(WINDOW, size - len(tail) - pos)
            block = os.pread(fd, length, pos)
            _require(len(block) == length and tail not in overlap + block)
            overlap = (overlap + block)[1-len(tail):]
        _check_cpt_header(fd, self.build, atoms, step)
        return CheckpointRead(True, step, tuple(self.records), atoms)


def _body_size(fd, size, build, atoms=None):
    # 2026.3 mixed-precision release TPR, header v138, generation 29.
    data = os.pread(fd, 160, 0)
    version = ("VERSION " + build).encode()
    n = len(version)
    _require(data.startswith(struct.pack(">II", n + 1, n) + version))
    start = 8 + n + (-n % 4)
    count = int.from_bytes(data[start+28:start+32], "big")
    _require(0 < count <= 3000000 and (atoms is None or atoms == count))
    _require(data[start:start+32] == struct.pack(">5I8sI", 4, 138, 29, 8, 7, b"release", count))
    length = struct.unpack_from(">Q", data, start + 68)[0]
    padding = -length % 4
    _require(size == start + 76 + length + padding)
    _require(os.pread(fd, padding, size - padding) == bytes(padding))
    return length


def _check_cpt_header(fd, build, atoms=None, step=None):
    data = os.pread(fd, 8192, 0)
    _require(data.startswith(struct.pack(">II", 0x29F29, len(build)) + build.encode()))
    pos = 4
    for _ in range(6):  # build, three unused strings, generating program, date
        length = struct.unpack_from(">I", data, pos)[0]
        _require(length <= 1024)
        pos += 4 + length + (-length % 4)
    version, precision, length = struct.unpack_from(">III", data, pos)
    _require((version, precision) == (23, 0) and length <= 1024)
    pos += 12 + length + (-length % 4)
    count = struct.unpack_from(">I", data, pos)[0]
    current = struct.unpack_from(">Q", data, pos + 28)[0]
    _require(0 < count <= 3000000 and 0 < current <= 2**53)
    if atoms is not None:
        _require((count, current) == (atoms, step))


def _diagnostics(err, kind, build):
    lines = [s.strip() for s in err.splitlines() if s.strip()]
    flag = "-s" if kind == "tpr" else "-cp"
    _require(len(lines) >= 7 and lines[0] == ":-) GROMACS - gmx dump, " + build + " (-:")
    for line, label in zip(lines[1:4], ("Executable:", "Data prefix:", "Working dir:")):
        _require(line.startswith(label))
    _require(lines[4:6] == ["Command line:", f"gmx dump {flag} input.{kind}"])
    _require(lines[-1] == "Thanx for Using GROMACS - Have a Nice Day")
    reads = lines[6:-1]
    if kind == "tpr":
        _require(1 <= len(reads) <= 2 and all(
            r == f"Reading file input.tpr, VERSION {build} (single precision)" for r in reads))
    else:
        _require(not reads)


class NativeReader:
    """Construct explicitly in a trusted unprivileged worker, then pass to check_pause."""
    def __init__(self, program, sha256, scratch, *, build="2026.3", timeout=30, limit=_MAX_DUMP):
        _require(_digest(sha256) and build in _PROFILES
                 and type(timeout) in (int, float) and 0 < timeout <= 120
                 and type(limit) is int and 1 <= limit <= _MAX_DUMP)
        self.program, self.pin, self.scratch = Path(program), sha256, Path(scratch)
        self.build, self.timeout, self.limit = build, timeout, limit
        self.uid = os.getuid()
        try:
            self._identity()
            end = time.monotonic() + timeout
            self.signature = _program(self.program, self.pin, end)
            with tempfile.TemporaryDirectory(dir=self.scratch) as wd:
                lines = []
                err = _run(self.program, ("--version",), Path(wd), end, 65536, lines.append)
                _require(not err and [s.split(":", 1)[1].strip() for s in lines
                                      if s.startswith("GROMACS version:")] == [build])
                _require([s.split(":", 1)[1].strip() for s in lines
                          if s.startswith("Precision:")] == ["mixed"])
                _require(self.signature == _program(self.program, self.pin, end))
        except Exception:
            raise EvidenceError("Pinned GROMACS reader unavailable") from None

    def _identity(self):
        s = self.scratch.lstat()
        _require(self.uid != 0 and os.getuid() == os.geteuid() == self.uid
                 and os.getgid() == os.getegid() and self.scratch.is_absolute()
                 and self.scratch.resolve(strict=True) == self.scratch
                 and stat.S_ISDIR(s.st_mode) and s.st_uid == self.uid and not s.st_mode & 0o077)

    def __call__(self, kind, fd, *, inspect_tpr=None):
        try:
            self._identity()
            _require(type(kind) is str and kind in ("tpr", "cpt") and type(fd) is int and fd >= 0)
            end = time.monotonic() + self.timeout
            s = os.fstat(fd)
            _require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and s.st_uid == self.uid
                     and not s.st_mode & 0o022 and 0 < s.st_size <= MAX_INPUT
                     and (fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE) == os.O_RDONLY)
            with tempfile.TemporaryDirectory(dir=self.scratch) as wd:
                root = Path(wd)
                name = "input." + kind
                path = root / name
                if kind == "tpr":
                    _body_size(fd, s.st_size, self.build)
                else:
                    _require(s.st_size >= 128 and os.pread(fd, 4, s.st_size - 4) == struct.pack(">I", 0x29F2B))
                    _check_cpt_header(fd, self.build)
                with path.open("xb") as dest:
                    digest = _copy_hash(fd, s.st_size, end, dest)
                path.chmod(0o400)
                before = _signature(path.lstat())
                _require(_signature(s) == _signature(os.fstat(fd)))
                _require(self.signature == _program(self.program, self.pin, end))
                dump = _Dump(kind, self.build)
                args = ("dump", "-s", "input.tpr") if kind == "tpr" else ("dump", "-cp", "input.cpt")
                def consume(line):
                    dump.line(line)
                    if inspect_tpr is not None:
                        _require(kind == "tpr")
                        inspect_tpr(line)
                err = _run(self.program, args, root, end, self.limit, consume)
                _diagnostics(err, kind, self.build)
                _require(before == _signature(path.lstat()))
                _require(self.signature == _program(self.program, self.pin, end))
                result = dump.finish(fd, s.st_size, end)
                _require(_copy_hash(fd, s.st_size, end) == digest and _signature(s) == _signature(os.fstat(fd)))
                _deadline(end)
                return result
        except Exception:
            raise EvidenceError("Native artifact verification failed") from None
