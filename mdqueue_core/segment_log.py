"""Segment-specific GROMACS 2026.3 raw exit checks. No controller actions."""
from datetime import datetime, timezone
from hashlib import sha256
import math
import os
import re

from .checkpoint import _file, _hash
from .slot_probe import require


_TERM = re.compile(rb"Received the TERM signal,\s*stopping within\s+[1-9][0-9]*\s+steps")
_FATAL = re.compile(rb"fatal error|segmentation fault|mpi_abort|cuda(?:_error| error)|out.of.memory|"
                    rb"bad_alloc|floating point exception|\baborted\b|bus error|lincs warning|"
                    rb"constraint error|non.finite|checkpoint file corrupt|system i/o error", re.I)
_PERF = re.compile(rb"Performance:\s+([-+0-9.eE]+)")
_FOOT = re.compile(rb"Finished mdrun on rank\s+0\s+(.+)")
_MAX = 64 << 20


def snapshot(root, name, *, missing=False):
    try:
        with _file(root, name) as (fd, info):
            digest = _hash(fd, info.st_size) if info.st_size else sha256(b"").hexdigest()
            return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, digest]
    except FileNotFoundError:
        if not missing:
            raise
        return None


def _footer(value):
    # Only the controlled LC_ALL=C, TZ=UTC runner. Avoid process-global locale changes.
    match = re.fullmatch(rb"([A-Za-z]{3}) ([A-Za-z]{3}) +([0-9]{1,2}) "
                         rb"([0-9]{2}):([0-9]{2}):([0-9]{2}) ([0-9]{4})", value)
    require(match)
    month = b"Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split().index(match[2]) + 1
    date = datetime(int(match[7]), month, *map(int, match.groups()[2:6]), tzinfo=timezone.utc)
    require(b"Mon Tue Wed Thu Fri Sat Sun".split()[date.weekday()] == match[1])
    return int(date.timestamp())


def _stream(root, name, before, stop_ns, observed_ns, *, checkpoint_offset=None):
    with _file(root, name) as (fd, info):
        size = info.st_size
        require(0 <= before[2] < size <= _MAX and stop_ns <= info.st_mtime_ns <= observed_ns)
        require(before[:2] == [info.st_dev, info.st_ino])
        if checkpoint_offset is not None:
            require(before[2] < checkpoint_offset <= size)
        data = os.pread(fd, size, 0)
        require(len(data) == size and b"\x00" not in data and data.endswith(b"\n"))
        require(sha256(data[:before[2]]).hexdigest() == before[4] and not _FATAL.search(data))
        terms = list(_TERM.finditer(data))
        require(len(terms) == 1 and terms[0].start() >= before[2])
        require(data.count(b"Received the TERM signal") == 1)
        if checkpoint_offset is not None:
            require(terms[0].end() <= checkpoint_offset)
            require(data.count(b"Finished mdrun") == 1)
            last = data.rstrip().rsplit(b"\n", 1)[-1].strip()
            footer = _FOOT.fullmatch(last)
            require(footer and data.rfind(last) >= checkpoint_offset)
            require(stop_ns // 10**9 <= _footer(footer[1]) <= info.st_mtime_ns // 10**9)
        else:
            stats = list(_PERF.finditer(data))
            require(len(stats) == 1 and stats[0].start() > terms[0].end())
            value = float(stats[0][1])
            require(math.isfinite(value) and value > 0)
        return sha256(data).hexdigest()


def verify_segment(root, event, observed_ns, offset):
    return [_stream(root, "md.log", event["log"], event["requested"], observed_ns,
                    checkpoint_offset=offset),
            _stream(root, event["stderr_name"], event["stderr"], event["requested"], observed_ns)]
