"""Read a bounded GROMACS log and report the current simulation clock.

Adapted from MDQueue's existing runtime observation logic. Progress is not
proof that the scheduler has completed the job.
"""
from dataclasses import asdict, dataclass
from pathlib import Path
import math
import re
import stat
import os

MAX_TEXT = 2 * 1024 * 1024
CLOCK_KEYS = ("nsteps", "init-step", "dt", "tinit")

@dataclass(frozen=True)
class Progress:
    step: int | None
    time_ps: float | None
    initial_step: int | None
    target_step: int | None
    dt_ps: float | None
    target_time_ps: float | None
    percent: float | None
    clock_valid: bool

    def to_dict(self):
        return asdict(self)

def number(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (ValueError, TypeError, OverflowError):
        return None

def integer(value):
    # Do not round fractional or non-finite simulation steps.
    return int(value) if value is not None and value.is_integer() and 0 <= value <= 2**53 else None

def parse_progress(head: str, tail: str) -> Progress:
    def settings(text):
        # Start from the most recent parameter block; do not mix settings
        # belonging to earlier appended runs with those of a restart.
        rows = list(re.finditer(r"^\s*(nsteps|init-step|dt|tinit)\s*=\s*([-+\d.eE]+)\s*$", text, re.M))
        if not rows:
            return {}
        fields = {}
        for match in rows:
            key = match.group(1)
            if key in fields:
                fields = {}
            fields[key] = number(match.group(2))
        return fields
    tail_fields = settings(tail)
    if tail_fields:
        # A partial appended parameter block is not safe to combine with
        # an earlier run's clock. Report observation without a target.
        fields = tail_fields
    else:
        fields = settings(head)
    # A new parameter block may have no progress rows yet. Do not reuse
    # step/time output before this block.
    block_markers = list(re.finditer(r"^\s*(?:nsteps|init-step|dt|tinit)\s*=", tail, re.M))
    step_text = tail[block_markers[-1].end():] if block_markers else tail
    steps = re.findall(r"^\s*Step\s+Time\s*\n\s*(\d+)\s+([-+\d.eE]+)", step_text, re.M)
    step, sim_time = (int(steps[-1][0]), number(steps[-1][1])) if steps else (None, None)
    init = integer(fields.get("init-step", 0.0)) if fields else None
    nsteps = integer(fields.get("nsteps"))
    target = init + nsteps if init is not None and nsteps is not None and nsteps > 0 else None
    dt = fields.get("dt")
    if dt is not None and dt <= 0:
        dt = None
    valid = target is not None and step is not None and init <= step <= target and dt is not None
    return Progress(step, sim_time, init, target, dt,
        (fields.get("tinit") or 0.0) + target * dt if valid else None,
        round(100 * (step-init)/(target-init), 2) if valid else None, bool(valid))

def read_progress(path: Path) -> Progress:
    # Explicit user-selected local files only; never traverse or scan
    # other users' workspace directories. Reject symlinks and devices.
    path = Path(path)
    if path.is_symlink():
        raise ValueError("Symbolic links are not supported")
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    with os.fdopen(fd, "rb") as stream:
        meta = os.fstat(stream.fileno())
        if not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.getuid():
            raise ValueError("Expected a regular file owned by the local user")
        head = stream.read(MAX_TEXT).decode("utf-8", "replace")
        stream.seek(max(0, meta.st_size-MAX_TEXT))
        tail = stream.read(MAX_TEXT).decode("utf-8", "replace")
    return parse_progress(head, tail)
