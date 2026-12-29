"""Exact Slurm correlation and submission command construction.

Only a caller-provided trusted transport is accepted. The candidate CLI
does not instantiate this adapter or execute its commands. Tests use a
synthetic transport. An actual deployment must separately validate the
transport, its environment, OS identity, and scheduler configuration.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol
import json
import re

from .ledger import Receipt

IDENTIFIER = re.compile(r"[A-Za-z0-9_.-]{1,64}")
MARKER = re.compile(r"mdq-[0-9a-f]{32}")
NATIVE = re.compile(r"[1-9][0-9]{0,19}")


class ObservationError(RuntimeError):
    """No authoritative observation; deliberately excludes raw output."""


class Transport(Protocol):
    def __call__(self, argv: tuple[str, ...], data: bytes | None = None) -> str: ...


@dataclass(frozen=True)
class Workload:
    """Canonical request contents. Filesystem preflight is separate."""
    directory: str
    script: str
    cpus: int = 1
    gpus: int = 0
    minutes: int = 60

    def validate(self):
        if not isinstance(self.directory, str) or not Path(self.directory).is_absolute():
            raise ValueError("An absolute private working directory is required")
        if any(x in self.directory for x in ("\n", "\r", "\x00", "%")):
            raise ValueError("Unsupported directory path")
        if not isinstance(self.script, str) or not self.script.startswith("#!/bin/bash\n"):
            raise ValueError("Expected a Bash script with a shebang")
        if "\r" in self.script or "\x00" in self.script or len(self.script.encode()) > 65536:
            raise ValueError("Unsupported script encoding or size")
        if any(re.match(r"\s*#\s*SBATCH\b", line, re.I) for line in self.script.splitlines()):
            raise ValueError("Use typed resource fields rather than scheduler directives")
        for value, low, high in ((self.cpus,1,256),(self.gpus,0,0),(self.minutes,1,10080)):
            if type(value) is not int or not low <= value <= high:
                raise ValueError("Resource request is outside prototype limits")

    def encode(self):
        self.validate()
        return json.dumps(self.__dict__, sort_keys=True, ensure_ascii=False,
                          separators=(",", ":")).encode()

    @classmethod
    def decode(cls, payload):
        try:
            obj = cls(**json.loads(payload))
            if obj.encode() != payload:
                raise ValueError()
        except (TypeError, ValueError, UnicodeError):
            raise ValueError("Invalid canonical workload") from None
        return obj


class SlurmAdapter:
    """Single-cluster/OS-user adapter. No federation, arrays, or steps.

    Name is an opaque correlation marker, not a human-readable label.
    A trusted local transport must not inherit SBATCH_*, SLURM_* or other
    selection overrides; it must use the intended Slurm installation and
    real unprivileged OS account, never arbitrary SSH identity or sudo.
    """
    def __init__(self, cluster: str, owner: str, transport: Transport,
                 preflight, now=lambda: datetime.now(timezone.utc)):
        if not all(isinstance(x,str) and IDENTIFIER.fullmatch(x) for x in (cluster,owner)):
            raise ValueError("Invalid scheduler identity")
        if getattr(transport,"owner",owner)!=owner:
            raise ValueError("Transport does not match the requested OS identity")
        self.cluster, self.owner = cluster, owner
        # UUID and native-ID mappings are namespaced across owners/clusters.
        from hashlib import sha256
        self.scope = sha256((cluster + "\x00" + owner).encode()).hexdigest()
        self.transport, self.preflight, self.now = transport, preflight, now

    def _request(self, argv, data=None):
        try:
            output = self.transport(tuple(argv), data)
            if not isinstance(output, str) or len(output) > 2_000_000:
                raise ValueError()
            return output
        except Exception:
            raise ObservationError("Scheduler command unavailable or invalid") from None

    def _verify_cluster(self):
        # Only parse the expected configuration field; never emit the config.
        result = self._request(("scontrol","show","config"))
        if re.findall(r"(?m)^\s*ClusterName\s*=\s*([^\s]+)\s*$", result) != [self.cluster]:
            raise ObservationError("Scheduler identity not verified")

    @staticmethod
    def _marker(marker):
        if not isinstance(marker,str) or not MARKER.fullmatch(marker):
            raise ValueError("Malformed correlation marker")
        return marker

    def dispatch(self, marker, payload):
        self._marker(marker)
        job = Workload.decode(payload)
        # The trusted deployment MUST recheck directory and account immediately
        # before dispatch. Candidate tests inject a synthetic preflight.
        self.preflight(job)
        self._verify_cluster()
        argv = ["sbatch","--parsable","--job-name="+marker,
                "--chdir="+job.directory,"--export=NIL","--ntasks=1",
                "--cpus-per-task="+str(job.cpus),"--time="+str(job.minutes),
                "--output=slurm-%j.out","--error=slurm-%j.err"]
        result = self._request(argv,job.script.encode()).strip()
        cells = result.split(";")
        if len(cells) not in (1,2) or not NATIVE.fullmatch(cells[0]):
            raise ObservationError("Submission acknowledgment not verified")
        if len(cells) == 2 and cells[1] != self.cluster:
            raise ObservationError("Submission cluster not verified")
        # Require exact identity-aware observation, not stdout alone. If
        # accounting is delayed or unavailable, journal remains UNKNOWN.
        matches = self.lookup(marker)
        if matches != [Receipt(marker,cells[0])]:
            raise ObservationError("Submission still uncertain")
        return matches[0]

    def lookup(self, marker):
        self._marker(marker)
        self._verify_cluster()
        started = self.now() - timedelta(days=7)
        # Use a UTC epoch-based transport environment (TZ=UTC). Window is
        # bounded intentionally; old/no records never authorize re-submission.
        if started.tzinfo is None:
            raise ObservationError("Query time zone not verified")
        start = started.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        active = self._request(("squeue","--me","--local","--noheader",
                                "--name="+marker,"--format=%i|%u|%j"))
        history = self._request(("sacct","--local","--allocations","--noheader",
                                 "--parsable2","--duplicates","--user="+self.owner,
                                 "--name="+marker,"--starttime="+start,
                                 "--format=JobIDRaw%30,User%64,Cluster%64,JobName%64,Submit%32"))
        self._verify_cluster()
        ids = set()
        historic = set()
        for line in active.splitlines():
            if not line.strip():
                continue
            parts = [x.strip() for x in line.split("|")]
            if len(parts) != 3 or parts[1:] != [self.owner,marker] or not NATIVE.fullmatch(parts[0]):
                raise ObservationError("Active job identity not verified")
            ids.add(parts[0])
        for line in history.splitlines():
            if not line.strip():
                continue
            parts = [x.strip() for x in line.split("|")]
            if len(parts) != 5 or parts[1:4] != [self.owner,self.cluster,marker] or not NATIVE.fullmatch(parts[0]):
                raise ObservationError("Accounting job identity not verified")
            try:
                datetime.fromisoformat(parts[4])
            except ValueError:
                raise ObservationError("Accounting submit time not verified") from None
            historic.add((parts[0],parts[4]))
            ids.add(parts[0])
        if len(historic) > len({x[0] for x in historic}):
            raise ObservationError("Native identifier reuse requires manual review")
        return [Receipt(marker,num) for num in sorted(ids)]
