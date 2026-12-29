"""Strict local Slurm observations for one exclusive, CPU-only test node.

These probes are read only. No batch submission, cancellation or requeue.
Require complete visibility and a trusted Slurm installation. Any unsupported
format, missing step, unknown exit status or recycled identifier blocks.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import re

from .checkpoint import EvidenceError
from .slurm_adapter import IDENTIFIER, MARKER, NATIVE
from .transport import BoundLocalTransport


def require(condition):
    if not condition:
        raise EvidenceError("Cannot establish an exclusive managed segment")


def instant(text):
    require(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}", text))
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp())


@dataclass(frozen=True)
class Allocation:
    cluster: str
    node: str
    uid: int
    native: str
    marker: str
    submit: str

    def validate(self):
        require(IDENTIFIER.fullmatch(self.cluster) and IDENTIFIER.fullmatch(self.node))
        require(type(self.uid) is int and 0 < self.uid < 2**32)
        require(NATIVE.fullmatch(self.native) and MARKER.fullmatch(self.marker))
        require(instant(self.submit) > 0)


_QUEUE = ("squeue", "--local", "--all", "--noheader", "--format=%i|%U|%j|%T|%V|%N")
_CONFIG = ("scontrol", "show", "config")
_ACCOUNT = ("sacct", "--local", "--duplicates", "--noheader", "--parsable2",
            "--format=JobIDRaw%48,Cluster%64,UID,JobName%64,Submit,Start,End,State%48,ExitCode,NodeList%128")
_NODE = ("scontrol", "--oneliner", "show", "node")


def _rows(text, width):
    rows = []
    for line in text.splitlines():
        values = [x.strip() for x in line.split("|")]
        require(len(values) == width and not any(x.endswith("+") for x in values))
        rows.append(values)
    return rows


def _properties(line):
    require(len(line.splitlines()) == 1)
    pairs = re.findall(r"(?:^|\s)([A-Za-z][A-Za-z0-9_]*)=(\S*)", line)
    require(len(dict(pairs)) == len(pairs))
    return dict(pairs)


def _terminal(text, allocation, earliest=0, *, expected=("COMPLETED","0:0")):
    # Non-default pair is for a predeclared failed ordinary guest fixture only.
    require(expected in (("COMPLETED","0:0"), ("FAILED","7:0")))
    allocation.validate()
    rows = _rows(text, 10)
    by_id = {r[0]: r for r in rows}
    job = allocation.native
    require(len(rows) == 2 and set(by_id) == {job, job + ".batch"})
    main, step = by_id[job], by_id[job + ".batch"]
    require(main[2:5] == [str(allocation.uid), allocation.marker, allocation.submit])
    require(step[2] in ("", main[2]) and step[3] == "batch")
    require(step[4] in ("", main[4], step[5]))
    for row in rows:
        require(row[1] == allocation.cluster and row[7:] == [*expected, allocation.node])
        require(instant(allocation.submit) <= instant(row[5]) <= instant(row[6]))
    require(instant(main[5]) <= instant(step[5]) <= instant(step[6]) <= instant(main[6]))
    require(instant(step[6]) >= earliest and instant(main[6]) <= int(datetime.now(timezone.utc).timestamp()) + 1)
    return instant(main[5]), instant(main[6])


class SlotProbe(BoundLocalTransport):
    """Fixed command allowlist. Cannot fall through to the submit transport."""
    def _validate(self, argv, data):
        require(data is None and type(argv) is tuple and argv)
        if argv in (_CONFIG, _QUEUE, _NODE):
            return argv[0]
        if argv[:-1] == _ACCOUNT and re.fullmatch(r"--jobs=[1-9][0-9]{0,19}", argv[-1]):
            return "sacct"
        if len(argv) == 5 and argv[:4] == ("scontrol", "--oneliner", "show", "job"):
            require(NATIVE.fullmatch(argv[4]))
            return "scontrol"
        raise EvidenceError("Unsupported observation")

    def _cluster(self, a):
        a.validate()
        config = self(_CONFIG)
        for key, value in (("ClusterName", a.cluster), ("PrivateData", "none"),
                           ("ProctrackType", "proctrack/cgroup")):
            matches = re.findall(r"(?m)^" + key + r"[ \t]*=[ \t]*(\S+)[ \t]*$", config)
            require(len(matches) == 1 and matches[0] == value)

    def running(self, a, directory):
        require(not re.search(r"\s", str(directory)))
        self._cluster(a)
        require(a.uid == self.uid)
        expected = [a.native, str(a.uid), a.marker, "RUNNING", a.submit, a.node]
        active = [row for row in _rows(self(_QUEUE), 6) if row[3] != "PENDING"]
        require(active == [expected])
        job = _properties(self(("scontrol", "--oneliner", "show", "job", a.native)))
        require(all(job[k] == v for k, v in {
            "JobId": a.native, "JobName": a.marker, "JobState": "RUNNING",
            "NodeList": a.node, "SubmitTime": a.submit, "WorkDir": str(directory),
            "Restarts": "0", "Requeue": "0", "BatchFlag": "1",
            "UserId": f"{self.owner}({self.uid})"}.items()))
        require(job["NumNodes"] == "1" and all("gpu" not in job.get(key, "").lower()
                                               for key in ("TRES", "AllocTRES", "ReqTRES")))
        node = _properties(self(_NODE))
        require(node["NodeName"] == a.node and node["Gres"] == "(null)")
        require(int(node["CPUAlloc"]) == int(node["CPUTot"]) == int(job["NumCPUs"]) > 0)
        require(instant(job["StartTime"]) >= instant(a.submit))

    def finished(self, a, earliest=0, *, stop_on_failure=False):
        self._cluster(a)
        require(all(row[0] != a.native for row in _rows(self(_QUEUE), 6)))
        report = self(_ACCOUNT + ("--jobs=" + a.native,))
        if stop_on_failure:
            a.validate()
            parents = [r for r in _rows(report,10) if r[0]==a.native]
            require(len(parents)==1)
            row = parents[0]
            require(row[1:5]==[a.cluster,str(a.uid),a.marker,a.submit] and row[9]==a.node)
            if row[7].split(" ",1)[0] in {"TIMEOUT","CANCELLED","FAILED","OUT_OF_MEMORY",
                                           "NODE_FAIL","BOOT_FAIL","PREEMPTED","DEADLINE"}:
                # A matching failed parent can stop polling, never authorize release.
                raise TimeoutError("Unsuccessful native parent, reconciliation required")
        return _terminal(report, a, earliest)

    def idle(self, a):
        self._cluster(a)
        require(not self(_QUEUE).strip())
        node = _properties(self(_NODE))
        require(node["NodeName"] == a.node and node["State"] == "IDLE")
        require(node["CPUAlloc"] == node["AllocMem"] == "0")
        require(node["Gres"] == "(null)" and node["AllocTRES"] == "")
        require(not self(_QUEUE).strip())


def job_group(path, native):
    # cgroup v2 only, no partial ID matches, no path reconstruction from a PID alone.
    require(path.startswith("/") and not path.startswith("//") and str(Path(path)) == path and ".." not in Path(path).parts)
    parts = path.split("/")
    jobs = [i for i, s in enumerate(parts) if s.startswith("job_")]
    require(len(jobs) == 1 and parts[jobs[0]] == "job_" + native)
    require(parts[jobs[0]+1:] in (["step_batch"], ["step_batch", "user"],
                                   ["step_batch", "user", "task_0"],
                                   ["step_batch", "user", "task_special"]))
    return "/".join(parts[:jobs[0]+1])


def released(path, native):
    """Run on the same node outside the old allocation after accounting settled."""
    group = job_group(path, native)
    root = Path("/sys/fs/cgroup")
    require((root / "cgroup.controllers").is_file())
    target = root / group[1:]
    require(target.resolve() == target and target.parent.is_dir())
    try:
        target.stat()
    except FileNotFoundError:
        return
    events = (target / "cgroup.events").read_text().splitlines()
    require([x for x in events if x.startswith("populated ")] == ["populated 0"])
