"""Minimal read-only Slurm adapter for the current operating-system user."""
from dataclasses import asdict, dataclass
import re
import subprocess

@dataclass(frozen=True)
class Job:
    job_id: str
    state: str
    elapsed: str

    def to_dict(self):
        return asdict(self)

# Do not read job names, usernames, directories, environment or nodes.
# Explicitly query only jobs owned by the invoking account.
SQUEUE = ("squeue", "--me", "--local", "--noheader", "--format=%i|%T|%M")

def parse_squeue(output: str) -> list[Job]:
    jobs = []
    for row in output.splitlines():
        if not row.strip():
            continue
        parts = [v.strip() for v in row.split("|")]
        if len(parts) != 3:
            raise ValueError("Unexpected squeue response")
        jid, state, elapsed = parts
        if not re.fullmatch(r"[0-9][0-9_+\-\[\],:%]*", jid):
            raise ValueError("Unexpected Slurm job identifier")
        if not re.fullmatch(r"[A-Z_+]+", state):
            raise ValueError("Unexpected Slurm state")
        if not re.fullmatch(r"[0-9:\-]+|N/A|UNLIMITED", elapsed):
            raise ValueError("Unexpected elapsed-time field")
        jobs.append(Job(jid,state,elapsed))
    return jobs

def list_jobs(run=subprocess.run) -> list[Job]:
    try:
        result = run(list(SQUEUE), capture_output=True, text=True, check=True, timeout=10, shell=False)
    except FileNotFoundError:
        raise RuntimeError("Slurm command not installed") from None
    except subprocess.TimeoutExpired:
        raise RuntimeError("Slurm query timed out") from None
    except subprocess.CalledProcessError:
        # Error text may contain a private hostname or configuration.
        raise RuntimeError("Slurm query failed") from None
    return parse_squeue(result.stdout)
