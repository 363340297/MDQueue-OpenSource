"""Trusted per-OS-user worker integration, offline fixtures only.

No HTTP endpoint, account switching, privilege escalation, real scheduler
configuration or automatic dispatch. The verified controller delivers a
Claim over an authenticated worker channel; the worker independently
checks its immutable local binding and payload. A private journal holds
work-directory reservations conservatively until a separately verified
terminal-state workflow exists.
"""
from dataclasses import dataclass,asdict
from hashlib import sha256
from pathlib import Path
import os
import pwd
import json
import sqlite3
from .accounts import AccessDenied
from .bindings import Binding,Claim
from .ledger import Journal,RequestConflict
from .preflight import Workspace
from .slurm_adapter import Workload,SlurmAdapter


@dataclass(frozen=True)
class WorkerReceipt:
    binding_id: str
    version: int
    action_id: str
    request_id: str
    state: str
    native_id: str | None

    def digest(self):
        return sha256(json.dumps(asdict(self),sort_keys=True,separators=(",",":")).encode()).hexdigest()


class LocalWorker:
    def __init__(self,binding: Binding,workspace: Workspace,adapter: SlurmAdapter,
                 state_directory: Path,*,dispatch_enabled=False):
        # Explicit local binding must be installed by trusted deployment,
        # not provided by a user's request. Never run as root.
        uid=os.getuid()
        if (type(binding) is not Binding or not binding.active or uid==0
                or uid!=os.geteuid() or binding.uid!=uid or workspace.uid!=uid
                or adapter.cluster!=binding.cluster or adapter.owner!=pwd.getpwuid(uid).pw_name
                or type(dispatch_enabled) is not bool):
            raise AccessDenied("Local worker identity mismatch")
        self.binding,self.workspace,self.adapter=binding,workspace,adapter
        self.dispatch_enabled=dispatch_enabled
        self.journal=Journal(state_directory,adapter)
        with self.journal._transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS work_reservations(
              scope TEXT NOT NULL, request_id TEXT NOT NULL, action_id TEXT NOT NULL UNIQUE,
              payload_sha256 TEXT NOT NULL, directory_digest TEXT NOT NULL,
              binding_id TEXT NOT NULL, version INTEGER NOT NULL,
              PRIMARY KEY(scope,request_id), UNIQUE(scope,directory_digest)
            )""")

    def _validate(self,claim,payload):
        if (type(claim) is not Claim or claim.binding!=self.binding
                or claim.action not in ("preflight","submit") or type(payload) is not bytes
                or sha256(payload).hexdigest()!=claim.payload_sha256):
            raise AccessDenied("Claim, worker or payload mismatch")
        job=Workload.decode(payload)
        self.workspace.check(job)
        return job

    def _reserve(self,claim,job):
        directory_digest=sha256(str(Path(job.directory)).encode()).hexdigest()
        with self.journal._transaction() as db:
            row=db.execute("SELECT * FROM work_reservations WHERE scope=? AND request_id=?",
                           (self.adapter.scope,claim.request_id)).fetchone()
            expected=(claim.action_id,claim.payload_sha256,directory_digest,self.binding.binding_id,self.binding.version)
            if row is not None:
                if tuple(row[x] for x in ("action_id","payload_sha256","directory_digest","binding_id","version"))!=expected:
                    raise RequestConflict("Worker reservation conflict")
            else:
                try:
                    db.execute("INSERT INTO work_reservations VALUES(?,?,?,?,?,?,?)",
                               (self.adapter.scope,claim.request_id,*expected))
                except sqlite3.IntegrityError:
                    raise RequestConflict("Working directory requires terminal reconciliation") from None

    def _receipt(self,claim,state,native_id=None):
        return WorkerReceipt(self.binding.binding_id,self.binding.version,claim.action_id,
                             claim.request_id,state,native_id)

    def execute(self,claim,payload):
        job=self._validate(claim,payload)
        if claim.action=="preflight":
            return self._receipt(claim,"PREFLIGHT_OK")
        if not self.dispatch_enabled:
            raise AccessDenied("Worker dispatch is disabled")
        self._reserve(claim,job)
        row=self.journal.submit(claim.request_id,payload)
        return self._receipt(claim,row.state,row.native_id)

    def reconcile(self,claim,payload):
        # An internal controller may inspect the same claimed request, but
        # cannot create a new reservation or dispatch on a missing record.
        self._validate(claim,payload)
        if claim.action!="submit":
            raise AccessDenied("No submission to reconcile")
        with self.journal._transaction() as db:
            row=db.execute("SELECT * FROM work_reservations WHERE scope=? AND request_id=?",
                           (self.adapter.scope,claim.request_id)).fetchone()
            if (row is None or row["action_id"]!=claim.action_id
                    or row["payload_sha256"]!=claim.payload_sha256
                    or row["binding_id"]!=self.binding.binding_id or row["version"]!=self.binding.version):
                raise AccessDenied("No exact worker reservation")
        try:
            result=self.journal.reconcile(claim.request_id)
        except KeyError:
            return self._receipt(claim,"UNKNOWN")
        return self._receipt(claim,result.state,result.native_id)
