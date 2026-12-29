"""Authorization-aware synthetic submission service, no real execution.

The prototype uses the actual persistent reservation journal. Its simulated
scheduler creates an accounting row, not a process. All task operations
bind to the authenticated principal on the server; even administrators
cannot read or control another user's tasks through these methods.
"""
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re

from .accounts import Accounts, AccessDenied
from .ledger import Journal, Receipt, RequestConflict
from .coordination import SyntheticCoordinator, enqueue, initialize


@dataclass(frozen=True)
class DemoTask:
    label: str
    steps: int
    priority: str

    def encode(self):
        if not isinstance(self.label,str) or not re.fullmatch(r"[\w][\w .-]{0,63}",self.label):
            raise ValueError("Invalid demonstration label")
        if type(self.steps) is not int or not 1<=self.steps<=10_000_000:
            raise ValueError("Invalid demonstration workload")
        if self.priority not in ("normal","exploration"):
            raise ValueError("Invalid demonstration priority")
        return json.dumps(self.__dict__,sort_keys=True,separators=(",",":")).encode()


class _SyntheticAdapter:
    """Persistent fake scheduler; deliberately no shell or transport."""
    def __init__(self,accounts,user_id):
        self.accounts,self.owner=accounts,user_id
        self.scope=hashlib.sha256(("synthetic:"+user_id).encode()).hexdigest()

    def dispatch(self,marker,payload):
        with self.accounts.transaction() as db:
            cur=db.execute("INSERT INTO simulation_receipts(owner,marker) VALUES(?,?)",
                           (self.owner,marker))
            task=DemoTask(**json.loads(payload))
            if task.encode()!=payload:
                raise ValueError("Malformed synthetic workload")
            enqueue(db,cur.lastrowid,task.priority,task.steps)
            return Receipt(marker,str(cur.lastrowid))

    def lookup(self,marker):
        with self.accounts.transaction() as db:
            rows=db.execute("SELECT native_id FROM simulation_receipts WHERE owner=? AND marker=?",
                            (self.owner,marker)).fetchall()
        return [Receipt(marker,str(r[0])) for r in rows]


class DemoService:
    """Trusted application-service object; only synthetic jobs supported."""
    def __init__(self,root: Path,now=None):
        self.root=Path(root)
        if (self.root/"worker.lock").exists() or (self.root/"bridge.lock").exists():
            raise ValueError("Separate sample and demo state required")
        self.accounts=Accounts(self.root,**({"now":now} if now is not None else {}))
        with self.accounts.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS task_index(
              owner TEXT NOT NULL REFERENCES users(user_id),
              request_id TEXT NOT NULL, digest TEXT NOT NULL,
              label TEXT NOT NULL, priority TEXT NOT NULL,
              PRIMARY KEY(owner,request_id)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS simulation_receipts(
              native_id INTEGER PRIMARY KEY AUTOINCREMENT,
              owner TEXT NOT NULL REFERENCES users(user_id), marker TEXT NOT NULL UNIQUE
            )""")
            initialize(db)
        self.coordinator=SyntheticCoordinator(self.accounts)

    def _journal(self,owner):
        # Owner from the authentication database, never supplied by client.
        if not re.fullmatch(r"[0-9a-f]{32}",owner):
            raise AccessDenied("Account unavailable")
        return Journal(self.root/("user-"+owner),_SyntheticAdapter(self.accounts,owner))

    def _owned(self,bearer,request_id):
        request_id=Journal._request_id(request_id)
        with self.accounts.transaction() as db:
            owner=self.accounts._principal(db,bearer).user_id
            row=db.execute("SELECT * FROM task_index WHERE owner=? AND request_id=?",
                           (owner,request_id)).fetchone()
            if row is None:
                raise AccessDenied("Task unavailable")
            return owner,dict(row)

    def submit(self,bearer,request_id,task: DemoTask):
        request_id=Journal._request_id(request_id)
        if type(task) is not DemoTask:
            raise ValueError("Only synthetic jobs are supported")
        payload=task.encode()
        digest=hashlib.sha256(payload).hexdigest()
        with self.accounts.transaction() as db:
            owner=self.accounts._principal(db,bearer).user_id
            row=db.execute("SELECT digest FROM task_index WHERE owner=? AND request_id=?",
                           (owner,request_id)).fetchone()
            if row is not None and row["digest"]!=digest:
                raise RequestConflict("Request ID already used for different workload")
            if row is None:
                db.execute("INSERT INTO task_index VALUES(?,?,?,?,?)",
                           (owner,request_id,digest,task.label,task.priority))
        # Authorization is bound at request acceptance. A later logout or
        # disable does not cancel an already accepted request. No real workers.
        result=self._journal(owner).submit(request_id,payload)
        return self._public(owner,task.label,task.priority,result)

    def _public(self,owner,label,priority,row):
        result={"request_id":row.request_id,"label":label,"priority":priority,
                "submission_state":row.state,"synthetic_job_id":row.native_id,
                "synthetic":True}
        if row.native_id is not None:
            result.update(self.coordinator.own_status(owner,row.native_id))
        else:
            result["execution_state"]="UNCONFIRMED"
        return result

    def get(self,bearer,request_id):
        owner,meta=self._owned(bearer,request_id)
        try:
            row=self._journal(owner).get(request_id)
        except KeyError:
            # Crash after application reservation but before scheduler
            # journal reservation: no dispatch occurred; explicit same-ID
            # submission may continue, never auto-resubmit from read.
            return {"request_id":request_id,"label":meta["label"],
                    "priority":meta["priority"],"submission_state":"RESERVED",
                    "synthetic_job_id":None,"synthetic":True,"execution_state":"UNCONFIRMED"}
        return self._public(owner,meta["label"],meta["priority"],row)

    def list_tasks(self,bearer):
        with self.accounts.transaction() as db:
            owner=self.accounts._principal(db,bearer).user_id
            ids=[r[0] for r in db.execute("SELECT request_id FROM task_index WHERE owner=? ORDER BY request_id",
                                          (owner,))]
        return [self.get(bearer,ident) for ident in ids]

    def reconcile(self,bearer,request_id):
        owner,meta=self._owned(bearer,request_id)
        try:
            row=self._journal(owner).reconcile(request_id)
        except KeyError:
            return self.get(bearer,request_id)
        return self._public(owner,meta["label"],meta["priority"],row)
