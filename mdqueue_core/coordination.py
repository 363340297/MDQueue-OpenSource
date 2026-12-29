"""Persistent, single-slot synthetic queue coordinator.

This module does not inspect or control a real scheduler or process. Its
trusted simulator supplies exact observations, including checkpoint and
exit evidence. A production worker would require independent authenticated
identity, resource, process and checkpoint verification.
"""
from dataclasses import dataclass
import re

ACTIVE=("RUNNING","YIELD_REQUESTED","REVIEW")


@dataclass(frozen=True)
class SlotObservation:
    kind: str
    native_id: str | None = None
    epoch: int | None = None

    @classmethod
    def idle(cls):
        return cls("idle")

    @classmethod
    def occupied(cls,native_id,epoch):
        return cls("owned",native_id,epoch)

    @classmethod
    def uncertain(cls):
        return cls("uncertain")


@dataclass(frozen=True)
class Decision:
    action: str
    native_id: str | None = None
    epoch: int | None = None
    version: int | None = None


@dataclass(frozen=True)
class Event:
    native_id: str
    epoch: int
    version: int
    kind: str
    steps: int
    exited: bool = False
    checkpoint_digest: str | None = None


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS simulated_queue(
      native_id INTEGER PRIMARY KEY REFERENCES simulation_receipts(native_id),
      priority TEXT NOT NULL CHECK(priority IN ('normal','exploration')),
      total_steps INTEGER NOT NULL CHECK(total_steps>0),
      steps INTEGER NOT NULL DEFAULT 0 CHECK(steps>=0 AND steps<=total_steps),
      state TEXT NOT NULL DEFAULT 'QUEUED'
        CHECK(state IN ('QUEUED','RUNNING','YIELD_REQUESTED','PAUSED','COMPLETED','FAILED','REVIEW')),
      epoch INTEGER NOT NULL DEFAULT 0,
      version INTEGER NOT NULL DEFAULT 0,
      checkpoint_digest TEXT,
      CHECK(state!='PAUSED' OR checkpoint_digest IS NOT NULL)
    )""")
    db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS single_sim_slot
       ON simulated_queue((1)) WHERE state IN ('RUNNING','YIELD_REQUESTED','REVIEW')""")


def enqueue(db,native_id,priority,steps):
    # Dispatch receipt and queue row are created in one transaction.
    db.execute("INSERT INTO simulated_queue(native_id,priority,total_steps) VALUES(?,?,?)",
               (native_id,priority,steps))


class SyntheticCoordinator:
    """Trusted local controller only. Do not expose the methods to users."""
    def __init__(self,accounts):
        self.accounts=accounts
        with accounts.transaction() as db:
            initialize(db)

    @staticmethod
    def _active(db):
        return db.execute("""SELECT * FROM simulated_queue WHERE state IN
                           ('RUNNING','YIELD_REQUESTED','REVIEW')""").fetchone()

    @staticmethod
    def _decision(action,row=None):
        return Decision(action) if row is None else Decision(
            action,str(row["native_id"]),row["epoch"],row["version"])

    @staticmethod
    def _untracked(db):
        return db.execute("""SELECT 1 FROM simulation_receipts r
                  LEFT JOIN simulated_queue q ON q.native_id=r.native_id
                  WHERE q.native_id IS NULL LIMIT 1""").fetchone() is not None

    def observe_and_plan(self,observation: SlotObservation):
        """Advance only based on the *current* synthetic slot observation.

        'start' and 'resume' are simulated state assignments, not commands.
        An old 'idle' observation can never cause a second assignment.
        Unknown/untracked processes block the queue; no automatic repair.
        """
        if type(observation) is not SlotObservation:
            raise ValueError("Explicit slot observation required")
        with self.accounts.transaction() as db:
            running=self._active(db)
            if self._untracked(db) or observation.kind=="uncertain":
                return Decision("blocked")
            if running is not None:
                if (observation.kind!="owned" or observation.native_id!=str(running["native_id"])
                        or type(observation.epoch) is not int or observation.epoch!=running["epoch"]):
                    return Decision("blocked")
                if running["state"]=="REVIEW":
                    return Decision("blocked")
                if running["state"]=="YIELD_REQUESTED":
                    return self._decision("waiting_for_checkpoint_and_exit",running)
                normal=db.execute("SELECT 1 FROM simulated_queue WHERE priority='normal' AND state='QUEUED' LIMIT 1").fetchone()
                if running["priority"]=="exploration" and normal is not None:
                    db.execute("UPDATE simulated_queue SET state='YIELD_REQUESTED',version=version+1 WHERE native_id=?",
                               (running["native_id"],))
                    return self._decision("request_checkpoint",db.execute(
                        "SELECT * FROM simulated_queue WHERE native_id=?",(running["native_id"],)).fetchone())
                return self._decision("continue",running)
            if observation != SlotObservation.idle():
                return Decision("blocked")
            # Existing normal tasks always outrank an exploration, paused or not.
            next_job=db.execute("""SELECT * FROM simulated_queue
              WHERE state IN ('QUEUED','PAUSED')
              ORDER BY CASE priority WHEN 'normal' THEN 0 ELSE 1 END, native_id
              LIMIT 1""").fetchone()
            if next_job is None:
                return Decision("idle")
            action="resume" if next_job["state"]=="PAUSED" else "start"
            if action=="resume" and (next_job["priority"]!="exploration" or
                                    not next_job["checkpoint_digest"]):
                return Decision("blocked")
            db.execute("""UPDATE simulated_queue SET state='RUNNING',
                         epoch=epoch+1,version=version+1 WHERE native_id=?""",
                       (next_job["native_id"],))
            return self._decision(action,db.execute("SELECT * FROM simulated_queue WHERE native_id=?",
                                                   (next_job["native_id"],)).fetchone())

    def apply(self,event: Event):
        """Apply exactly one current versioned observation; never issue actions.

        Duplicate, stale or mismatched evidence returns False. A failed or
        ambiguous exit/checkpoint enters REVIEW, holding the slot. Recovery
        from REVIEW is deliberately not automated. Checkpoint digests here
        are generated synthetic evidence, not validation of physical files.
        """
        if (type(event) is not Event or not isinstance(event.native_id,str)
                or not re.fullmatch(r"[1-9][0-9]{0,18}",event.native_id)
                or any(type(x) is not int or x<0 for x in (event.epoch,event.version,event.steps))
                or type(event.exited) is not bool or event.kind not in
                ("progress","yield","complete","failure","uncertain")):
            raise ValueError("Malformed synthetic event")
        with self.accounts.transaction() as db:
            row=self._active(db)
            if (row is None or row["state"]=="REVIEW" or str(row["native_id"])!=event.native_id
                    or row["epoch"]!=event.epoch or row["version"]!=event.version):
                return False
            if not row["steps"]<=event.steps<=row["total_steps"]:
                return False
            checkpoint=event.checkpoint_digest
            if event.kind=="progress":
                if event.exited or checkpoint is not None:
                    return False
                state=row["state"]
            elif event.kind=="yield":
                if row["state"]!="YIELD_REQUESTED" or row["priority"]!="exploration":
                    return False
                valid=(isinstance(checkpoint,str) and bool(re.fullmatch(r"[0-9a-f]{64}",checkpoint))
                       and event.exited and event.steps<row["total_steps"])
                state="PAUSED" if valid else "REVIEW"
            elif event.kind=="complete":
                state="COMPLETED" if event.exited and event.steps==row["total_steps"] else "REVIEW"
            elif event.kind=="failure":
                state="FAILED" if event.exited else "REVIEW"
            else:
                state="REVIEW"
            db.execute("""UPDATE simulated_queue SET state=?,steps=?,version=version+1,
                          checkpoint_digest=CASE WHEN ?='PAUSED' THEN ? ELSE checkpoint_digest END
                          WHERE native_id=?""",
                       (state,event.steps,state,checkpoint if state=="PAUSED" else None,row["native_id"]))
            return True

    def own_status(self,owner,native_id):
        # Internal helper. Caller must derive owner from authentication.
        with self.accounts.transaction() as db:
            row=db.execute("""SELECT q.state,q.epoch,q.version,q.steps,q.total_steps
                  FROM simulated_queue q JOIN simulation_receipts r ON r.native_id=q.native_id
                  WHERE r.owner=? AND q.native_id=?""",(owner,native_id)).fetchone()
            if row is None:
                return {"execution_state":"UNTRACKED"}
            return {"execution_state":row["state"],"epoch":row["epoch"],
                    "version":row["version"],"steps":row["steps"],"total_steps":row["total_steps"]}
