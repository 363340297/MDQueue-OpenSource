"""Local member capabilities. Kept distinct from web sessions and worker grants."""
from collections import Counter
from dataclasses import dataclass,field
import hashlib
import json
import re
import secrets
import uuid

from .accounts import AccessDenied,Principal
from .ai_contract import TOOLS,validate
from .ledger import RequestConflict

PER_MINUTE = 60
MAX_WRITES = 8


def _hash(secret):
    if not isinstance(secret,str) or not re.fullmatch(r"ai_[a-zA-Z0-9_-]{43}",secret):
        raise AccessDenied()
    return hashlib.sha256(secret.encode()).digest()


@dataclass(frozen=True)
class Capability:
    digest: bytes = field(repr=False)
    submit: bool = False

    def resolve(self,db,now):
        row=db.execute("""SELECT g.*,u.name,u.role FROM ai_grants g JOIN users u ON u.user_id=g.owner
          JOIN sessions s ON s.digest=g.session AND s.user_id=g.owner
          WHERE g.digest=? AND g.revoked=0 AND g.issued<=? AND g.expires>? AND s.expires>?
          AND u.role='member' AND u.enabled=1""",(self.digest,now,now,now)).fetchone()
        if not row or (self.submit and not row["can_submit"]):
            raise AccessDenied()
        return row

    def principal(self,db,now):
        row=self.resolve(db,now)
        return Principal(row["owner"],row["name"],row["role"])


def _event(db,at,grant,action,status,request=None):
    db.execute("INSERT INTO ai_events VALUES(?,?,?,?,?,?)",
               (at,grant["id"],grant["owner"],action,status,request))


def _schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS ai_grants(
        id TEXT PRIMARY KEY,owner TEXT NOT NULL REFERENCES users(user_id),
        digest BLOB UNIQUE,session BLOB UNIQUE,issued INTEGER,expires INTEGER,
        can_submit INTEGER,revoked INTEGER DEFAULT 0)""")
    db.execute("""CREATE TABLE IF NOT EXISTS ai_events(
        at INTEGER,actor TEXT,owner TEXT,action TEXT,status TEXT,request TEXT)""")
    db.execute("CREATE INDEX IF NOT EXISTS ai_event_idx ON ai_events(actor,at)")
    db.execute("""CREATE TABLE IF NOT EXISTS ai_requests(
        owner TEXT,request TEXT,actor TEXT,payload TEXT,PRIMARY KEY(owner,request))""")


def grant(queue,session,scope,minutes):
    """Use a dedicated interactive sign-in. No regular session returned to the agent."""
    if scope not in ("read","submit") or type(minutes) is not int or not 1<=minutes<=30:
        raise ValueError()
    a=queue.accounts
    secret="ai_"+secrets.token_urlsafe(32)
    gid=str(uuid.uuid4())
    with a.transaction() as db:
        owner=a._principal(db,session)
        if owner.role!="member":
            raise AccessDenied()
        if getattr(queue,"guest_dashboard",False):
            if not queue._binding(db,session)[0]:
                raise AccessDenied()
        else:
            queue.owner(db,session)
        _schema(db)
        now=int(a.now())
        digest=a._session_digest(session)
        end=min(now+minutes*60,db.execute("SELECT expires FROM sessions WHERE digest=?",(digest,)).fetchone()[0])
        db.execute("INSERT INTO ai_grants VALUES(?,?,?,?,?,?,?,0)",
                   (gid,owner.user_id,_hash(secret),digest,now,end,int(scope=="submit")))
        _event(db,now,dict(id=gid,owner=owner.user_id),"grant_"+scope,"OK")
    return dict(secret=secret,id=gid,scope=scope,expires=end)


def revoke(queue,session,gid):
    a=queue.accounts
    with a.transaction() as db:
        who=a._principal(db,session)
        _schema(db)
        row=db.execute("SELECT * FROM ai_grants WHERE id=? AND owner=?",(gid,who.user_id)).fetchone()
        if not row:
            raise AccessDenied()
        db.execute("UPDATE ai_grants SET revoked=1 WHERE id=?",(gid,))
        db.execute("DELETE FROM sessions WHERE digest=?",(row["session"],))
        _event(db,int(a.now()),row,"revoke","OK")


def reserve(db,token,request,label,input_id,priority,existing):
    """Called in the existing business submit transaction after checking ownership."""
    if type(token) is not Capability:
        return
    if not token.submit:
        raise AccessDenied()
    grant=db.execute("SELECT * FROM ai_grants WHERE digest=?",(token.digest,)).fetchone()
    payload=hashlib.sha256(json.dumps([input_id,label,priority]).encode()).hexdigest()
    old=db.execute("SELECT payload FROM ai_requests WHERE owner=? AND request=?",
                   (grant["owner"],request)).fetchone()
    if old:
        if not existing or old[0]!=payload:
            raise RequestConflict()
        return
    if existing:
        return  # Original submit validates the exact payload and owner.
    count=db.execute("SELECT count(*) FROM ai_requests WHERE actor=?",(grant["id"],)).fetchone()[0]
    if count>=MAX_WRITES:
        raise RequestConflict()
    db.execute("INSERT INTO ai_requests VALUES(?,?,?,?)",(grant["owner"],request,grant["id"],payload))


def task(row):
    out={k:row.get(k) for k in ("request_id","priority","execution_state","receipt","submission_state",
          "reason","steps","total_steps","observed","saved","resumed","updated","waiting_for_review","exit_code")}
    out["attempts"]=[dict(epoch=i,request=r["request"],native=r["native"],submitted=r["submitted"])
                     for i,r in enumerate(row.get("attempts",[]),1)]
    out["progress_source"]=None
    if out["observed"] is not None:
        if out["execution_state"]=="COMPLETED":
            out["progress_source"]="verified_final"
        elif out["saved"] is not None and out["steps"]==out["saved"]:
            out["progress_source"]="verified_checkpoint"
        else:
            out["progress_source"]="md_log"
    return out


def result(queue,token,row):
    rid=row["request_id"]
    if row["execution_state"]!="COMPLETED" or not row["result_sha256"]:
        raise AccessDenied()
    data=queue.result(token,rid)
    sha=hashlib.sha256(data).hexdigest()
    if sha!=row["result_sha256"]:
        raise AccessDenied()
    return dict(request_id=rid,download_id=rid,sha256=sha,kind="GRO",size=len(data))


def _run(queue,token,name,args):
    dynamic=getattr(queue,"guest_dashboard",False)
    if name in ("list_inputs","inspect_input"):
        items=[dict(input_id=r["id"],sha256=r["digest"],steps=r["steps"],atoms=r["atoms"])
               for r in queue.inputs(token)]
        if name=="list_inputs":
            return {"inputs":items}
        for item in items:
            if item["input_id"]==args["input_id"]:
                return item
        raise AccessDenied()
    if name=="preflight_task":
        return dict(**queue.preflight(token,**args),cpu=queue.c.get("ordinary_threads",1) if getattr(queue,"recurring",False) else 1,gpu=0,seconds=queue.c["minutes"]*60 if getattr(queue,"recurring",False) else 600 if dynamic else 300,
                    max_new_requests_per_grant=MAX_WRITES,reserved=False)
    if name=="submit_task":
        # Uncertain *other* work must not be replaced under a fresh ID.
        rows=queue.list_tasks(token)
        if (not any(r["request_id"]==args["request_id"] for r in rows)
                and any(r["execution_state"]=="UNKNOWN" or r["receipt"]=="UNCERTAIN" for r in rows)):
            raise RequestConflict()
        return task(queue.submit(token,**args))
    if name in ("get_task","reconcile_request","get_result"):
        row=queue.reconcile(token,args["request_id"])
        return result(queue,token,row) if name=="get_result" else task(row)
    rows=queue.list_tasks(token)
    if name=="list_tasks":
        return {"tasks":[task(r) for r in rows]}
    if name=="list_results":
        return {"results":[result(queue,token,r) for r in rows if r["execution_state"]=="COMPLETED"]}
    if name!="get_queue_status":
        raise ValueError()
    return dict(scope="self",window=queue.window(token) if dynamic else "LOCAL_CPU",
                counts=dict(Counter(r["execution_state"] for r in rows)),total=len(rows))


def invoke(queue,secret,name,args):
    a=queue.accounts
    token=Capability(_hash(secret),name=="submit_task")
    known=type(name) is str and name in TOOLS
    action=name if known else "invalid"
    rid=None
    try:
        validate(name,args)
        rid=args.get("request_id")
        valid=True
    except ValueError:
        valid=False
    with a.transaction() as db:
        now=int(a.now())
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='ai_grants'").fetchone():
            raise AccessDenied()
        g=Capability(token.digest).resolve(db,now)
        if db.execute("SELECT count(*) FROM ai_events WHERE actor=? AND at>? AND status='BEGIN'",
                      (g["id"],now-60)).fetchone()[0]>=PER_MINUTE:
            raise RequestConflict()
        _event(db,now,g,action,"BEGIN",rid)
    status="ERROR"
    try:
        if not valid:
            raise ValueError()
        if token.submit and not g["can_submit"]:
            raise AccessDenied()
        answer=_run(queue,token,name,args)
        status="OK"
        return dict(version=1,data=answer)
    except (ValueError,AccessDenied):
        status="DENIED"
        raise
    finally:
        with a.transaction() as db:
            _event(db,int(a.now()),g,action,status,rid)
