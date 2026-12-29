"""One-shot web admission for the isolated CPU pilot. Never installed as a worker API."""
from getpass import getpass
from pathlib import Path
import json
import os
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pilot as p
from pilot import require, digest, canonical, home, ROLE, CLUSTER, Journal, BindingAuthority
from mdqueue_core.accounts import AccessDenied, Accounts
from mdqueue_core.ledger import RequestConflict
from mdqueue_core.progress import read_progress
from mdqueue_core.samples import check_frame
from mdqueue_core.sample_queue import validate
from mdqueue_core.web import LocalServer

SIZE = {"explore": 6000000, "ordinary": 2000}
FINAL = ("COMPLETED", "FAILED", "BLOCKED")


def peer(c, who):
    uid = c["users"][who]
    return p.AuthenticatedPeer(digest(canonical([c["boot"], c["run"], c["image"], uid]).encode()))


class Registry(Accounts):
    def disable_member(self, bearer, user_id):
        # Serialized with dispatch intent. Already committed work is never cancelled.
        with self.transaction() as db:
            if self._principal(db, bearer).role != "admin":
                raise AccessDenied()
            require(type(user_id) is str)
            require(db.execute("UPDATE users SET enabled=0 WHERE user_id=? AND role='member'",
                               (user_id,)).rowcount == 1)
            db.execute("DELETE FROM sessions WHERE user_id=?", (user_id,))
            db.execute("UPDATE entries SET state='BLOCKED',reason='DISABLED' WHERE owner=? AND state='QUEUED'",
                       (user_id,))
            db.execute("UPDATE worker_grants SET state='REVOKED' WHERE state='ISSUED' AND binding_id IN "
                       "(SELECT binding_id FROM worker_bindings WHERE owner=?)", (user_id,))
            # A temporary disable followed by enable must not resurrect an old permission.
            db.execute("UPDATE worker_bindings SET active=0, version=version+1 WHERE owner=? AND active=1",
                       (user_id,))


class Dashboard:
    guest_dashboard = True
    registry = Registry

    def __init__(self, c, *, new=False):
        self.c = c
        require(c.get("dashboard") is True and c["case"]=="normal")
        require(len(set(c["users"].values()))==3 and c["users"]["ctl"]==os.getuid()!=0)
        self.root = home(c, "ctl")/"state"
        Journal._check_private(self.root, is_dir=True)
        flag = self.root/"bridge.lock"
        if new:
            require(not any(self.root.iterdir()))
            flag.touch(mode=0o600, exist_ok=False)
        Journal._check_private(flag, is_dir=False)
        self.accounts = self.registry(self.root)
        self.auth = BindingAuthority(self.accounts)
        with self.accounts.transaction() as db:
            if new:
                db.execute("CREATE TABLE instance(run TEXT PRIMARY KEY, phase TEXT, beat INTEGER)")
                db.execute("INSERT INTO instance VALUES(?,'OPEN',NULL)", (c["run"],))
                db.execute("""CREATE TABLE entries(
                    slot TEXT PRIMARY KEY, owner TEXT, request TEXT UNIQUE, label TEXT,
                    binding TEXT, version INTEGER, payload TEXT, created INTEGER,
                    state TEXT DEFAULT 'QUEUED', reason TEXT, updated INTEGER, step INTEGER,
                    observed INTEGER, saved INTEGER, resumed INTEGER, result BLOB, checksum TEXT)""")
                db.execute("""CREATE TABLE attempts(
                    role TEXT PRIMARY KEY, slot TEXT REFERENCES entries(slot), request TEXT UNIQUE,
                    payload TEXT, native TEXT UNIQUE, submitted TEXT, marker TEXT UNIQUE,
                    sent INTEGER NOT NULL DEFAULT 0)""")
            require(db.execute("SELECT run FROM instance").fetchone()[0] == c["run"])

    def ready(self):
        with self.accounts.transaction() as db:
            return db.execute("SELECT count(*) FROM entries WHERE state='QUEUED'").fetchone()[0]==3

    def assign(self, admin, names):
        require(len(names) == len(set(names)) == 2)
        with self.accounts.transaction() as db:
            self.auth._admin(db, admin)
            require(db.execute("SELECT phase FROM instance").fetchone()[0] == "OPEN")
            if self.c.get("node_mode"):
                operator=self.accounts._principal(db,admin).user_id
                require(db.execute("UPDATE site SET operator=? WHERE operator IS NULL",(operator,)).rowcount==1)
            owners = []
            for name in names:
                row = db.execute("SELECT user_id FROM users WHERE name=? AND role='member' AND enabled=1",
                                 (name,)).fetchone()
                require(row)
                owners.append(row[0])
            require(not db.execute("SELECT 1 FROM worker_bindings").fetchone())
            for who, owner in zip(("a", "b"), owners):
                self.auth._register(db, owner, CLUSTER, self.c["users"][who], peer(self.c, who))

    def _binding(self, db, bearer):
        owner = self.accounts._principal(db, bearer).user_id
        row = db.execute("SELECT * FROM worker_bindings WHERE owner=? AND cluster=? AND active=1",
                         (owner, CLUSTER)).fetchone()
        if row is None:
            return None, None
        who, = (k for k in ("a", "b") if self.c["users"][k] == row["uid"])
        require(row["fingerprint"] == peer(self.c, who).fingerprint)
        return self.auth._view(row), "explore" if who == "a" else "ordinary"

    def template(self, bearer):
        with self.accounts.transaction() as db:
            return self._binding(db, bearer)[1]

    def _check(self, db, bearer, label, sample, request=None):
        validate(label, "quick")
        b, expected = self._binding(db, bearer)
        if not b or sample != expected:
            raise ValueError("No matching template")
        used = {r[0] for r in db.execute("SELECT slot FROM entries")}
        for role in ("A" if sample == "explore" else "BC"):
            if role not in used and db.execute("SELECT phase FROM instance").fetchone()[0] == "OPEN":
                if request:
                    payload = digest(p.batch(self.c, role, request).encode())
                    now = int(time.time())
                    db.execute("""INSERT INTO entries(slot,owner,request,label,binding,version,payload,created,updated)
                                VALUES(?,?,?,?,?,?,?,?,?)""",
                               (role, b.owner, request, label, b.binding_id, b.version, payload, now, now))
                return {"total_steps": SIZE[sample], "sample": sample}
        raise RequestConflict()

    def preflight(self, bearer, label, sample):
        with self.accounts.transaction() as db:
            return self._check(db, bearer, label, sample)

    def submit(self, bearer, request, label, sample):
        Journal._request_id(request)
        if type(sample) is not str or sample not in SIZE:
            raise ValueError()
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            row = db.execute("SELECT * FROM entries WHERE request=?", (request,)).fetchone()
            if row:
                if (row["owner"], row["label"], row["slot"] == "A") != (owner, label, sample == "explore"):
                    raise RequestConflict()
            else:
                self._check(db, bearer, label, sample, request)
        return self.reconcile(bearer, request)

    def reconcile(self, bearer, request):
        Journal._request_id(request)
        for task in self.list_tasks(bearer):
            if task["request_id"] == request:
                return task
        raise AccessDenied()

    def result(self, bearer, request):
        Journal._request_id(request)
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            row = db.execute("SELECT result,checksum FROM entries WHERE owner=? AND request=? AND state='COMPLETED'",
                             (owner, request)).fetchone()
            if not row or not row[0] or digest(row[0]) != row[1]:
                raise AccessDenied()
            return row[0]

    def list_tasks(self, bearer):
        with self.accounts.transaction() as db:
            owner = self.accounts._principal(db, bearer).user_id
            phase, beat = db.execute("SELECT phase,beat FROM instance").fetchone()
            stale = phase == "HALT" or (phase == "RUN" and not 0 <= time.time() - beat < 90)
            tasks = []
            for r in db.execute("SELECT slot,request,label,state,reason,step,updated,created,observed,saved,resumed,checksum FROM entries WHERE owner=? ORDER BY slot", (owner,)):
                attempts = [dict(x) for x in db.execute(
                    "SELECT request,native,submitted FROM attempts WHERE slot=? ORDER BY role", (r["slot"],))]
                state, reason = r["state"], r["reason"]
                if stale and state not in FINAL:
                    state, reason = ("BLOCKED", "HOLD") if not attempts else ("UNKNOWN", "LOST")
                elif state == "QUEUED":
                    reason = "OPERATOR" if phase == "OPEN" else "SEQUENCE"
                sample = "explore" if r["slot"] == "A" or r["slot"].startswith("E") else "ordinary"
                receipt = "LOCAL" if not attempts else ("SLURM" if attempts[-1]["native"] else "UNCERTAIN")
                tasks.append(dict(request_id=r["request"], label=r["label"], sample=sample, receipt=receipt,
                    attempts=attempts, priority="exploration" if sample=="explore" else "normal",
                    execution_state=state, reason=reason, steps=r["step"], total_steps=SIZE[sample],
                    updated=r["updated"], created=r["created"], observed=r["observed"], saved=r["saved"],
                    resumed=r["resumed"], result_sha256=r["checksum"], submission_state=receipt))
                if self.c.get("dynamic"):
                    self.describe(db,r,tasks[-1])
            return tasks


def observe_artifact(c, role, msg, probe, a):
    """Only the owning guest agent can inspect its fixed workspace."""
    require(a.uid == os.getuid() == c["users"][ROLE[role]])
    root = home(c, ROLE[role])
    d = p.jobdir(c, role)
    require(d.resolve() == d)
    if msg["op"] == "clock":
        if role != "R":
            return None
        try:
            probe.running(a, d)
            clock = read_progress(d/"md.log")
            handoff = json.loads(msg["handoff"]["proof"])
            if (clock.clock_valid and clock.target_step == 6000000
                    and handoff["proof"]["step"] < clock.step < 6000000):
                return clock.step
        except (OSError, ValueError, RuntimeError, KeyError):
            pass
        return None
    require(role in ("B","C","R") and msg["op"] == "frame")
    begin, end = probe.finished(a)
    reader = p.NativeReader(c["gmx"], c["pin"], root/"scratch", timeout=60)
    fd = p.Workspace(root/"work")._open_dir(Path(d.name))
    try:
        with p._file(fd, "md.cpt") as (f, info):
            require(begin <= info.st_mtime_ns//10**9 <= end)
            final = reader("cpt", f)
        with p._file(fd, "md.tpr") as (f, _):
            tpr = reader("tpr", f)
        target = 6000000 if role == "R" else 2000
        require(tpr.complete and final.complete and tpr.atoms == final.atoms == 64
                and tpr.initial_step == 0 and tpr.nsteps == final.step == target)
        p._validate_outputs(fd, final.outputs, p._OutputSet(("md.log","md.xtc","md.edr")))
        from mdqueue_core.segment_log import _FATAL
        for name in ("md.log", "stderr-"+msg["request"]+".log"):
            with p._file(fd,name) as (f,info):
                require(0 < info.st_size <= 64 << 20)
                stream = os.pread(f, info.st_size, 0)
                require(len(stream)==info.st_size and not _FATAL.search(stream))
        with p._file(fd, "md.gro") as (f, info):
            require(0 < info.st_size <= 8192 and begin <= info.st_mtime_ns//10**9 <= end)
            data = os.pread(f, info.st_size, 0)
            require(len(data) == info.st_size)
            check_frame(data)
        return data.decode("ascii")
    finally:
        os.close(fd)


class WebTrial(p.Trial):
    """Reuse the pilot dispatch, registration, pause, drain and one-shot resume."""
    def __init__(self, c, sockets, report, admin, *, board=None):
        self.c, self.sockets, self.report, self.admin = c, sockets, report, admin
        self.root = home(c, "ctl")/"state"
        self.probe = p.SlotProbe(p.BIN, self.root)
        self.board = board or Dashboard(c)
        self.acc, self.auth = self.board.accounts, self.board.auth
        self.gate = p.PriorityGate(self.auth, enabled=True)
        self.tasks, self.times, self.peers, self.bindings = {}, {}, {}, {}
        self.last_clock = 0
        with self.acc.transaction() as db:
            self.auth._admin(db, admin)
            if c.get("node_mode"):
                require(db.execute("SELECT phase FROM instance").fetchone()[0]=="RUN")
                require(db.execute("SELECT 1 FROM cycles WHERE logical=? AND state='RUN'",(c["cycle"],)).fetchone())
            else:
                require(db.execute("UPDATE instance SET phase='RUN',beat=? WHERE phase='OPEN'",
                                   (int(time.time()),)).rowcount == 1)
            for who in ("a","b"):
                uid = p.peer_uid(sockets[who])
                require(uid == c["users"][who] and uid != os.getuid())
                self.peers[who] = peer(c, who)
            for role in (c.get("first_role","A"),) if c.get("dynamic") else "ABC":
                r = self.check(db, role)
                self.tasks[role] = self.task(role, r["request"])
            self.logical = self.tasks[c.get("first_role","A")]["request"]

    def check(self, db, role):
        r = db.execute("SELECT * FROM entries WHERE slot=?", (role,)).fetchone()
        require(r and r["state"] not in FINAL)
        b = self.auth._row(db, r["binding"])
        who = p.owner(self.c,role)
        require(b["active"] and b["cluster"] == CLUSTER and b["uid"] == self.c["users"][who])
        require(b["version"] == r["version"] and b["owner"] == r["owner"])
        require(self.auth._peer_matches(b, self.peers[who]))
        require(db.execute("SELECT 1 FROM users WHERE user_id=? AND role='member' AND enabled=1",
                           (b["owner"],)).fetchone())
        require(r["payload"] == digest(p.batch(self.c, role, r["request"]).encode()))
        self.bindings[who] = self.auth._view(b)
        return r

    def authorize(self, role, b, req, payload):
        with self.acc.transaction() as db:
            r = self.check(db, role)
            require(r["state"] == "QUEUED" and r["request"] == req and r["payload"] == digest(payload))
            return self.auth._issue(db, r["owner"], b.binding_id, req, "submit", r["payload"])

    def send_request(self, role, op, extra):
        if op == "submit":
            # Burn the send permission durably before touching the socket.
            req = self.tasks[role]["request"]
            with self.acc.transaction() as db:
                phase, beat = db.execute("SELECT phase,beat FROM instance").fetchone()
                require(phase=="RUN" and 0 <= time.time()-beat < 90)
                require(db.execute("""UPDATE attempts SET sent=1 WHERE role=? AND request=?
                        AND native IS NULL AND sent=0""", (role, req)).rowcount==1)
            # Check again and serialize the actual send with deactivation.
            with self.acc.transaction() as db:
                r = self.check(db, "A" if role=="R" else role)
                require(r["state"] == "DISPATCH")
                require(db.execute("SELECT 1 FROM attempts WHERE role=? AND request=? AND sent=1 AND native IS NULL",
                                   (role, req)).fetchone())
                if role=="R":
                    p._claimed(db, self.h)
                    p._drained(db, CLUSTER)
                return super().send_request(role, op, extra)
        return super().send_request(role, op, extra)

    def before_pause(self, db):
        for role in ("B","C"):
            require(self.check(db,role)["state"] == "QUEUED")

    def before_go(self, db, role):
        self.check(db,"A" if role=="R" else role)

    def observe(self, role):
        now = time.monotonic()
        if now - self.last_clock < 2:
            return
        self.last_clock = now
        step = self.call(role, "clock") if role == "R" else None
        with self.acc.transaction() as db:
            at = int(time.time())
            db.execute("UPDATE instance SET beat=?", (at,))
            if step is not None:
                require(type(step) is int and 0 < step < SIZE["explore"])
                db.execute("""UPDATE entries SET step=?,observed=?,updated=? WHERE slot='A'
                    AND state='RESUME_CHECK' AND saved < ? AND step < ?""", (step, at, at, step, step))

    def event(self, stage, **e):
        super().event(stage, **e)
        role = e.get("role", "A")
        slot = "A" if role=="R" else role
        now = int(time.time())
        # Agent errors are followed by the controller halt event.
        if stage == "agent_refused":
            return
        with self.acc.transaction() as db:
            db.execute("UPDATE instance SET beat=?", (now,))

            def set_state(status, reason=None):
                db.execute("UPDATE entries SET state=?,reason=?,updated=? WHERE slot=?",
                           (status, reason, now, slot))

            if stage == "dispatch_intent":
                self.check(db, slot)
                payload = digest(p.batch(self.c, role, e["request"]).encode())
                db.execute("INSERT INTO attempts(role,slot,request,payload) VALUES(?,?,?,?)",
                           (role, slot, e["request"], payload))
                set_state("DISPATCH")
            elif stage == "registered":
                changed = db.execute("""UPDATE attempts SET native=?,submitted=?,marker=?
                      WHERE role=? AND request=? AND payload=? AND native IS NULL AND sent=1""",
                      (e["native"],e["submit"],e["marker"],role,e["request"],e["template_sha256"]))
                require(changed.rowcount == 1)
                set_state("ACCEPTED")
            elif stage == "batch_entered":
                set_state("RESUME_CHECK" if role=="R" else "RUNNING")
            elif stage == "pause_requested":
                set_state("YIELD_REQUESTED")
            elif stage == "verified_pause":
                db.execute("UPDATE entries SET saved=?,step=?,observed=? WHERE slot='A'",
                           (e["step"],e["step"],now))
                set_state("PAUSED","ORDINARY")
            elif stage == "terminal_and_released":
                if e["state"] == "FAILED":
                    set_state("FAILED")
                else:
                    set_state("VERIFYING")
                if role == "C":
                    db.execute("UPDATE entries SET reason='RECHECK' WHERE slot='A' AND state='PAUSED'")
            elif stage == "verified_resume":
                require(e["epoch"] == 2 and e["logical"] == self.logical)
                require(db.execute("UPDATE entries SET resumed=? WHERE slot='A' AND saved=?",
                                   (e["start_step"],e["start_step"])).rowcount == 1)
            elif stage == "negative_pass":
                set_state("BLOCKED","MISSING")
            elif stage == "blocked":
                db.execute("UPDATE instance SET phase='HALT'")

        if ((stage=="terminal_and_released" and role not in ("A","R") and e["state"]=="COMPLETED")
                or stage=="verified_resume"):
            role = "R" if stage=="verified_resume" else role
            self.publish(role,slot,now)

    def publish(self,role,slot,now):
        data = self.call(role, "frame").encode("ascii")
        total = self.frame_target(role,data)
        with self.acc.transaction() as db:
            require(db.execute("""UPDATE entries SET result=?,checksum=?,step=?,observed=?,updated=?,
                    state='COMPLETED',reason=NULL WHERE slot=? AND state='VERIFYING'""",
                (data,digest(data),total,now,now,slot)).rowcount == 1)

    def frame_target(self,role,data):
        check_frame(data)
        return SIZE["explore" if role=="R" else "ordinary"]

    def run(self):
        super().run()
        with self.acc.transaction() as db:
            require(db.execute("SELECT count(*) FROM entries WHERE state='COMPLETED'").fetchone()[0]==3)
            db.execute("UPDATE instance SET phase='DONE'")


def audit_worker(c, who, msg):
    """No Journal initializer, status mutation or dispatch-capable transport."""
    import sqlite3
    role, request = msg["role"], Journal._request_id(msg["request"])
    require(p.owner(c,role) == who and os.getuid() == c["users"][who])
    directory = home(c, who)/"journal"
    Journal._check_private(directory, is_dir=True)
    path = directory/"journal.sqlite3"
    Journal._check_private(path, is_dir=False)
    tr = p.Fixed(c, role, request)
    adapter = p.SlurmAdapter(CLUSTER, tr.owner, tr, None)
    db = sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)
    try:
        row = db.execute("SELECT marker,native_id,digest FROM submissions WHERE scope=? AND request_id=?",
                         (adapter.scope, request)).fetchone()
        if not row:
            return {"status":"NO_RESERVATION"}
        marker, old, payload = row
        require(payload == digest(p.batch(c,role,request).encode()))
        if role != "R":
            binding = msg["binding"]
            require(binding["uid"]==os.getuid() and binding["cluster"]==CLUSTER)
            reserved=db.execute("""SELECT binding_id,version,payload_sha256 FROM work_reservations
                WHERE scope=? AND request_id=?""",(adapter.scope,request)).fetchone()
            require(reserved==(binding["binding_id"],binding["version"],payload))
        else:
            lease=db.execute("SELECT epoch,payload FROM pilot_lease WHERE scope=? AND request=?",
                             (adapter.scope,request)).fetchone()
            require(lease==(2,payload))
        matches = adapter.lookup(marker)
        if len(matches) != 1 or old not in (None, matches[0].native_id):
            return {"status":"REVIEW"}
        return {"status":"MATCH_ONLY","native":matches[0].native_id}
    finally:
        db.close()


if __name__ == "__main__":
    raise SystemExit("Use node.py on a configured offline CPU node.")
