"""Bounded recurring single-slot queue on a dedicated CPU node."""
import json
import os
import time
import uuid

import bridge as b
from mdqueue_core import research
import dynamic as d
import pilot as p
from mdqueue_core.accounts import AccessDenied
from mdqueue_core.ledger import Journal, RequestConflict
from mdqueue_core.priority_gate import _drained
from mdqueue_core.slot_probe import require

HARD = {"atoms": 4096, "steps": 2000000, "atom_steps": 200000000, "jobs": 128}


# A separate node configuration. No live conversion or mixed profiles.
ORDINARY = {"atoms": 10240, "steps": 200000, "atom_steps": 2048000000, "jobs": 16}


def limits(config):
    vals = config["limits"]
    large = "ordinary_threads" in config
    if large:
        require(type(config["ordinary_threads"]) is int and config["ordinary_threads"] in (2,4))
    bounds = ORDINARY if large else HARD
    if "research" in config:
        research.policy(config)
        bounds = research.MAXIMA
    require(type(vals) is dict and set(vals)==set(bounds))
    require(all(type(vals[k]) is int and 0 < vals[k] <= v for k,v in bounds.items()))
    require(type(config["minutes"]) is int and 2 <= config["minutes"] <= (360 if "research" in config else 60 if large else 10))


def allocation_evidence(config, job, cpus, affinity, memory, disk):
    limits(config)
    threads = config["ordinary_threads"]
    require(cpus == str(threads) and affinity == set(range(threads)))
    require(job["NumCPUs"] == job["CPUs/Task"] == str(threads))
    require(job["NumTasks"]=="1" and job["MinMemoryNode"] in ("2048M","2G"))
    minutes = config["minutes"]
    require(job["TimeLimit"] == f"{minutes//60:02d}:{minutes%60:02d}:00")
    require(memory == (2 << 30) and disk >= (4 << 30))


def batch_budget(config, allocation, probe, directory):
    """Check live allocation and ancestor hard memory caps before .started."""
    import resource
    from pathlib import Path
    from mdqueue_core.slot_probe import _properties
    limits(config)
    group = p._group(Path("/proc/self"))
    p.job_group(group, allocation.native)
    mount = Path("/sys/fs/cgroup")
    here = mount/group.lstrip("/")
    require(here.resolve(strict=True)==here and here.is_relative_to(mount))
    caps = []
    while here != mount:
        value = (here/"memory.max").read_text().strip()
        if value != "max":
            caps.append(int(value))
        here = here.parent
    require(caps)
    probe.running(allocation,directory)
    line = probe(("scontrol","--oneliner","show","job",allocation.native))
    job = _properties(line)
    # Parse the slash field separately. Missing or duplicate values are refused.
    task, = [v.split("=",1)[1] for v in line.split() if v.startswith("CPUs/Task=")]
    job["CPUs/Task"] = task
    require(job["JobId"]==allocation.native and job["SubmitTime"]==allocation.submit
            and job["JobName"]==allocation.marker and job["JobState"]=="RUNNING"
            and job["NodeList"]==allocation.node and job["WorkDir"]==str(directory))
    fs = os.statvfs(directory)
    allocation_evidence(config,job,os.environ.get("SLURM_CPUS_PER_TASK"),
                        os.sched_getaffinity(0),min(caps),fs.f_bavail*fs.f_frsize)
    ceiling_mib = 256
    if "research" in config:
        r = config["research"]
        require(research.volume(directory.parent.parent,r)==directory.stat().st_dev)
        ceiling_mib = r["file_mib"]
    for kind,cap in ((resource.RLIMIT_CORE,0),(resource.RLIMIT_FSIZE,ceiling_mib<<20)):
        soft,hard=resource.getrlimit(kind)
        ceiling=min([cap]+[n for n in (soft,hard) if n!=resource.RLIM_INFINITY])
        resource.setrlimit(kind,(ceiling,ceiling))


class Queue(d.Board):
    recurring = True

    def __init__(self, c, *, new=False):
        limits(c)
        require(c["node_mode"] is True)
        # A fresh database only. No migration or mutation of a trial ledger.
        if new:
            b.Dashboard.__init__(self,c,new=True)
            with self.accounts.transaction() as db:
                db.execute("""CREATE TABLE single_resume(
                    logical TEXT, epoch INTEGER, request TEXT UNIQUE, action TEXT UNIQUE, cluster TEXT,
                    directory TEXT, proof TEXT, state TEXT CHECK(state IN ('READY','CLAIMED','VERIFIED')),
                    PRIMARY KEY(logical,epoch), UNIQUE(cluster,directory))""")
                db.execute("CREATE TABLE site(pin TEXT PRIMARY KEY, operator TEXT)")
                db.execute("INSERT INTO site VALUES(?,NULL)", (p.digest(p.canonical(c).encode()),))
                db.execute("""CREATE TABLE cycles(logical TEXT PRIMARY KEY, started_ns INTEGER,
                            finished_ns INTEGER, kind TEXT, state TEXT)""")
            self.gate = d.PriorityGate(self.auth)
            self.setup_catalog(c)
            with self.accounts.transaction() as db:
                db.execute("CREATE TABLE admission_control(closed INTEGER CHECK(closed IN (0,1)))")
                db.execute("INSERT INTO admission_control VALUES(0)")
                db.execute("CREATE TABLE available(id TEXT PRIMARY KEY REFERENCES catalog(id))")
        else:
            super().__init__(c)
        with self.accounts.transaction() as db:
            require(db.execute("SELECT pin FROM site").fetchone()[0] == p.digest(p.canonical(c).encode()))

    def catalog(self,sockets):
        # Invoked with the controller lease. Recheck under the same write lock
        # as admission after the potentially slow, identity-bound native scans.
        inventories = self.scan(sockets)
        with self.accounts.transaction() as db:
            require(db.execute("SELECT phase FROM instance").fetchone()[0]=="OPEN")
            require(db.execute("SELECT stage FROM window").fetchone()[0] in ("SETUP","READY"))
            require(not db.execute("SELECT 1 FROM entries WHERE state!='COMPLETED'").fetchone())
            _drained(db,p.CLUSTER)
            db.execute("DELETE FROM available")
            for who,specs in inventories.items():
                binding = db.execute("SELECT * FROM worker_bindings WHERE uid=? AND cluster=? AND active=1",
                                     (self.c["users"][who],p.CLUSTER)).fetchone()
                require(binding and self.auth._peer_matches(binding,b.peer(self.c,who)))
                for spec in specs:
                    key = binding["binding_id"],binding["version"],p.canonical(spec)
                    row = db.execute("SELECT id FROM catalog WHERE binding=? AND version=? AND spec=?",key).fetchone()
                    ident = row[0] if row else p.ident()
                    if not row:
                        db.execute("INSERT INTO catalog VALUES(?,?,?,?)",(ident,*key))
                    db.execute("INSERT INTO available VALUES(?)",(ident,))
            require(db.execute("SELECT 1 FROM available").fetchone())
            db.execute("UPDATE window SET stage='READY'")

    def maintenance(self,closed):
        # Controller UID only. Keeps existing requests intact. Never heals HALT.
        require(type(closed) is bool and os.getuid()==self.c["users"]["ctl"])
        with self.accounts.transaction() as db:
            if not closed:
                require(db.execute("SELECT phase FROM instance").fetchone()[0]=="OPEN")
                require(db.execute("SELECT stage FROM window").fetchone()[0]=="READY")
                require(not db.execute("SELECT 1 FROM entries WHERE state NOT IN ('QUEUED','COMPLETED')").fetchone())
            db.execute("UPDATE admission_control SET closed=?",(int(closed),))

    def status(self,db):
        phase,beat = db.execute("SELECT phase,beat FROM instance").fetchone()
        stage, = db.execute("SELECT stage FROM window").fetchone()
        if phase=="HALT" or (phase=="RUN" and not 0<=time.time()-beat<90):
            return "HALT"
        if db.execute("SELECT closed FROM admission_control").fetchone()[0]:
            return "MAINTENANCE"
        cap = self.c["limits"]["jobs"]
        if "research" in self.c:
            # Reserve until ledger retirement, including completed and uncertain work.
            r = self.c["research"]
            cap = min(cap,(r["volume_mib"]-4096)//r["task_mib"])
        if db.execute("SELECT count(*) FROM entries").fetchone()[0]>=cap:
            return "CAPACITY"
        if phase=="OPEN" and stage=="READY":
            return "AVAILABLE"
        if phase=="RUN" and stage=="ACCEPTING":
            return "AVAILABLE"
        return stage

    def window(self,token):
        with self.accounts.transaction() as db:
            if not self._binding(db,token)[0]:
                return "UNBOUND"
            return self.status(db)

    def admit(self,db,token,label,input_id,priority,request=None):
        if self.status(db)!="AVAILABLE":
            raise RequestConflict()
        b.validate(label,"quick")
        Journal._request_id(input_id)
        binding,_ = self._binding(db,token)
        if not binding:
            raise AccessDenied()
        who, = (s for s in ("a","b") if self.c["users"][s]==binding.uid)
        record = db.execute("SELECT spec FROM catalog JOIN available USING(id) WHERE id=? AND binding=? AND version=?",
                            (input_id,binding.binding_id,binding.version)).fetchone()
        if not record:
            raise AccessDenied()
        spec = d.checked(json.loads(record[0]),self.c["limits"])
        require(priority in ("normal","exploration"))
        if priority=="exploration" and ("ordinary_threads" in self.c or who!=self.c["lead"]):
            raise AccessDenied()
        if request:
            if db.execute("SELECT 1 FROM attempts WHERE request=?",(request,)).fetchone():
                raise RequestConflict()
            normal = priority=="normal"
            slot = ("N"+who if normal else "E")+uuid.UUID(request).hex
            payload = p.digest(p.batch(dict(self.c,cycle=request),slot if normal else "A",request).encode())
            now = int(time.time())
            db.execute("""INSERT INTO entries(slot,owner,request,label,binding,version,payload,created,updated)
                       VALUES(?,?,?,?,?,?,?,?,?)""",(slot,binding.owner,request,label,binding.binding_id,
                       binding.version,payload,now,now))
            db.execute("INSERT INTO selection VALUES(?,?,?,?)",(slot,input_id,record[0],time.time_ns()))
            if normal:
                self.gate._admit(db,p.CLUSTER,request)
        return dict(total_steps=spec["steps"],sha256=spec["digest"],atoms=spec["atoms"])

    def list_tasks(self,token):
        rows = super().list_tasks(token)
        stopped = self.window(token)=="HALT"
        for task in rows:
            if task["execution_state"]=="QUEUED":
                task.update(reason="INTERRUPTED" if stopped else "FIFO",waiting_for_review=stopped)
        return rows

    def lock_lost(self):
        # Called only after acquiring the exclusive controller lock. Never reset RUN to OPEN.
        with self.accounts.transaction() as db:
            db.execute("UPDATE instance SET phase='HALT' WHERE phase IN ('RUN','DONE')")
            db.execute("UPDATE cycles SET state='HALT' WHERE state='RUN'")
            phase, = db.execute("SELECT phase FROM instance").fetchone()
        require(phase=="OPEN")

    @staticmethod
    def move(db, old, new):
        db.execute("PRAGMA defer_foreign_keys=ON")
        for table in ("selection","entries"):
            require(db.execute("UPDATE "+table+" SET slot=? WHERE slot=?",(new,old)).rowcount==1)
        db.execute("UPDATE attempts SET slot=? WHERE slot=?",(new,old))

    def claim(self,admin):
        with self.accounts.transaction() as db:
            self.auth._admin(db,admin)
            require(db.execute("SELECT phase FROM instance").fetchone()[0]=="OPEN")
            require(db.execute("SELECT stage FROM window").fetchone()[0]=="READY")
            require(not db.execute("SELECT 1 FROM entries WHERE state NOT IN ('COMPLETED','QUEUED')").fetchone())
            require(not db.execute("SELECT 1 FROM single_resume WHERE state!='VERIFIED'").fetchone())
            head = db.execute("""SELECT slot,request FROM entries WHERE state='QUEUED'
                              ORDER BY slot LIKE 'E%',rowid LIMIT 1""").fetchone()
            if not head:
                _drained(db,p.CLUSTER)
                return None
            slot,request = head
            ordinary = slot.startswith("N")
            require(ordinary or "ordinary_threads" not in self.c)
            if ordinary:
                require(db.execute("SELECT request FROM ordinary_admission WHERE finished IS NULL ORDER BY rowid LIMIT 1").fetchone()[0]==request)
            else:
                _drained(db,p.CLUSTER)
                require(slot=="E"+uuid.UUID(request).hex)
                self.move(db,slot,"A")
                slot="A"
            db.execute("INSERT INTO cycles VALUES(?,?,NULL,?,'RUN')",
                       (request,time.time_ns(),"normal" if ordinary else "exploration"))
            db.execute("UPDATE window SET stage=?",("ACCEPTING" if ordinary else "ARMED",))
            db.execute("UPDATE instance SET phase='RUN',beat=?",(int(time.time()),))
        return dict(self.c,cycle=request,first_role=slot)

    def complete(self,cycle):
        with self.accounts.transaction() as db:
            require(db.execute("SELECT phase FROM instance").fetchone()[0]=="DONE")
            _drained(db,p.CLUSTER)
            if cycle["first_role"]=="A":
                req=cycle["cycle"]
                row=db.execute("SELECT state,saved,resumed,step FROM entries WHERE slot='A' AND request=?",(req,)).fetchone()
                require(row and row["state"]=="COMPLETED" and row["saved"]==row["resumed"])
                if row["saved"] is not None:
                    require(0<row["saved"]<row["step"])
                    # The old claim and proof remain permanently indexed. Only an observed,
                    # published, settled epoch can stop occupying the active claim index.
                    require(db.execute("""UPDATE single_resume SET state='VERIFIED'
                        WHERE logical=? AND epoch=2 AND state='CLAIMED' AND request IN (
                        SELECT o.request FROM resume_observed o JOIN attempts a USING(request)
                        WHERE a.slot='A' AND a.role='R' AND a.sent=1 AND a.native IS NOT NULL AND o.step=?)""",
                        (req,row["step"])).rowcount==1)
                archived = "E"+uuid.UUID(req).hex
                self.move(db,"A",archived)
                db.execute("UPDATE attempts SET role=role||? WHERE slot=? AND role IN ('A','R')",(archived,archived))
            require(not db.execute("SELECT 1 FROM single_resume WHERE state!='VERIFIED'").fetchone())
            require(not db.execute("SELECT 1 FROM entries WHERE state!='COMPLETED' AND NOT (state='QUEUED' AND slot LIKE 'E%')").fetchone())
            require(db.execute("UPDATE cycles SET state='DONE',finished_ns=? WHERE logical=? AND state='RUN'",
                               (time.time_ns(),cycle["cycle"])).rowcount==1)
            db.execute("UPDATE window SET stage='READY'")
            db.execute("UPDATE instance SET phase='OPEN',beat=NULL")


class Cycle(d.DynamicTrial):
    def __init__(self,q,cycle,sockets,report,admin):
        b.WebTrial.__init__(self,cycle,sockets,report,admin,board=q)
        require(self.logical==cycle["cycle"])

    def run(self):
        if self.c["first_role"]=="A":
            return super().run()
        self.probe.idle(p.Allocation(p.CLUSTER,p.NODE,self.c["users"]["a"],"1",
                                    "mdq-"+uuid.uuid4().hex,"2025-01-01T00:00:00"))
        self.event("normal_cycle",logical=self.logical)
        end=None
        while True:
            with self.acc.transaction() as db:
                rows=self.pending(db)
                if not rows:
                    _drained(db,p.CLUSTER)
                    require(db.execute("UPDATE instance SET phase='DONE' WHERE phase='RUN'").rowcount==1)
                    db.execute("UPDATE window SET stage='DONE'")
                    return
                role=rows[0][1]
            self.start(role)
            self.finish(role,self.c["minutes"]*60+50)
            require(end is None or end<=self.times[role][0])
            self.gate.settle(self.tasks[role]["request"],self.probe)
            end=self.times[role][1]


def advance(q,sockets,admin):
    try:
        cycle = q.claim(admin)
        if cycle is None:
            return False
        path = q.root/(cycle["cycle"]+".events")
        with path.open("x") as report:
            trial=Cycle(q,cycle,sockets,report,admin)
            trial.run()
            q.complete(cycle)
    except BaseException:
        with q.accounts.transaction() as db:
            db.execute("UPDATE instance SET phase='HALT'")
            db.execute("UPDATE cycles SET state='HALT' WHERE state='RUN'")
        raise
    return True
