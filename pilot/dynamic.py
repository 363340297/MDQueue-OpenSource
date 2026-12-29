"""One exclusive disposable CPU slot, one exploration, a bounded live arrival window.

Only the fixed, locked-down, non-login guest agents may read TPR bytes. HTTP
has no path, launch, signal, control or identity selection operation.
"""
import json
import os
import re
import time
import uuid

import pilot as p
from mdqueue_core import research
import bridge as b
from mdqueue_core.accounts import AccessDenied
from mdqueue_core.intake import inspect, contents, folder, identity, validate_frame
from mdqueue_core.ledger import Journal, RequestConflict
from mdqueue_core.priority_gate import PriorityGate, _drained, _enrolled
from mdqueue_core.progress import read_progress
from mdqueue_core.segment_log import _FATAL
from mdqueue_core.slot_probe import require

LIMIT = 8
SAFE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,39}\.tpr")


def checked(spec, limits=None):
    require(type(spec) is dict and set(spec)=={"name","digest","atoms","steps","inbox","work"})
    require(SAFE.fullmatch(spec["name"]) and re.fullmatch("[0-9a-f]{64}",spec["digest"]))
    require(all(re.fullmatch("[0-9]+-[0-9]+",spec[k]) for k in ("inbox","work")))
    require(type(spec["atoms"]) is int and 1<=spec["atoms"]<=(512 if limits is None else limits["atoms"]))
    require(type(spec["steps"]) is int and 1<=spec["steps"]<=(2000000 if limits is None else limits["steps"]))
    require(spec["steps"]*spec["atoms"]<=(200000000 if limits is None else limits["atom_steps"]))
    return spec


def local(c,who):
    require(c.get("dynamic") is True and who in ("a","b")
            and os.getuid()==os.geteuid()==c["users"][who]!=0)
    root = p.home(c,who)
    return root,p.NativeReader(c["gmx"],c["pin"],root/"scratch",timeout=30)


def read_source(root,reader,name,limits=None,*,ordinary=False,budget=None):
    require(SAFE.fullmatch(name))
    inbox = identity(root/"inbox")
    with folder(root/"inbox",inbox) as d, p._file(d,name) as (fd,s):
        require(not s.st_mode & 0o077)
        if budget is None:
            raw = contents(fd,s)
            meta = inspect(reader,fd,ordinary=ordinary)
            require(raw==contents(fd,s))
            digest = p.digest(raw)
        else:
            raw = None
            digest = research.fingerprint(fd,s)
            meta = inspect(reader,fd,ordinary=ordinary,research=budget)
            require(digest==research.fingerprint(fd,s))
    return checked(dict(name=name,digest=digest,atoms=meta.atoms,steps=meta.nsteps,
                        inbox=inbox,work=identity(root/"work")),limits),raw


def inventory(c,who):
    root,reader = local(c,who)
    with folder(root/"inbox",identity(root/"inbox")) as d:
        names = sorted(os.listdir(d))
        require(len(names)<=8 and (names or c.get("node_mode")))
        return [read_source(root,reader,name,c.get("limits"),ordinary="ordinary_threads" in c,budget=c.get("research"))[0] for name in names]


def materialize(c,who,msg):
    root,reader = local(c,who)
    role = msg["role"]
    spec = checked(msg["spec"],c.get("limits"))
    require(p.owner(c,role)==who and role!="R")
    actual,raw = read_source(root,reader,spec["name"],c.get("limits"),ordinary="ordinary_threads" in c,budget=c.get("research"))
    require(actual==spec)
    if "research" in c:
        research.volume(root,c["research"])
    path = p.jobdir(c,role)
    with folder(root/"work",spec["work"]) as parent:
        os.mkdir(path.name,0o700,dir_fd=parent)
        key = identity(path)
        with folder(path,key) as d:
            require(not os.listdir(d))
            with os.fdopen(os.open("md.tpr",os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,
                                   0o400,dir_fd=d),"wb") as dest:
                if "research" in c:
                    with folder(root/"inbox",spec["inbox"]) as src, p._file(src,spec["name"]) as (f,s):
                        require(not s.st_mode & 0o077 and research.fingerprint(f,s,dest)==spec["digest"])
                else:
                    dest.write(raw)
                dest.flush()
                os.fsync(dest.fileno())
            with p._file(d,"md.tpr") as (fd,s):
                if "research" in c:
                    require(research.fingerprint(fd,s)==spec["digest"])
                else:
                    require(contents(fd,s)==raw)
            os.fsync(d)
        os.fsync(parent)
    return dict(input=spec["digest"],directory=key)


def workspace_check(c,who,msg,*,launch=False):
    root,reader = local(c,who)
    role = msg["role"]
    spec = checked(msg["spec"],c.get("limits"))
    path = p.jobdir(c,role)
    require(p.owner(c,role)==who and msg["input"]==spec["digest"])
    with folder(root/"work",spec["work"]), folder(path,msg["directory"]) as d:
        with p._file(d,"md.tpr") as (fd,s):
            require((research.fingerprint(fd,s) if "research" in c else p.digest(contents(fd,s)))==msg["input"])
            if launch:
                tpr = inspect(reader,fd,ordinary="ordinary_threads" in c,research=c.get("research"))
                require((tpr.atoms,tpr.nsteps)==(spec["atoms"],spec["steps"]))
        if role!="R":
            extra = set(os.listdir(d))-{"md.tpr"}
            if launch:
                native = msg["allocation"]["native"]
                require(extra<={f"slurm-{native}.out",f"slurm-{native}.err"})
                for name in extra:
                    with p._file(d,name) as (_,s):
                        require(not s.st_size)
            else:
                require(not extra)
        if role=="A":
            if "origin" in msg:
                require(msg["origin"]["input_sha256"]==spec["digest"])
        elif role=="R":
            doc = json.loads(msg["handoff"]["proof"])
            require(doc["origin"]["input_sha256"]==spec["digest"] and
                    doc["proof"]["target_step"]==spec["steps"] and doc["directory"]==p._inode(d))


def verified_threads(stderr, threads):
    require(type(threads) is int and threads in (2,4))
    rows = re.findall(rb"(?m)^Using +([0-9]+) OpenMP threads?[^\n]*$", stderr)
    require(rows == [str(threads).encode("ascii")])


def observe(c,who,msg):
    root = p.home(c,who)
    role,request = msg["role"],msg["request"]
    a = p.Allocation(**msg["allocation"])
    require(a.uid==c["users"][who]==os.getuid())
    probe = p.SlotProbe(p.BIN,root)
    w = p.worker(c,role,request,p.Binding(**msg["binding"]))
    row = w.journal.get(request)
    require((row.state,row.native_id,row.marker)==("SUBMITTED",a.native,a.marker))
    spec = checked(msg["spec"],c.get("limits"))
    path = p.jobdir(c,role)
    require(identity(path)==msg["directory"] and identity(root/"work")==spec["work"])
    if msg["op"]=="clock":
        try:
            probe.running(a,path)
            clock = read_progress(path/"md.log")
            base = json.loads(msg["handoff"]["proof"])["proof"]["step"] if role=="R" else 0
            if clock.clock_valid and clock.target_step==spec["steps"] and base<clock.step<spec["steps"]:
                return clock.step
        except (OSError,ValueError,RuntimeError,KeyError):
            pass
        return None
    require(msg["op"]=="frame")
    begin,end = probe.finished(a)
    require(w.adapter.lookup(a.marker)==[p.Receipt(a.marker,a.native)])
    if role=="A":
        require(p.get(root/(request+".natural"))==dict(native=a.native,code=0))
        with w.journal._transaction() as db:
            require(db.execute("SELECT 1 FROM controlled_segments WHERE request=? AND status='NATURAL' "
                               "AND action IS NULL",(request,)).fetchone())
    _,reader = local(c,who)
    with folder(path,msg["directory"]) as d:
        with p._file(d,"md.tpr") as (f,s):
            require((research.fingerprint(f,s) if "research" in c else p.digest(contents(f,s)))==msg["input"]==spec["digest"])
            tpr = inspect(reader,f,ordinary="ordinary_threads" in c,research=c.get("research"))
        with p._file(d,"md.cpt") as (f,s):
            require(begin<=s.st_mtime_ns//10**9<=end)
            if "ordinary_threads" in c:
                require(0 < s.st_size <= (research.CPT if "research" in c else 16 << 20))
            final = reader("cpt",f)
        require(final.complete and final.step==tpr.nsteps==spec["steps"]
                and final.atoms==tpr.atoms==spec["atoms"])
        p._validate_outputs(d,final.outputs,p._OutputSet(("md.log","md.xtc","md.edr")))
        if "research" in c:
            research.bytes_used(d,c["research"])
        for name in ("md.log","stderr-"+request+".log"):
            with p._file(d,name) as (f,s):
                if "research" in c:
                    require(begin<=s.st_mtime_ns//10**9<=end)
                    research.log(f,s,c["ordinary_threads"],name!="md.log")
                    continue
                data = contents(f,s,64<<20)
                require(begin<=s.st_mtime_ns//10**9<=end and not _FATAL.search(data))
                if name=="md.log":
                    require(b"Finished mdrun" in data)
                elif "ordinary_threads" in c:
                    verified_threads(data,c["ordinary_threads"])
        with p._file(d,"md.gro") as (f,s):
            require(begin<=s.st_mtime_ns//10**9<=end)
            if "research" in c:
                research.gro(f,s.st_size,spec["atoms"])
                return b"".join(research.blocks(f,s.st_size,research.FRAME)).decode("ascii")
            frame = contents(f,s,800000 if c.get("node_mode") else 40000)
            require(all(x==10 or 32<=x<127 for x in frame) and b'\\' not in frame and b'"' not in frame)
            return validate_frame(frame,spec["atoms"]).decode("ascii")


def handle(c,who,msg):
    action = msg["op"]
    if action=="live":
        require(msg["role"]=="A")
        root = p.home(c,who)
        a = p.Allocation(**msg["allocation"])
        if (root/(msg["request"]+".natural")).exists():
            return True,False
        p.SlotProbe(p.BIN,root).running(a,p.jobdir(c,"A"))
        return True,True
    if action=="natural":
        require(msg["role"]=="A")
        path = p.home(c,who)/(msg["request"]+".natural")
        if not path.exists():
            return True,False
        require(p.get(path)==dict(native=msg["allocation"]["native"],code=0))
        return True,True
    require(action in ("prep","submit","go","started","clock","pause","verify","result","frame"))
    if action=="prep":
        return True,materialize(c,who,msg)
    if action=="submit":
        workspace_check(c,who,msg)
    if action in ("clock","frame"):
        return True,observe(c,who,msg)
    return False,None


class Board(b.Dashboard):
    tpr_intake = True

    def __init__(self,c,*,new=False):
        require(c.get("dynamic") is True and c["lead"] in ("a","b"))
        super().__init__(c,new=new)
        self.gate = PriorityGate(self.auth)
        self.setup_catalog(c,new)

    def setup_catalog(self,c,new=True):
        with self.accounts.transaction() as db:
            if new:
                db.execute("""CREATE TABLE catalog(id TEXT PRIMARY KEY, binding TEXT, version INTEGER,
                    spec TEXT, UNIQUE(binding,spec))""")
                db.execute("""CREATE TABLE selection(slot TEXT PRIMARY KEY REFERENCES entries(slot),
                    input_id TEXT REFERENCES catalog(id), spec TEXT, admitted_ns INTEGER)""")
                db.execute("""CREATE TABLE pause_decision(logical TEXT PRIMARY KEY,native TEXT,
                    first_normal TEXT REFERENCES entries(request),requested_ns INTEGER)""")
                db.execute("CREATE TABLE window(stage TEXT, lead TEXT)")
                db.execute("INSERT INTO window VALUES('SETUP',?)",(c["lead"],))
            require(db.execute("SELECT lead FROM window").fetchone()[0]==c["lead"])

    def scan(self,sockets):
        inventories = {}
        for who in ("a","b"):
            sock = sockets[who]
            require(p.peer_uid(sock)==self.c["users"][who]!=os.getuid())
            p.send(sock,{"op":"catalog"})
            data = p.receive(sock)["ok"]
            require(type(data) is list and len(data)<=8 and (data or self.c.get("node_mode")))
            inventories[who] = [checked(spec,self.c.get("limits")) for spec in data]
        return inventories

    def catalog(self,sockets):
        inventories = self.scan(sockets)
        with self.accounts.transaction() as db:
            require(db.execute("SELECT stage FROM window").fetchone()[0]=="SETUP")
            for who,specs in inventories.items():
                row = db.execute("SELECT * FROM worker_bindings WHERE uid=? AND cluster=? AND active=1",
                                 (self.c["users"][who],p.CLUSTER)).fetchone()
                require(row and self.auth._peer_matches(row,b.peer(self.c,who)))
                for spec in specs:
                    db.execute("INSERT INTO catalog VALUES(?,?,?,?)",
                               (p.ident(),row["binding_id"],row["version"],p.canonical(spec)))
            db.execute("UPDATE window SET stage='READY'")

    def template(self,token):
        with self.accounts.transaction() as db:
            binding,_ = self._binding(db,token)
            if binding:
                return "lead" if "ordinary_threads" not in self.c and binding.uid==self.c["users"][self.c["lead"]] else "member"

    def inputs(self,token):
        with self.accounts.transaction() as db:
            binding,_ = self._binding(db,token)
            if not binding:
                return []
            result = []
            query = "SELECT * FROM catalog WHERE binding=? AND version=?"
            if self.c.get("node_mode"):
                query += " AND id IN (SELECT id FROM available)"
            for r in db.execute(query,
                                (binding.binding_id,binding.version)):
                spec = json.loads(r["spec"])
                result.append(dict(id=r["id"],**{k:spec[k] for k in ("name","steps","atoms","digest")}))
            return result

    def window(self,token):
        with self.accounts.transaction() as db:
            binding,_ = self._binding(db,token)
            if not binding:
                return "UNBOUND"
            phase,beat = db.execute("SELECT phase,beat FROM instance").fetchone()
            if phase=="HALT" or (phase=="RUN" and not 0<=time.time()-beat<90):
                return "HALT"
            stage = db.execute("SELECT stage FROM window").fetchone()[0]
            if stage=="ACCEPTING" and db.execute("SELECT count(*) FROM ordinary_admission").fetchone()[0]>=LIMIT:
                return "FULL"
            return stage

    def ready(self):
        with self.accounts.transaction() as db:
            return db.execute("SELECT stage FROM window").fetchone()[0]=="ARMED"

    def describe(self,db,row,task):
        spec = json.loads(db.execute("SELECT spec FROM selection WHERE slot=?",(row["slot"],)).fetchone()[0])
        task.update(input_name=spec["name"],input_sha256=spec["digest"],atoms=spec["atoms"],
                    total_steps=spec["steps"])

    def admit(self,db,token,label,input_id,priority,request=None):
        b.validate(label,"quick")
        Journal._request_id(input_id)
        binding,_ = self._binding(db,token)
        if not binding:
            raise AccessDenied()
        catalog = db.execute("SELECT spec FROM catalog WHERE id=? AND binding=? AND version=?",
                             (input_id,binding.binding_id,binding.version)).fetchone()
        if not catalog:
            raise AccessDenied()
        phase,beat = db.execute("SELECT phase,beat FROM instance").fetchone()
        stage = db.execute("SELECT stage FROM window").fetchone()[0]
        if priority=="exploration":
            if binding.uid!=self.c["users"][self.c["lead"]]:
                raise AccessDenied()
            if stage!="READY" or phase!="OPEN":
                raise RequestConflict()
            slot = "A"
        elif priority=="normal":
            if not (phase=="RUN" and stage=="ACCEPTING" and 0<=time.time()-beat<90):
                raise RequestConflict()
            if db.execute("SELECT count(*) FROM ordinary_admission").fetchone()[0]>=LIMIT:
                raise RequestConflict()
            who, = (k for k in ("a","b") if self.c["users"][k]==binding.uid)
            slot = "N"+who+uuid.UUID(request).hex if request else None
        else:
            raise ValueError()
        spec = checked(json.loads(catalog[0]))
        if request:
            payload = p.digest(p.batch(self.c,slot,request).encode())
            db.execute("""INSERT INTO entries(slot,owner,request,label,binding,version,payload,created,updated)
                         VALUES(?,?,?,?,?,?,?,?,?)""",(slot,binding.owner,request,label,binding.binding_id,
                         binding.version,payload,int(time.time()),int(time.time())))
            db.execute("INSERT INTO selection VALUES(?,?,?,?)",(slot,input_id,catalog[0],time.time_ns()))
            if priority=="normal":
                self.gate._admit(db,p.CLUSTER,request)
            else:
                db.execute("UPDATE window SET stage='ARMED'")
        return dict(total_steps=spec["steps"],sha256=spec["digest"],atoms=spec["atoms"])

    def preflight(self,token,**fields):
        with self.accounts.transaction() as db:
            return self.admit(db,token,**fields)

    def submit(self,token,request_id,label,input_id,priority):
        Journal._request_id(request_id)
        with self.accounts.transaction() as db:
            binding,_ = self._binding(db,token)
            if not binding:
                raise AccessDenied()
            old = db.execute("""SELECT e.*,s.input_id FROM entries e JOIN selection s USING(slot)
                              WHERE request=?""",(request_id,)).fetchone()
            from mdqueue_core.ai_gateway import reserve
            reserve(db,token,request_id,label,input_id,priority,old is not None)
            if old:
                expected = "exploration" if old["slot"]=="A" or old["slot"].startswith("E") else "normal"
                if (old["binding"],old["version"],old["label"],old["input_id"],expected)!=(
                        binding.binding_id,binding.version,label,input_id,priority):
                    raise RequestConflict()
            else:
                self.admit(db,token,label,input_id,priority,request_id)
        return self.reconcile(token,request_id)


class DynamicTrial(b.WebTrial):
    """One controller invocation. No replay of partially delivered actions."""
    def __init__(self,c,sockets,report,admin):
        super().__init__(c,sockets,report,admin,board=Board(c))

    def load(self,db,role):
        row = self.check(db,role)
        require(row["state"]=="QUEUED")
        item = db.execute("""SELECT s.spec,s.admitted_ns FROM selection s JOIN catalog i
            ON i.id=s.input_id AND i.spec=s.spec WHERE s.slot=? AND i.binding=? AND i.version=?""",
            (role,row["binding"],row["version"])).fetchone()
        require(item)
        task = self.task(role,row["request"])
        task["spec"] = checked(json.loads(item["spec"]),self.c.get("limits"))
        self.tasks[role] = task
        return item["admitted_ns"]

    def start(self,role):
        with self.acc.transaction() as db:
            admitted = self.load(db,role)
        task = self.tasks[role]
        spec = task["spec"]
        self.event("input_selected",role=role,request=task["request"],admitted_ns=admitted,
                   digest=spec["digest"],steps=spec["steps"],atoms=spec["atoms"])
        receipt = self.call(role,"prep")
        require(set(receipt)=={"input","directory"} and receipt["input"]==spec["digest"]
                and re.fullmatch("[0-9]+-[0-9]+",receipt["directory"]))
        task.update(receipt)
        self.submit(role)
        self.go(role)

    def prepare_resume(self):
        for key in ("spec","directory","input"):
            self.tasks["R"][key] = self.tasks["A"][key]

    def frame_target(self,role,data):
        spec = self.tasks[role]["spec"]
        validate_frame(data,spec["atoms"])
        return spec["steps"]

    def observe(self,role):
        now = time.monotonic()
        if now-self.last_clock < 2:
            return
        self.last_clock = now
        step = self.call(role,"clock")
        with self.acc.transaction() as db:
            stamp = int(time.time())
            db.execute("UPDATE instance SET beat=?",(stamp,))
            if step is not None:
                require(type(step) is int and 0<step<self.tasks[role]["spec"]["steps"])
                db.execute("""UPDATE entries SET step=?,observed=?,updated=? WHERE slot=?
                    AND state IN ('RUNNING','RESUME_CHECK') AND coalesce(step,0)<?
                    AND coalesce(saved,0)<?""",(step,stamp,stamp,"A" if role=="R" else role,step,step))

    def pending(self,db):
        self.auth._admin(db,self.admin)
        rows = db.execute("""SELECT o.request,e.slot FROM ordinary_admission o
            LEFT JOIN entries e USING(request) WHERE o.finished IS NULL ORDER BY o.rowid""").fetchall()
        for request,role in rows:
            require(role and role.startswith("N") and self.check(db,role)["state"]=="QUEUED")
        return rows

    def await_arrival(self):
        deadline = time.monotonic()+self.c.get("minutes",10)*60+20
        while time.monotonic()<deadline:
            self.observe("A")
            natural = self.call("A","natural")
            require(type(natural) is bool)
            if natural:
                return False
            with self.acc.transaction() as db:
                rows = self.pending(db)
                if rows:
                    require(self.check(db,"A")["state"]=="RUNNING")
                    _enrolled(db,self.o,self.peers[self.c["lead"]])
                    db.execute("INSERT INTO pause_decision VALUES(?,?,?,?)",
                               (self.logical,self.o.allocation.native,rows[0][0],time.time_ns()))
                    break
            time.sleep(.4)
        else:
            raise TimeoutError()
        # The decision has committed. No retry if the send or its reply is lost.
        with self.acc.transaction() as db:
            _enrolled(db,self.o,self.peers[self.c["lead"]])
            require(self.pending(db)[0][0]==rows[0][0])
            require(self.call("A","pause") is True)
        self.event("pause_requested",native=self.o.allocation.native,logical=self.logical,
                   first_normal=rows[0][0])
        return True

    def drain(self):
        previous = "A"
        while True:
            with self.acc.transaction() as db:
                rows = self.pending(db)
                if not rows:
                    # A concurrent HTTP commit either wins here or is rejected.
                    _drained(db,p.CLUSTER)
                    require(db.execute("UPDATE window SET stage='SEALED' WHERE stage='ACCEPTING'").rowcount==1)
                    db.execute("UPDATE entries SET reason='RECHECK' WHERE slot='A' AND state='PAUSED'")
                    return self.times[previous][1]
                role = rows[0][1]
            self.start(role)
            self.finish(role,self.c.get("minutes",10)*60+50)
            require(self.times[previous][1]<=self.times[role][0])
            # finish published a verified frame. A failed read must leave the
            # admission outstanding, even if the scheduler released this slot.
            self.gate.settle(self.tasks[role]["request"],self.probe)
            previous = role

    def run(self):
        dummy = p.Allocation(p.CLUSTER,p.NODE,self.o_uid(),"1","mdq-"+uuid.uuid4().hex,"2025-01-01T00:00:00")
        self.probe.idle(dummy)
        self.event("preflight",case="dynamic",logical=self.logical,image=self.c["image"],
                   gmx_sha256=self.c["pin"],run=self.c["run"])
        self.start("A")
        # Do not open the live queue based solely on a delayed startup receipt.
        live = self.call("A","live")
        require(type(live) is bool)
        if not live:
            self.finish("A",145)
            self.publish("A","A",int(time.time()))
            with self.acc.transaction() as db:
                _drained(db,p.CLUSTER)
                require(db.execute("UPDATE window SET stage='DONE' WHERE stage='ARMED'").rowcount==1)
                require(db.execute("UPDATE instance SET phase='DONE' WHERE phase='RUN'").rowcount==1)
            return
        with self.acc.transaction() as db:
            require(self.check(db,"A")["state"]=="RUNNING")
            require(db.execute("UPDATE window SET stage='ACCEPTING' WHERE stage='ARMED'").rowcount==1)
        self.event("admission_open")
        paused = self.await_arrival()
        self.finish("A",145)
        if paused:
            proof = self.verify()
            self.event("verified_pause",native_exit=1,proof_sha256=p.digest(proof.encode()),
                       **json.loads(proof)["proof"])
        else:
            self.publish("A","A",int(time.time()))
        end = self.drain()
        self.event("admission_closed")
        if paused:
            self.reserve_next(proof)
            self.go("R")
            self.finish("R",self.c.get("minutes",10)*60+50)
            require(end<=self.times["R"][0])
            self.complete_resume(proof,self.tasks["A"]["spec"]["steps"])
        with self.acc.transaction() as db:
            _drained(db,p.CLUSTER)
            pending = "SELECT 1 FROM entries WHERE state!='COMPLETED'"
            if self.c.get("node_mode"):
                pending += " AND NOT (slot LIKE 'E%' AND state='QUEUED')"
            require(not db.execute(pending).fetchone())
            require(db.execute("UPDATE instance SET phase='DONE' WHERE phase='RUN'").rowcount==1)
            db.execute("UPDATE window SET stage='DONE'")
