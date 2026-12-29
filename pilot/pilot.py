"""Guest-only CPU pilot. Not imported or installed by the package."""
from dataclasses import asdict
from hashlib import sha256
import fcntl
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import sys
import time
import uuid

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
from mdqueue_core.accounts import Accounts
from mdqueue_core.bindings import Binding, BindingAuthority, AuthenticatedPeer, Claim
from mdqueue_core.checkpoint import EvidenceError, _file, _validate_outputs, OutputRecord
from mdqueue_core.ledger import Journal, Submission, Receipt
from mdqueue_core.native import NativeReader, _program
from mdqueue_core.observations import JobBinding
from mdqueue_core.preflight import Workspace
from mdqueue_core.priority_gate import (PriorityGate, Handoff, _reserve, _take, _claimed,
    _drained, _enrolled, _dispatch_intent, _continuation_identity, _continuation, _OutputSet)
from mdqueue_core.segment_log import snapshot
from mdqueue_core.slot_probe import (Allocation, SlotProbe, require, _QUEUE, _ACCOUNT,
    _rows, _terminal, job_group, released)
from mdqueue_core.slurm_adapter import Workload, SlurmAdapter, MARKER
from mdqueue_core.supervision import (Origin, Supervisor, canonical, _group, _root, _inode, _input)
from mdqueue_core.transport import BoundLocalTransport
from mdqueue_core.worker import LocalWorker, WorkerReceipt

CLUSTER = "pilotcpu"
NODE = "pilotnode"
CASE = ("normal", "missing", "failed")
ROLE = {"A":"a", "R":"a", "B":"b", "C":"b"}
MESSAGE_LIMIT = 65536
FLAG = "--isolated-cpu-guest"
BOOT = Path("/proc/sys/kernel/random/boot_id")
CONF = HERE / "enabled.json"
BIN = Path("/usr/bin")
TEMPLATE = HERE / "pilot.py"


def digest(data):
    return sha256(data).hexdigest()


def ident():
    return str(uuid.uuid4())


def pinned(path):
    require(path.is_absolute() and path.resolve(strict=True) == path)
    for parent in (path, *path.parents):
        info = parent.lstat()
        require(info.st_uid == 0 and not info.st_mode & 0o022)


def guard():
    raise PermissionError("Historical trial entry unavailable")


def image_hash():
    result = {}
    for base in (HERE, HERE.parent/"mdqueue_core"):
        for p in sorted(base.rglob("*")):
            if p == CONF:
                continue
            pinned(p)
            if p.is_file():
                result[str(p.relative_to(HERE.parent))] = digest(p.read_bytes())
    return digest(canonical(result).encode())


def home(c, role):
    return Path(c["root"])/role


def owner(c, role):
    if not c.get("dynamic"):
        require(role in ROLE)
        return ROLE[role]
    require("ordinary_threads" not in c or role not in ("A","R"))
    if role in ("A","R"):  # Internal segment types only, never supplied by HTTP.
        require(c["lead"] in ("a","b"))
        return c["lead"]
    require(re.fullmatch(r"N[ab][0-9a-f]{32}",role))
    return role[1]


def jobdir(c, role):
    who = owner(c,role)
    if c.get("dynamic"):
        key = Journal._request_id(c.get("cycle",c["run"])) if role in ("A","R") else str(uuid.UUID(hex=role[2:]))
        return home(c,who)/"work"/key
    return home(c,who)/"work"/("A" if role == "R" else role)


def batch(c, role, request):
    Journal._request_id(request)
    owner(c,role)
    if c.get("dynamic") and role not in ("A","R"):
        require(role[2:]==uuid.UUID(request).hex)
    require(re.fullmatch(r"/[a-zA-Z0-9_./-]+", str(TEMPLATE)))
    text = f"#!/bin/bash\nexec /usr/bin/python3 -I -B {TEMPLATE} {FLAG} batch {role} {request}\n"
    if c.get("node_mode"):
        cycle = Journal._request_id(c["cycle"]) if role in ("A","R") else request
        # The fixed launcher rereads pinned node configuration before opening .go.
        text = f"#!/bin/bash\nexec /usr/bin/python3 -I -B {HERE}/node.py batch {role} {request} {cycle}\n"
    if "ordinary_threads" in c:
        require(c.get("node_mode") is True and c.get("dynamic") is True)
        require(type(c["ordinary_threads"]) is int and c["ordinary_threads"] in (2,4))
        # Bind profile, executable, image and limits into the approved script.
        policy = {k:c[k] for k in ("run","image","pin","ordinary_threads","minutes","limits")}
        if "research" in c:
            policy["research"] = c["research"]
        text = text.replace("#!/bin/bash\n", "#!/bin/bash\n# policy " + digest(canonical(policy).encode()) + "\n")
    return Workload(str(jobdir(c, role)), text, cpus=c.get("ordinary_threads",1), minutes=c.get("minutes",10))


def command(job, marker):
    require(MARKER.fullmatch(marker))
    return ("sbatch", "--parsable", "--job-name="+marker, "--chdir="+job.directory,
            "--export=NIL", "--ntasks=1", "--cpus-per-task="+str(job.cpus), "--time="+str(job.minutes),
            "--output=slurm-%j.out", "--error=slurm-%j.err")


def allocation_flags(job):
    flags = ("--exclusive", "--no-requeue", "--nodes=1")
    return flags if job.cpus==1 else flags+("--mem=2048M",)


class Fixed(BoundLocalTransport):
    """SlurmAdapter supplies the base command. Only a specific template can be sent."""
    def __init__(self, c, role, request, *, armed=False):
        super().__init__(BIN, home(c, owner(c,role)), allow_dispatch=armed)
        self.job = batch(c, role, request)
        self.used = False

    def __call__(self, argv, data=None):
        if argv[0] == "sbatch":
            require(self.allow_dispatch and not self.used and argv == command(self.job, argv[2][11:]))
            require(data == self.job.script.encode())
            self.used = True
            argv += allocation_flags(self.job)
        return super().__call__(argv, data)

    def _validate(self, argv, data):
        if argv[0] == "sbatch":
            require(self.used and self.allow_dispatch and data == self.job.script.encode())
            require(argv == command(self.job, argv[2][11:]) + allocation_flags(self.job))
            return "sbatch"
        return super()._validate(argv, data)


def worker(c, role, request, binding, *, armed=False):
    who = owner(c,role)
    require(c["users"][who] == binding.uid == os.getuid() and binding.cluster == CLUSTER)
    ws = Workspace(home(c, who)/"work")
    tr = Fixed(c, role, request, armed=armed)
    adapter = SlurmAdapter(CLUSTER, tr.owner, tr, ws.check)
    return LocalWorker(binding, ws, adapter, home(c, who)/"journal", dispatch_enabled=armed)


def reader(c):
    return NativeReader(c["gmx"], c["pin"], home(c, owner(c,"A"))/"scratch", timeout=60)


def origin(raw):
    return Origin(**{**raw, "job": JobBinding(**raw["job"]), "allocation":Allocation(**raw["allocation"])})


def verifier(c, w, value, live=False):
    return Supervisor(origin(value), jobdir(c, "A"), w.journal, reader(c),
                      SlotProbe(BIN, home(c, owner(c,"A"))), enabled=live)


def transfer(j, handoff, payload):
    """Permanent parent reservation plus a unique epoch-2 lease. Never DELETE."""
    doc = json.loads(handoff.proof)
    o = origin(doc["origin"])
    o.validate()
    require(handoff.logical == o.logical and handoff.epoch == 2 and handoff.request != o.request)
    Journal._request_id(handoff.request)
    require(0 < doc["proof"]["step"] < doc["proof"]["target_step"])
    with j._transaction() as db:
        db.execute("""CREATE TABLE IF NOT EXISTS pilot_lease(
           scope TEXT, directory TEXT, parent TEXT UNIQUE, logical TEXT UNIQUE, epoch INTEGER,
           request TEXT UNIQUE, proof TEXT, payload TEXT, launched INTEGER DEFAULT 0,
           PRIMARY KEY(scope,directory))""")
        parent = db.execute("SELECT * FROM work_reservations WHERE scope=? AND request_id=?",
                            (j.scope, o.request)).fetchone()
        old = j._row(db, o.request)
        require(old["state"] == "SUBMITTED" and old["native_id"] == o.job.native_id
                and old["marker"] == o.allocation.marker and old["digest"] == o.payload_sha256)
        require(parent and parent["directory_digest"] == o.job.workdir_digest
                and parent["binding_id"] == o.binding_id and parent["version"] == o.version
                and parent["payload_sha256"] == o.payload_sha256)
        db.execute("INSERT INTO pilot_lease VALUES(?,?,?,?,?,?,?,?,0)",
                   (j.scope, o.job.workdir_digest, o.request, o.logical, 2, handoff.request,
                    digest(handoff.proof.encode()), digest(payload)))
        # The outbox and directory transfer share a synchronous commit.
        marker = "mdq-" + uuid.uuid4().hex
        db.execute("INSERT INTO submissions VALUES (?,?,?,?,?,NULL)",
                   (j.scope, handoff.request, digest(payload), marker, "SUBMITTING"))
    return marker


def submit_next(j, handoff, payload):
    marker = transfer(j, handoff, payload)
    try:
        receipt = j.adapter.dispatch(marker, payload)
    except Exception:
        return j._unknown(handoff.request)
    return j._accept(handoff.request, receipt)


def once(j, h, current, payload):
    with j._transaction() as db:
        record = j._row(db, h.request)
        require((record["native_id"], record["marker"], record["state"], record["digest"]) ==
                (current.native, current.marker, "SUBMITTED", digest(payload)))
        changed = db.execute("""UPDATE pilot_lease SET launched=1 WHERE scope=? AND request=?
            AND logical=? AND epoch=2 AND proof=? AND payload=? AND launched=0""",
            (j.scope, h.request, h.logical, digest(h.proof.encode()), digest(payload)))
        require(changed.rowcount == 1)


def retry(fn, seconds=45, *, interval=.25):
    end = time.monotonic() + seconds
    while True:
        try:
            return fn()
        except (EvidenceError, RuntimeError, FileNotFoundError, KeyError, ValueError):
            if time.monotonic() >= end:
                raise
            time.sleep(interval)


def _allocation(probe, row, uid):
    require(row.state == "SUBMITTED")
    matches = [r for r in _rows(probe(_QUEUE), 6) if r[0] == row.native_id]
    require(len(matches) == 1)
    num, owner, name, state, submitted, _ = matches[0]
    require(owner == str(uid) and name == row.marker and state in ("RUNNING", "PENDING"))
    a = Allocation(CLUSTER, NODE, uid, num, name, submitted)
    a.validate()
    return a


def peer_uid(sock):
    _, user, _ = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    return user


def send(sock, value):
    body = canonical(value).encode()
    require(0 < len(body) <= MESSAGE_LIMIT)
    sock.sendall(struct.pack(">I",len(body))+body)


def receive(sock):
    def read(n):
        result = bytearray()
        while len(result) < n:
            part = sock.recv(n-len(result))
            require(part)
            result.extend(part)
        return result
    n = struct.unpack(">I", read(4))[0]
    require(0 < n <= MESSAGE_LIMIT)
    return json.loads(read(n))


def put(path, obj):
    raw = canonical(obj).encode()
    temp = path.with_suffix(".new")
    with temp.open("xb") as s:
        s.write(raw)
        s.flush()
        os.fsync(s.fileno())
    os.link(temp, path)
    temp.unlink()
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def get(path):
    require(path.is_file() and not path.is_symlink())
    return json.loads(path.read_bytes())


def environment():
    return {"LC_ALL":"C", "TZ":"UTC", "OMP_NUM_THREADS":"1", "GMX_NO_QUOTES":"1",
            "PATH":os.defpath}


def gmx(c, args, cwd, err):
    with err.open("xb") as stream:
        p = subprocess.run([c["gmx"], *args], cwd=cwd, env=dict(environment(), OMP_NUM_THREADS=str(c.get("ordinary_threads",1))), stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=stream, check=False)
    return p.returncode


def write_fixture(directory, role):
    require(role in ("A","B","C"))
    data = get(HERE/"argon.json")
    for name, key in (("ar.top","top"),("start.gro","gro"),("input.mdp","long" if role=="A" else "short")):
        with (directory/name).open("x") as out:
            out.write(data[key])


def prep(c, role):
    d = jobdir(c, role)
    d.mkdir(mode=0o700)
    fixture = d.parent/("source-"+role)
    fixture.mkdir(mode=0o700)
    write_fixture(fixture, role)
    mdp = fixture/"input.mdp"
    rc = gmx(c, ["grompp", "-f", str(mdp), "-c", str(fixture/"start.gro"), "-p",
                 str(fixture/"ar.top"), "-o", "md.tpr", "-po", str(d.parent/(role+".mdp"))],
             d, d.parent/(role+".prep"))
    require(rc == 0 and os.listdir(d) == ["md.tpr"])
    if role=="A":
        with (d/"md.tpr").open("rb") as stream:
            info=reader(c)("tpr",stream.fileno())
            require(info.complete and (info.atoms,info.initial_step,info.nsteps)==(64,0,6000000))
    return digest((d/"md.tpr").read_bytes())


def pause_path(c,root,request):
    return root/(request+".pause" if c.get("node_mode") else "pause")


def run_batch(c, role, request):
    Journal._request_id(request)
    who = owner(c,role)
    root, d = home(c, who), jobdir(c, role)
    require(os.getuid() == c["users"][who] and Path.cwd() == d)
    data = retry(lambda: get(root / (request+".go")), 150)
    require((data["role"], data["request"]) == (role, request))
    allocation = Allocation(**data["allocation"])
    require(os.environ["SLURM_JOB_ID"] == allocation.native and os.environ.get("SLURM_RESTART_COUNT","0") == "0")
    group = _group(Path("/proc/self"))
    job_group(group, allocation.native)
    probe = SlotProbe(BIN, root)
    retry(lambda: probe.running(allocation, d), 15)
    binding = Binding(**data["binding"])
    w = worker(c, role, request, binding)
    row = w.journal.get(request)
    require((row.marker, row.native_id, row.state) == (allocation.marker, allocation.native, "SUBMITTED"))
    if c.get("node_mode"):
        with w.journal._transaction() as db:
            require(w.journal._row(db,request)["digest"] == digest(batch(c,role,request).encode()))
    if c.get("dynamic"):
        from dynamic import workspace_check
        workspace_check(c,who,data,launch=True)
    if "ordinary_threads" in c:
        from continuous import batch_budget
        batch_budget(c, allocation, probe, d)
    def started():
        put(root/(request+".started"), {"group":group, "id":allocation.native})
    if role == "A":
        require(data["origin"]["request"]==request and data["origin"]["allocation"]==asdict(allocation))
        r = verifier(c, w, data["origin"], True)
        try:
            r._start()
            retry(r._same_child,15)
            started()
            # No arbitrary control messages. Only one unambiguous verified request.
            deadline = time.monotonic()+(c.get("minutes",10)*60-20 if c.get("dynamic") else 100)
            while time.monotonic() < deadline:
                exited = r._child.poll() is not None
                if c.get("dynamic") and exited:
                    code = r.wait(1)
                    require(code==0 and not pause_path(c,root,request).exists())
                    with w.journal._transaction() as db:
                        r._record(db,"LIVE")
                        require(db.execute("UPDATE controlled_segments SET status='NATURAL' "
                                           "WHERE request=? AND status='LIVE'",(request,)).rowcount==1)
                    put(root/(request+".natural"),dict(native=allocation.native,code=code))
                    return code
                require(not exited)
                if pause_path(c,root,request).exists():
                    require(get(pause_path(c,root,request)) == {"request":request, "id":allocation.native})
                    r._pause()
                    return r.wait(110)
                time.sleep(.1)
            raise TimeoutError()
        finally:
            # No second signal, no new launch. Let the fixed job or Slurm time limit finish.
            if r._child is not None and r._child.poll() is None:
                r._child.wait()
    started()
    args = ["mdrun","-s","md.tpr","-deffnm","md","-ntmpi","1","-ntomp",str(c.get("ordinary_threads",1)),"-nb","cpu","-pin","off"]
    err = d/("stderr-"+request+".log")
    if role not in ("A","R"):
        if "research" in c:
            from dynamic import folder
            from mdqueue_core.research import fingerprint
            with folder(d,data["directory"]) as directory, _file(directory,"md.tpr") as (f,s):
                require(fingerprint(f,s)==data["input"])
        else:
            require(digest((d/"md.tpr").read_bytes()) == data["input"])
        if c["case"] == "failed" and role == "B":
            return 7
        return gmx(c, args, d, err)
    h = Handoff(**data["handoff"])
    doc = json.loads(h.proof)
    require(role == "R" and h.request == request)
    _continuation_identity(doc, h, allocation)
    v = verifier(c, w, doc["origin"])
    require(v.verify() == h.proof)
    once(w.journal, h, allocation, batch(c, role, request).encode())
    probe.running(allocation, d)
    # A separate, locked-down, single-writer guest. No user shell or concurrent
    # writers. Pass a descriptor-backed input so replacing the pathname can't
    # cause a missing -cpi fallback. Write new checkpoints to md.cpt.
    with _root(d, v.origin) as root:
        _input(root, v.origin)
        require(_inode(root) == doc["directory"])
        with _file(root, "md.cpt") as (fd, info):
            require(snapshot(root,"md.cpt")[4] == doc["proof"]["checkpoint_sha256"])
            require(v.reader("cpt",fd).step == doc["proof"]["step"])
            # GROMACS needs a .cpt suffix. Use a private link to the inherited
            # descriptor, never a fallback to a different checkpoint.
            ref = home(c, owner(c,"A")) / "resume.cpt"
            require(os.path.samestat(os.stat("md.cpt",dir_fd=root,follow_symlinks=False), info))
            require(digest(os.pread(fd, info.st_size, 0)) == doc["proof"]["checkpoint_sha256"])
            inherited = os.dup(fd)
        return run_append(c,d,root,inherited,info,ref,doc["proof"],args,err)


def run_append(c,d,root,inherited,info,ref,proof,args,err):
    with os.fdopen(inherited,"rb") as kept:
        ref.symlink_to("/proc/self/fd/"+str(kept.fileno()))
        try:
            test = subprocess.run([c["gmx"],"dump","-cp",str(ref)], cwd=d, env=environment(),
                stdin=subprocess.DEVNULL, capture_output=True, pass_fds=(kept.fileno(),), timeout=15)
            require(test.returncode == 0 and len(test.stdout) <= 2**20)
            require(re.findall(rb"(?m)^[ \t]*step[ \t]*=[ \t]*([0-9]+)[ \t]*$",test.stdout) ==
                    [str(proof["step"]).encode()])
            with err.open("xb") as stream:
                with ref.open("rb") as resolved:
                    require(os.path.samestat(os.fstat(resolved.fileno()), info))
                os.lseek(kept.fileno(),0,os.SEEK_SET)
                require(digest(os.pread(kept.fileno(), info.st_size, 0)) == proof["checkpoint_sha256"])
                require(os.path.samestat(os.stat("md.cpt", dir_fd=root, follow_symlinks=False), info))
                proc = subprocess.Popen([c["gmx"], *args, "-cpi", str(ref), "-cpo", "md.cpt", "-append"],
                    cwd=d, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stream,
                    env=environment(), pass_fds=(kept.fileno(),))
                return proc.wait()
        finally:
            ref.unlink()


def recheck_progress(c, w, h, current):
    doc = json.loads(h.proof)
    v = verifier(c, w, doc["origin"])
    _continuation_identity(doc,h,current)
    start, end = v.probe.finished(current)
    require(start >= doc["end"])
    row = w.journal.get(h.request)
    require(w.adapter.lookup(current.marker) == [Receipt(current.marker,current.native)])
    require((row.state,row.native_id,row.marker) == ("SUBMITTED",current.native,current.marker))
    with w.journal._transaction() as db:
        record = db.execute("SELECT * FROM pilot_lease WHERE request=?", (h.request,)).fetchone()
        require(record and record["launched"] == 1 and record["proof"] == digest(h.proof.encode()))
        require(record["payload"] == w.journal._row(db,h.request)["digest"])
    with _root(v.directory,v.origin) as root:
        require(_inode(root) == doc["directory"])
        _input(root,v.origin)
        streams = []
        for name in ("stderr-"+h.request+".log","md.log"):
            with _file(root,name) as (fd,info):
                require(0 < info.st_size <= 64<<20 and start <= info.st_mtime_ns//10**9 <= end)
                streams.append(os.pread(fd,info.st_size,0))
                require(len(streams[-1]) == info.st_size)
        state = snapshot(root,"md.cpt")
        require(start <= state[3]//10**9 <= end and state[4] != doc["proof"]["checkpoint_sha256"])
        with _file(root,"md.cpt") as (fd,_):
            new = v.reader("cpt",fd)
        with _file(root,"md.tpr") as (fd,_):
            require(v.reader("tpr",fd).atoms == new.atoms)
        old = {r["name"]:r["offset"] for r in doc["outputs"]}
        _continuation(*streams,doc["proof"]["step"],old["md.log"],new.step)
        require(new.step == doc["proof"]["target_step"])
        if c.get("dynamic"):
            with _file(root,"md.tpr") as (fd,_):
                meta = v.reader("tpr",fd)
            require(meta.initial_step == 0 and meta.nsteps == new.step)
        else:
            require(new.step == 6000000)
        require(all(r.name in old and r.offset > old[r.name] for r in new.outputs))
        _validate_outputs(root,tuple(OutputRecord(**r) for r in doc["outputs"]),_OutputSet(tuple(old)))
        _validate_outputs(root,new.outputs,_OutputSet(tuple(old)))
        require(snapshot(root,"md.cpt") == state)
        return {"start_step":doc["proof"]["step"],"final_step":new.step,
                "checkpoint":state[4],"verified_outputs":len(new.outputs)}


def lookup(j, request, *, audit=False):
    # Never call submit from this path, including when no reservation exists.
    try:
        row = j.get(request)
    except KeyError:
        return {"status":"NO_RESERVATION"}
    if row.state != "SUBMITTED":
        row = j.reconcile(request)
    if audit and row.state=="SUBMITTED":
        try:
            matches = j.adapter.lookup(row.marker)
        except Exception:
            return {"status":"LOOKUP_UNAVAILABLE"}
        if matches != [Receipt(row.marker,row.native_id)]:
            return {"status":"REVIEW"}
    return {"status":row.state,"native":row.native_id,"marker":row.marker}


def agent_action(c, who, msg):
    if c.get("node_mode"):
        c = dict(c,cycle=Journal._request_id(msg["cycle"]))
    action, role, request = msg["op"], msg["role"], msg["request"]
    require(owner(c,role) == who)
    Journal._request_id(request)
    r = home(c,who)
    if c.get("dynamic") and action!="lookup":
        from dynamic import handle
        handled, value = handle(c, who, msg)
        if handled:
            return value
    if action == "prep":
        require(role != "R")
        return prep(c,role)
    if action == "lookup" and c.get("dashboard"):
        from bridge import audit_worker
        return audit_worker(c, who, msg)
    if action == "lookup" and not (r/"journal"/"journal.sqlite3").is_file():
        return {"status":"JOURNAL_UNAVAILABLE"}
    binding = Binding(**msg["binding"])
    w = worker(c,role,request,binding,armed=action=="submit")
    probe = SlotProbe(BIN,r)
    if action == "lookup":
        return lookup(w.journal,request,audit=True)
    if action == "submit":
        payload = batch(c,role,request).encode()
        if role == "R":
            h = Handoff(**msg["handoff"])
            require(request == h.request)
            doc = json.loads(h.proof)
            v = verifier(c,w,doc["origin"])
            require(v.verify() == h.proof)
            v.probe.idle(v.origin.allocation)
            submit_next(w.journal,h,payload)
        else:
            claim = Claim(**{**msg["claim"],"binding":binding})
            require(request == claim.request_id and msg["claim"]["binding"] == msg["binding"])
            w.execute(claim,payload)
        def find():
            status = lookup(w.journal,request)
            require(status["status"] == "SUBMITTED")
            return _allocation(probe,w.journal.get(request),binding.uid)
        return asdict(retry(find,20))
    a = Allocation(**msg["allocation"])
    row = w.journal.get(request)
    require((row.marker,row.native_id,row.state)==(a.marker,a.native,"SUBMITTED"))
    if action in ("clock", "frame"):
        from bridge import observe_artifact
        require(c.get("dashboard") is True)
        return observe_artifact(c, role, msg, probe, a)
    if action == "go":
        put(r/(request+".go"),msg)
        return True
    if action == "started":
        data = retry(lambda:get(r/(request+".started")),60)
        require(data["id"] == a.native)
        job_group(data["group"],a.native)
        if role == "A":
            def ready():
                with w.journal._transaction() as db:
                    require(db.execute("SELECT 1 FROM controlled_segments WHERE request=? AND status IN ('LIVE',?)",
                                       (request,"NATURAL" if c.get("dynamic") else "LIVE")).fetchone())
                require((jobdir(c,role)/"md.log").stat().st_size > 0)
                require((jobdir(c,role)/("stderr-"+request+".log")).stat().st_size > 0)
            retry(ready,30)
        return data
    if action == "pause":
        require(role == "A")
        put(pause_path(c,r,request),{"request":request,"id":a.native})
        return True
    if action == "verify":
        require(role == "A")
        try:
            return verifier(c,w,msg["origin"]).verify()
        except FileNotFoundError:
            d = jobdir(c,"A")
            if c["case"]=="missing" and (d/"withheld.cpt").is_file() and not (d/"md.cpt").exists():
                return "PRIMARY_MISSING"
            raise
    if action == "withhold":
        require(role == "A" and c["case"]=="missing")
        v = verifier(c,w,msg["origin"])
        require(v.verify()==msg["proof"])
        # Negative test only: withhold, do not destroy the disposable fixture CPT.
        path = jobdir(c,"A")/"md.cpt"
        path.rename(path.with_name("withheld.cpt"))
        require(not path.exists())
        return "WITHHELD"
    if action == "result":
        require(role == "R")
        return recheck_progress(c,w,Handoff(**msg["handoff"]),a)
    raise EvidenceError("Unsupported pilot operation")


def handshake(c, who):
    hello={"who":who,"image":c["image"],"run":c["run"]}
    if c.get("node_mode"):
        hello["config"]=digest(canonical(c).encode())
    return hello


def agent(c, who):
    require(who in ("a","b") and c["users"][who] == os.getuid())
    sock = socket.socket(socket.AF_UNIX)
    sock.settimeout(7200 if c.get("dynamic") else 900)
    sock.connect(str(home(c,"ctl")/"control.sock"))
    require(peer_uid(sock) == c["users"]["ctl"])
    send(sock,handshake(c,who))
    while True:
        # A peer can be idle for many segments while the other UID works.
        if c.get("node_mode"):
            sock.settimeout(None)
        msg = receive(sock)
        if c.get("node_mode"):
            sock.settimeout(150)
        if msg == {"op":"close"}:
            return
        try:
            if c.get("node_mode") and msg=={"op":"ping"}:
                answer=True
            elif c.get("dynamic") and msg=={"op":"catalog"}:
                from dynamic import inventory
                answer = inventory(c,who)
            else:
                answer = agent_action(c, who, msg)
        except Exception as exc:
            send(sock, {"failed":type(exc).__name__})
            raise
        send(sock, {"ok":answer})


def failed_batch(text, a):
    """Only the predeclared failure-injection job is releasable by this pilot."""
    rows = _rows(text,10)
    require(len(rows)==2 and all(r[7:9]==["FAILED","7:0"] for r in rows))
    # Use the same identity/time validation without changing any stored terminal data.
    return _terminal(text,a,expected=("FAILED","7:0"))


class MissingPrimary(EvidenceError):
    pass


class Trial:
    def __init__(self, c, sockets, report):
        import secrets
        self.c, self.sockets, self.report = c,sockets,report
        self.probe = SlotProbe(BIN, home(c,"ctl")/"state")
        self.acc = Accounts(home(c,"ctl")/"state")
        self.auth = BindingAuthority(self.acc)
        self.gate = PriorityGate(self.auth,enabled=True)
        password = secrets.token_urlsafe(32)
        self.acc.bootstrap("pilot_admin", password)
        self.admin = self.acc.login("pilot_admin", password).bearer
        self.peers, self.members, self.bindings = {}, {}, {}
        self.tasks, self.times = {}, {}
        for who in ("a","b"):
            password = secrets.token_urlsafe(32)
            u = self.acc.create_member(self.admin,"fixture_"+who,password)
            self.members[who] = self.acc.login("fixture_"+who,password).bearer
            # Local kernel identity bound to this boot, one run and image. No TLS over AF_UNIX.
            uid = peer_uid(sockets[who])
            require(uid == c["users"][who])
            fp = digest(canonical([c["boot"],c["run"],c["image"],uid]).encode())
            self.peers[who] = AuthenticatedPeer(fp)
            self.bindings[who] = self.auth.register(self.admin,u.user_id,CLUSTER,uid,self.peers[who])
        self.logical = ident()
        for role in ("A","B","C"):
            self.tasks[role] = self.task(role,ident())
        self.root = home(c,"ctl")/"state"

    def task(self,role,request):
        return dict(role=role,request=request,binding=asdict(self.bindings[owner(self.c,role)]))

    def event(self,stage,**extra):
        record = {"event":stage,"utc_ns":time.time_ns(),**extra}
        self.report.write(canonical(record)+"\n")
        self.report.flush()
        os.fsync(self.report.fileno())

    def send_request(self, role, op, extra):
        sock = self.sockets[owner(self.c,role)]
        require(peer_uid(sock) == self.c["users"][owner(self.c,role)])
        header = {"cycle":self.c["cycle"]} if self.c.get("node_mode") else {}
        send(sock,{**self.tasks[role],**extra,"op":op,**header})

    def call(self, role, op, **extra):
        self.send_request(role, op, extra)
        response = receive(self.sockets[owner(self.c,role)])
        if "failed" in response:
            self.event("agent_refused",role=role,operation=op,reason=response["failed"])
        require(set(response)=={"ok"})
        return response["ok"]

    def authorize(self, role, b, req, payload):
        return self.auth.issue(self.members[owner(self.c,role)],b.binding_id,req,"submit",digest(payload))

    def observe(self, role):
        pass

    def before_pause(self, db):
        pass

    def before_go(self, db, role):
        pass

    def submit(self, role):
        t = self.tasks[role]
        who = owner(self.c,role)
        req, b = t["request"], self.bindings[who]
        payload = batch(self.c,role,req).encode()
        if role != "R":
            grant = self.authorize(role,b,req,payload)
            claim = self.auth.claim(self.peers[who],grant.proof)
            t["claim"] = asdict(claim)
        # This file also provides a post-crash query key. It is NOT a replay file.
        if self.c.get("node_mode"):
            put(self.root/(req+".lookup"),dict(self.task(role,req),cycle=self.c["cycle"]))
        else:
            put(self.root/(role+".lookup"),self.task(role,req))
        self.event("dispatch_intent",role=role,request=req,epoch=2 if role=="R" else 1)
        a = Allocation(**self.call(role,"submit"))
        a.validate()
        require((a.uid,a.cluster,a.node)==(b.uid,CLUSTER,NODE))
        require(a == _allocation(self.probe, Submission(req,a.marker,"SUBMITTED",a.native), b.uid))
        require(all(item.get("allocation",{}).get("native")!=a.native for item in self.tasks.values()))
        t["allocation"] = asdict(a)
        if role != "R":
            receipt = WorkerReceipt(b.binding_id,b.version,claim.action_id,req,"SUBMITTED",a.native)
            self.auth.resolve(self.peers[who],claim.action_id,claim.payload_sha256,receipt.digest())
            del t["claim"]
        if role=="A":
            j = JobBinding(b.owner,CLUSTER,b.uid,a.native,1,digest(os.fsencode(jobdir(self.c,"A"))))
            self.o = Origin(self.logical,req,b.binding_id,b.version,self.peers[owner(self.c,"A")].fingerprint,
                            j,a,digest(payload),t["input"],self.c["pin"])
            self.gate.enroll(self.admin,self.o,self.peers[owner(self.c,"A")])
            t["origin"] = asdict(self.o)
        elif role not in ("A","R"):
            self.gate.associate(req,a)
        else:
            _continuation_identity(json.loads(self.h.proof),self.h,a)
        self.event("registered",role=role,native=a.native,submit=a.submit,request=req,
                   identity=who,marker=a.marker,template_sha256=digest(payload))
        return a

    def go(self,role):
        t = self.tasks[role]
        a = Allocation(**t["allocation"])
        with self.acc.transaction() as db:
            if role in ("A","R"):
                _enrolled(db,self.o,self.peers[owner(self.c,"A")])
                _drained(db,CLUSTER)
            if role == "R":
                _claimed(db,self.h)
                intent = db.execute("SELECT * FROM resume_dispatch_intent WHERE request=?",
                                    (self.h.request,)).fetchone()
                require(intent and intent["payload_digest"] == digest(batch(self.c,role,self.h.request).encode()))
            self.before_go(db,role)
            require(self.call(role,"go") is True)
        data = self.call(role,"started")
        require(data["id"]==a.native)
        job_group(data["group"],a.native)
        t["group"] = data["group"]
        self.event("batch_entered",role=role,native=a.native)

    def finish(self,role,seconds):
        t = self.tasks[role]
        a = Allocation(**t["allocation"])
        failed = role=="B" and self.c["case"]=="failed"
        def done():
            self.observe(role)
            if failed:
                self.probe._cluster(a)
                require(all(r[0]!=a.native for r in _rows(self.probe(_QUEUE),6)))
                times = failed_batch(self.probe(_ACCOUNT+("--jobs="+a.native,)),a)
            else:
                times = (self.probe.finished(a,stop_on_failure=True)
                         if "research" in self.c else self.probe.finished(a))
            released(t["group"],a.native)
            self.probe.idle(a)
            return times
        begin,end = retry(done,seconds,interval=2 if "research" in self.c else .25)
        self.times[role] = (begin,end)
        if role not in ("A","R"):
            if failed:
                with self.acc.transaction() as db:
                    self.auth._admin(db,self.admin)
                    require(self.c["case"]=="failed" and role=="B")
                    require(done()==(begin,end))
                    db.execute("CREATE TABLE failure_review(request TEXT PRIMARY KEY, outcome TEXT, checked INTEGER)")
                    db.execute("INSERT INTO failure_review VALUES(?,?,?)",(t["request"],"FAILED/7:0",end))
                    result = db.execute("""UPDATE ordinary_admission SET finished=?
                        WHERE request=? AND allocation=? AND finished IS NULL""",
                        (end,t["request"],canonical(asdict(a))))
                    require(result.rowcount==1)
            elif not self.c.get("dynamic"):
                self.gate.settle(t["request"],self.probe)
        self.event("terminal_and_released",role=role,native=a.native,start=begin,end=end,
                   state="FAILED" if failed else "COMPLETED",exit="7:0" if failed else "0:0",
                   reviewed_failure=failed)

    def verify(self):
        proof = self.call("A","verify")
        if proof == "PRIMARY_MISSING":
            raise MissingPrimary()
        d = json.loads(proof)
        require(d["origin"]==asdict(self.o) and d["end"]==self.times["A"][1])
        target = self.tasks["A"]["spec"]["steps"] if self.c.get("dynamic") else 6000000
        require(0 < d["proof"]["step"] < d["proof"]["target_step"] == target)
        return proof

    def reserve_next(self,proof):
        def check(db):
            _enrolled(db,self.o,self.peers[owner(self.c,"A")])
            _drained(db,CLUSTER)
            self.probe.idle(self.o.allocation)
        with self.acc.transaction() as db:
            check(db)
            require(self.verify()==proof)
            req = _reserve(db,proof)
        with self.acc.transaction() as db:
            check(db)
            require(self.verify()==proof)
            self.h = _take(db,req,proof)
        with self.acc.transaction() as db:
            check(db)
            require(self.verify()==proof)
            _dispatch_intent(db,self.h,digest(batch(self.c,"R",req).encode()))
        self.tasks["R"] = dict(self.task("R",req),handoff=asdict(self.h))
        self.prepare_resume()
        return self.submit("R")

    def prepare_resume(self):
        pass

    def run(self):
        dummy = Allocation(CLUSTER,NODE,self.o_uid(),"1","mdq-"+uuid.uuid4().hex,"2025-01-01T00:00:00")
        self.probe.idle(dummy)
        self.event("preflight",case=self.c["case"],logical=self.logical,image=self.c["image"],
                   gmx_sha256=self.c["pin"],run=self.c["run"])
        for role in ("A","B","C"):
            self.tasks[role]["input"] = self.call(role,"prep")
        self.submit("A")
        self.go("A")
        for role in ("B","C"):
            self.gate.admit(CLUSTER,self.tasks[role]["request"])
            self.event("ordinary_admitted",role=role)
        with self.acc.transaction() as db:
            _enrolled(db,self.o,self.peers[owner(self.c,"A")])
            require(db.execute("SELECT count(*) FROM ordinary_admission WHERE finished IS NULL").fetchone()[0]==2)
            self.before_pause(db)
            require(self.call("A","pause") is True)
        self.event("pause_requested",native=self.o.allocation.native,logical=self.logical)
        self.finish("A",145)
        proof = self.verify()
        self.event("verified_pause",native_exit=1,proof_sha256=digest(proof.encode()),**json.loads(proof)["proof"])
        for role in ("B","C"):
            self.submit(role)
            self.go(role)
            self.finish(role,90)
        require(self.times["A"][1] <= self.times["B"][0] <= self.times["B"][1] <= self.times["C"][0])
        if self.c["case"]=="missing":
            require(self.call("A","withhold",proof=proof)=="WITHHELD")
            try:
                self.reserve_next(proof)
            except MissingPrimary:
                pass
            else:
                raise EvidenceError("Missing primary reached resume path")
            with self.acc.transaction() as db:
                require(db.execute("SELECT count(*) FROM single_resume").fetchone()[0]==0)
            require(not (self.root/"R.lookup").exists())
            self.probe.idle(self.o.allocation)
            self.event("negative_pass",reason="PRIMARY_MISSING",resume_dispatches=0)
            return
        self.reserve_next(proof)
        self.go("R")
        self.finish("R",650)
        require(self.times["C"][1] <= self.times["R"][0])
        self.complete_resume(proof,6000000)

    def complete_resume(self,proof,target):
        result = self.call("R","result")
        require(result["start_step"] == json.loads(proof)["proof"]["step"])
        require(result["final_step"] == target and result["verified_outputs"]==3)
        with self.acc.transaction() as db:
            _enrolled(db,self.o,self.peers[owner(self.c,"A")])
            _claimed(db,self.h)
            db.execute("INSERT INTO resume_observed VALUES(?,?,?,?)",
                       (self.h.request,canonical(self.tasks["R"]["allocation"]),result["final_step"],result["checkpoint"]))
        self.event("verified_resume",native=self.tasks["R"]["allocation"]["native"],logical=self.logical,epoch=2,request=self.h.request,**result)

    def o_uid(self):
        return self.bindings[owner(self.c,"A")].uid


def controller(c, audit, trial_class=Trial, *, catalog=None):
    root = home(c,"ctl")
    require(os.getuid()==c["users"]["ctl"])
    state = root/"state"
    lock = (state/"exclusive.lock").open("ab")
    fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
    path = root/"control.sock"
    require(len(os.fsencode(path)) < 100)
    if (audit or c.get("node_mode")) and path.is_socket():
        require(path.lstat().st_uid==os.getuid() and not path.is_symlink())
        path.unlink()
    peers = {}
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(path))
        path.chmod(0o666)  # Directory owner controls replacement. Verify SO_PEERCRED on both sides.
        listener.listen(2)
        print("PILOT_READY",flush=True)
        listener.settimeout(60)
        try:
            while len(peers)<2:
                conn,_ = listener.accept()
                conn.settimeout(150)
                roles = [r for r in ("a","b") if peer_uid(conn)==c["users"][r]]
                require(len(roles)==1 and roles[0] not in peers)
                who = roles[0]
                require(receive(conn)==handshake(c,who))
                peers[who]=conn
            if catalog is not None:
                require(c.get("dynamic") and not audit)
                return catalog(peers)
            if audit:
                if c.get("node_mode"):
                    from node import audit_records
                    return audit_records(c,state,peers)
                roles = [q.stem for q in sorted(state.glob("*.lookup"))] if c.get("dynamic") else ROLE
                for role in roles:
                    q = state/(role+".lookup")
                    if q.exists():
                        channel = peers[owner(c,role)]
                        send(channel,dict(get(q),op="lookup"))
                        result = receive(channel)["ok"]
                        print(canonical(dict(role=role,state=result["status"],native=result.get("native"))),flush=True)
                return
            # Never start over after a partial attempt. Audit mode only.
            with (state/"events.jsonl").open("x") as report:
                trial = trial_class(c,peers,report)
                try:
                    trial.run()
                except Exception as exc:
                    trial.event("blocked",reason=type(exc).__name__)
                    raise
        finally:
            for s in peers.values():
                try:
                    send(s,{"op":"close"})
                except OSError:
                    pass
                s.close()
            path.unlink(missing_ok=True)
            lock.close()


if __name__ == "__main__":
    raise SystemExit("Use node.py on a configured offline CPU node.")
