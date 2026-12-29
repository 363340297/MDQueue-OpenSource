"""Trusted single-owner TPR intake. No network workers, shell, resume or Slurm."""
import argparse
import errno
from contextlib import closing, contextmanager
from getpass import getpass
from hashlib import sha256
import math
import os
from pathlib import Path
import pwd
import re
import stat
import sqlite3
import subprocess
import sys
import time
import uuid

from .accounts import Accounts, AccessDenied
from .checkpoint import _file, _validate_outputs
from .ledger import Journal, RequestConflict
from .native import NativeReader, _program
from .priority_gate import _OutputSet
from .progress import read_progress
from .sample_queue import private, slot, validate
from .segment_log import _FATAL
from .slot_probe import require
from .web import LocalServer

MAX_INPUT = 8 << 20
MAX_RUN = 300
MAX_BYTES = 128 << 20
FLAGS = ("mdrun", "-s", "md.tpr", "-deffnm", "md", "-ntmpi", "1",
         "-ntomp", "1", "-nb", "cpu", "-pin", "off")
ALLOWED = {
    "interactiveMD": ("false",), "continuation": ("false",), "QMMM": ("false",),
    "pull": ("false",), "awh": ("false",), "rotation": ("false",),
    "simulated-tempering": ("false",), "nwall": ("0",), "swapcoords": ("no",),
    "free-energy": ("no",), "disre": ("No",), "orire-fc": ("0",),
    "cutoff-scheme": ("Verlet",), "pbc": ("xyz",), "vdw-type": ("Cut-off",),
    "coulombtype": ("Cut-off", "PME"), "nstxout": ("0",), "nstvout": ("0",),
    "nstfout": ("0",), "tinit": ("0",),
}
INTERVALS = ("nstenergy", "nstlog", "nstxout-compressed")


def inspect(reader, fd, *, ordinary=False, research=None):
    """Additional product limits over the existing full pinned binary reader."""
    seen, modules = {}, []

    def visit(line):
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not sep:
            return
        if key == "active":
            require(len(modules)<4 and value=="false")
            modules.append(value)
        if key in ALLOWED or key in INTERVALS or key == "dt":
            require(key not in seen)
            seen[key] = value

    data = reader("tpr", fd, inspect_tpr=visit)
    require(type(ordinary) is bool)
    atoms, steps, work = (10240, 200000, 2048000000) if ordinary else (10000, 2000000, 200000000)
    if research is not None:
        from .research import MAXIMA, output_budget
        require(ordinary)
        atoms, steps, work = (MAXIMA[k] for k in ("atoms","steps","atom_steps"))
    require(data.complete and data.initial_step == 0 and 1 <= data.atoms <= atoms
            and 1 <= data.nsteps <= steps and data.atoms * data.nsteps <= work)
    require(modules == ["false"] * 4 and all(seen.get(k) in v for k,v in ALLOWED.items()))
    require(0 < float(seen.get("dt", "nan")) <= .005)
    for key in INTERVALS:
        interval = int(seen.get(key, "0"))
        require(0 < interval <= data.nsteps and data.nsteps // interval <= 5000)
    if research is None:
        require((1 + data.nsteps // int(seen["nstxout-compressed"])) * data.atoms <= 4000000)
    else:
        output_budget(data,[int(seen[k]) for k in INTERVALS],research)
    return data


def identity(path):
    s = private(path).stat()
    return f"{s.st_dev}-{s.st_ino}"


@contextmanager
def folder(path, expected):
    require(identity(path) == expected)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        require(os.path.samestat(path.lstat(), os.fstat(fd)))
        yield fd
        require(identity(path) == expected and os.path.samestat(path.lstat(), os.fstat(fd)))
    finally:
        os.close(fd)


def contents(fd, info, limit=MAX_INPUT):
    require(0 < info.st_size <= limit)
    data = os.pread(fd, info.st_size, 0)
    require(len(data) == info.st_size)
    return data


def digest(data):
    return sha256(data).hexdigest()


class Intake:
    tpr_intake = True

    def __init__(self, root, *, create=None):
        self.root = private(Path(root))
        self.uid = os.getuid()
        require(self.uid != 0 and self.uid == os.geteuid() and os.getgid() == os.getegid())
        for parent in self.root.parents:
            s = parent.stat()
            require(s.st_uid in (0,self.uid) and
                    (not s.st_mode & 0o022 or (s.st_uid == 0 and s.st_mode & stat.S_ISVTX)))
        self.inbox = self.root / "inbox"
        self.jobs = self.root / "jobs"
        lock = self.root / "worker.lock"
        if create is not None:
            name, password, program, pin, build = create
            Accounts._name(name)
            Accounts._password_bytes(password,creation=True)
            require(not any(self.root.iterdir()))
            NativeReader(program,pin,self.root,build=build)
            for p in (self.inbox,self.jobs):
                p.mkdir(mode=0o700)
            lock.touch(mode=0o600,exist_ok=False)
        Journal._check_private(lock,is_dir=False)
        if create is None:
            Journal._check_private(self.root/"accounts.sqlite3",is_dir=False)
            # Reject other queue modes before Accounts can create any tables.
            with closing(sqlite3.connect((self.root/"accounts.sqlite3").as_uri()+"?mode=ro",uri=True)) as db:
                try:
                    row, = db.execute("SELECT * FROM local_owner").fetchall()
                except sqlite3.Error as exc:
                    raise ValueError("Wrong workspace") from exc
                require(row[1:7]==self._identity())
        self.accounts = Accounts(self.root)
        if create is not None:
            with self.accounts.transaction() as db:
                member = self.accounts._create(db,name,password,"member")
                db.execute("""CREATE TABLE local_owner(owner TEXT PRIMARY KEY, uid INTEGER,
                    os_name TEXT, root TEXT, inbox TEXT, jobs TEXT, lock TEXT,
                    program TEXT, pin TEXT, build TEXT)""")
                db.execute("INSERT INTO local_owner VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (member.user_id,*self._identity(),str(program),pin,build))
                db.execute("""CREATE TABLE inputs(id TEXT PRIMARY KEY, name TEXT UNIQUE,
                    digest TEXT UNIQUE, atoms INTEGER, steps INTEGER, payload BLOB)""")
                db.execute("""CREATE TABLE jobs(id INTEGER PRIMARY KEY, request TEXT UNIQUE,
                    owner TEXT REFERENCES users(user_id), label TEXT, input_id TEXT REFERENCES inputs(id),
                    priority TEXT, state TEXT, created INTEGER, updated INTEGER, step INTEGER,
                    observed INTEGER, reason TEXT, code INTEGER, frame BLOB, checksum TEXT)""")
        with self.accounts.transaction() as db:
            self.config, = db.execute("SELECT * FROM local_owner").fetchall()
        self.db_id = self._db_id()
        self.check()

    def _identity(self):
        lock = self.root / "worker.lock"
        Journal._check_private(lock,is_dir=False)
        s = lock.lstat()
        return (os.getuid(),pwd.getpwuid(os.getuid()).pw_name,identity(self.root),
                identity(self.inbox),identity(self.jobs),f"{s.st_dev}-{s.st_ino}")

    def _db_id(self):
        Journal._check_private(self.accounts.path,is_dir=False)
        s = self.accounts.path.lstat()
        return (s.st_dev,s.st_ino)

    def check(self):
        require(self._db_id()==self.db_id)
        require(self.uid == os.geteuid() == os.getuid() and self._identity()==tuple(self.config)[1:7])

    def reader(self):
        self.check()
        c = self.config
        return NativeReader(c["program"], c["pin"], self.root, build=c["build"])

    def load(self, name):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,39}\.tpr",name):
            raise ValueError("Use a simple inbox filename")
        reader = self.reader()
        with folder(self.inbox,self.config["inbox"]) as directory:
            with _file(directory,name) as (fd,info):
                require(not info.st_mode & 0o077)
                raw = contents(fd,info)
                meta = inspect(reader,fd)
                require(contents(fd,info)==raw)
        pin = digest(raw)
        self.check()
        with self.accounts.transaction() as db:
            old = db.execute("SELECT * FROM inputs WHERE name=? OR digest=?",(name,pin)).fetchall()
            if old:
                if len(old)!=1 or old[0]["name"]!=name or old[0]["payload"]!=raw:
                    raise RequestConflict("Use a new filename or the existing input")
                return old[0]["id"]
            require(db.execute("SELECT count(*) FROM inputs").fetchone()[0]<32)
            key = str(uuid.uuid4())
            db.execute("INSERT INTO inputs VALUES(?,?,?,?,?,?)",
                       (key,name,pin,meta.atoms,meta.nsteps,raw))
            return key

    def owner(self, db, token):
        self.check()
        user = self.accounts._principal(db,token)
        if user.role!="member" or user.user_id!=self.config["owner"]:
            raise AccessDenied()
        return user.user_id

    def inputs(self, token):
        with self.accounts.transaction() as db:
            self.owner(db,token)
            return [dict(x) for x in db.execute("SELECT id,name,digest,atoms,steps FROM inputs ORDER BY rowid DESC")]

    def admit(self, db, label, input_id, priority):
        validate(label,"quick")
        Journal._request_id(input_id)
        require(priority in ("normal","exploration"))
        row = db.execute("SELECT steps,digest,atoms FROM inputs WHERE id=?",(input_id,)).fetchone()
        if not row or db.execute("SELECT count(*) FROM jobs").fetchone()[0]>=100:
            raise RequestConflict("Unknown input or queue full")
        return dict(total_steps=row["steps"],sha256=row["digest"],atoms=row["atoms"])

    def preflight(self, token, **fields):
        with self.accounts.transaction() as db:
            self.owner(db,token)
            return self.admit(db,**fields)

    def submit(self, token, request_id, label, input_id, priority):
        Journal._request_id(request_id)
        with self.accounts.transaction() as db:
            owner = self.owner(db,token)
            row = db.execute("SELECT owner,label,input_id,priority FROM jobs WHERE request=?",
                             (request_id,)).fetchone()
            from mdqueue_core.ai_gateway import reserve
            reserve(db,token,request_id,label,input_id,priority,row is not None)
            if row is not None:
                if tuple(row)!=(owner,label,input_id,priority):
                    raise RequestConflict("Request already bound")
            else:
                self.admit(db,label,input_id,priority)
                now = int(time.time())
                db.execute("""INSERT INTO jobs(request,owner,label,input_id,priority,state,created,updated)
                           VALUES(?,?,?,?,?,'QUEUED',?,?)""",(request_id,owner,label,input_id,priority,now,now))
        return self.reconcile(token,request_id)

    def reconcile(self, token, request_id):
        Journal._request_id(request_id)
        for task in self.list_tasks(token):
            if task["request_id"]==request_id:
                return task
        raise AccessDenied()

    def list_tasks(self, token):
        self.check()
        with self.accounts.transaction() as db:
            owner = self.owner(db,token)
            rows = db.execute("""SELECT j.request request_id,label,priority,state execution_state,
                created,updated,step steps,observed,reason,code exit_code,checksum result_sha256,
                i.name input_name,i.steps total_steps,i.digest input_sha256,i.atoms
                FROM jobs j JOIN inputs i ON j.input_id=i.id WHERE owner=?
                ORDER BY priority='exploration',j.id""",(owner,)).fetchall()
            # The local claim is committed under this transaction. Inspect the
            # lock only for an active claim. There is no implicit redispatch.
            active = any(r["execution_state"] in ("PREPARING","RUNNING","VERIFYING") for r in rows)
            free = False
            if active:
                with slot(self.root) as available:
                    free = available
            items = [dict(r,receipt="CPU",submission_state="LOCAL") for r in rows]
            for t in items:
                if free and t["execution_state"] in ("PREPARING","RUNNING","VERIFYING"):
                    t.update(execution_state="UNKNOWN",reason="INTERRUPTED")
            lost = any(t["execution_state"]=="UNKNOWN" for t in items)
            busy = any(t["execution_state"] in ("PREPARING","RUNNING","VERIFYING") for t in items)
            for t in items:
                if t["execution_state"]=="QUEUED":
                    t.update(waiting_for_review=lost,reason=None if lost else "SLOT" if busy else "OPERATOR_CPU")
            return items

    def result(self, token, request_id):
        Journal._request_id(request_id)
        with self.accounts.transaction() as db:
            owner = self.owner(db,token)
            row = db.execute("SELECT frame,checksum FROM jobs WHERE request=? AND owner=? AND state='COMPLETED'",
                             (request_id,owner)).fetchone()
            if not row or not row[0] or digest(row[0])!=row[1]:
                raise AccessDenied()
            return row[0]


def take(queue):
    queue.check()
    with queue.accounts.transaction() as db:
        db.execute("""UPDATE jobs SET state='UNKNOWN',reason='INTERRUPTED',updated=?
                      WHERE state IN ('PREPARING','RUNNING','VERIFYING')""",(int(time.time()),))
        if db.execute("SELECT 1 FROM jobs WHERE state='UNKNOWN'").fetchone():
            return "UNKNOWN"
        job = db.execute("""SELECT j.*,i.steps,i.atoms,i.digest,i.payload FROM jobs j
                         JOIN inputs i ON i.id=j.input_id JOIN users u ON u.user_id=j.owner
                         WHERE j.state='QUEUED' AND j.owner=? AND u.enabled=1 AND u.role='member'
                         ORDER BY j.priority='exploration',j.id LIMIT 1""",(queue.config["owner"],)).fetchone()
        if job is None:
            return "IDLE"
        require(db.execute("UPDATE jobs SET state='PREPARING',updated=? WHERE id=? AND state='QUEUED'",
                           (int(time.time()),job["id"])).rowcount==1)
        return job


def record(queue, job, state, *, step=None, reason=None, code=None, frame=None):
    queue.check()
    now = int(time.time())
    with queue.accounts.transaction() as db:
        row = db.execute("""UPDATE jobs SET state=?,reason=?,code=?,updated=?,frame=?,checksum=?,
                       step=coalesce(?,step), observed=coalesce(?,observed)
                       WHERE id=? AND owner=? AND request=? AND state IN ('PREPARING','RUNNING','VERIFYING')""",
                       (state,reason,code,now,frame,digest(frame) if frame else None,step,
                        now if step is not None else None,job["id"],job["owner"],job["request"]))
        require(row.rowcount==1)
    return state


def verify(reader, fd, job):
    with _file(fd,"md.cpt") as (f,_):
        final = reader("cpt",f)
    require(final.complete and (final.step,final.atoms)==(job["steps"],job["atoms"]))
    _validate_outputs(fd,final.outputs,_OutputSet(("md.log","md.xtc","md.edr")))
    for name in ("md.log","stderr.txt"):
        with _file(fd,name) as (f,s):
            data = contents(f,s,16<<20)
            require(not _FATAL.search(data))
            if name=="md.log":
                require(b"Finished mdrun" in data)
    with _file(fd,"md.gro") as (f,s):
        frame = contents(f,s,1<<20)
    return validate_frame(frame,job["atoms"])


def validate_frame(frame,atoms):
    lines = frame.splitlines()
    require(len(lines)==atoms+3 and int(lines[1])==atoms)
    for i,line in enumerate(lines[2:-1],1):
        require(len(line)==68 and int(line[15:20])==i and
                all(math.isfinite(float(line[j:j+8])) for j in range(20,68,8)))
    box = list(map(float,lines[-1].split()))
    require(len(box) in (3,9) and all(math.isfinite(v) for v in box) and min(box[:3])>0)
    return frame


# Fixed launcher in a fresh isolated interpreter. No caller-supplied code.
_LAUNCH = """import os,resource,sys
fd=int(sys.argv[1])
os.fchdir(fd)
os.close(fd)
resource.setrlimit(resource.RLIMIT_CORE,(0,0))
for k,v in ((resource.RLIMIT_CPU,int(sys.argv[2])),(resource.RLIMIT_FSIZE,int(sys.argv[3]))):
    _,hard=resource.getrlimit(k)
    if hard!=resource.RLIM_INFINITY:v=min(hard,v)
    resource.setrlimit(k,(v,v))
if sys.platform=="linux":
    _,hard=resource.getrlimit(resource.RLIMIT_AS)
    v=2<<30
    if hard!=resource.RLIM_INFINITY:v=min(hard,v)
    resource.setrlimit(resource.RLIMIT_AS,(v,v))
os.execv(sys.argv[4],sys.argv[4:])
"""


def execute(queue, reader, job):
    require(job["digest"]==digest(job["payload"]) and len(job["payload"])<=MAX_INPUT)
    require(job["priority"] in ("normal","exploration"))
    request = Journal._request_id(job["request"])
    workspace = queue.jobs/request
    with folder(queue.jobs,queue.config["jobs"]) as parent:
        os.mkdir(request,mode=0o700,dir_fd=parent)
        work_id = identity(workspace)
    with folder(workspace,work_id) as fd:
        require(not os.listdir(fd))
        with os.fdopen(os.open("md.tpr",os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,
                               0o400,dir_fd=fd),"wb") as out:
            out.write(job["payload"])
            out.flush()
            os.fsync(out.fileno())
        with _file(fd,"md.tpr") as (f,s):
            meta = inspect(reader,f)
            require((meta.nsteps,meta.atoms)==(job["steps"],job["atoms"]))
            require(digest(contents(f,s))==job["digest"])
            queue.check()
            require(identity(workspace)==work_id and os.listdir(fd)==["md.tpr"])
            require(reader.signature==_program(reader.program,reader.pin,time.monotonic()+10))
            env = dict(HOME=str(workspace),TMPDIR=str(workspace),LC_ALL="C",TZ="UTC",
                       PATH=os.defpath,GMX_NO_QUOTES="1",OMP_NUM_THREADS="1",OPENBLAS_NUM_THREADS="1")
            cmd = [sys.executable,"-I","-B","-c",_LAUNCH,str(fd),str(MAX_RUN),
                   str(MAX_BYTES),str(reader.program),*FLAGS]
            with os.fdopen(os.open("stderr.txt",os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,
                                   0o600,dir_fd=fd),"wb") as err:
                with subprocess.Popen(cmd,umask=0o077,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                                      stderr=err,pass_fds=(fd,),start_new_session=True,env=env) as child:
                    reason = None
                    try:
                        deadline = time.monotonic()+MAX_RUN
                        record(queue,job,"RUNNING")
                        step = 0
                        while child.poll() is None:
                            try:
                                child.wait(.2)
                            except subprocess.TimeoutExpired:
                                if time.monotonic()>deadline:
                                    reason = "TIMEOUT"
                                    break
                                queue.check()
                                require(identity(workspace)==work_id)
                                try:
                                    clock = read_progress(workspace/"md.log")
                                except FileNotFoundError:
                                    continue
                                if clock.clock_valid and clock.target_step==job["steps"] and step<clock.step<job["steps"]:
                                    step = clock.step
                                    record(queue,job,"RUNNING",step=step)
                    finally:
                        if child.poll() is None:
                            child.kill()
                        code = child.wait()
            require(digest(contents(f,s))==job["digest"])
        if code or reason:
            return record(queue,job,"FAILED",reason=reason or "MDRUN",code=code)
        record(queue,job,"VERIFYING",code=0)
        frame = verify(reader,fd,job)
    queue.check()
    return record(queue,job,"COMPLETED",step=job["steps"],frame=frame,code=0)


def work_once(queue):
    with slot(queue.root) as free:
        if not free:
            return "BUSY"
        reader = queue.reader()
        job = take(queue)
        if isinstance(job,str):
            return job
        try:
            return execute(queue,reader,job)
        except (ValueError,OSError,RuntimeError,KeyError):
            queue.check()
            return record(queue,job,"BLOCKED",reason="OUTPUT")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state",required=True,type=Path)
    actions = parser.add_subparsers(dest="action",required=True)
    init = actions.add_parser("init")
    init.add_argument("name")
    init.add_argument("--gmx",type=Path,required=True)
    init.add_argument("--sha256",required=True)
    init.add_argument("--build",choices=("2026.3","2026.3-Homebrew"),default="2026.3")
    actions.add_parser("import").add_argument("name")
    serve=actions.add_parser("serve")
    serve.add_argument("--port",type=int,default=8768)
    serve.add_argument("--enable-ai",action="store_true")
    for name in ("work-once","drain"):
        sub = actions.add_parser(name)
        sub.add_argument("--allow-local-cpu",action="store_true",required=True)
        if name=="drain":
            sub.add_argument("--limit",type=int,choices=range(1,9),required=True)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.action=="init":
            if not sys.stdin.isatty():
                parser.error("Interactive terminal required")
            secret = getpass("Owner passphrase (15+ characters) ")
            if secret!=getpass("Repeat passphrase "):
                parser.error("Passphrases differ")
            Intake(args.state,create=(args.name,secret,args.gmx,args.sha256,args.build))
            print("Initialized. Place a private TPR in inbox.")
            return 0
        queue = Intake(args.state)
        if args.action=="import":
            key = queue.load(args.name)
            print("Verified input",key)
        elif args.action=="serve":
            with LocalServer(queue,args.port,ai=args.enable_ai) as server:
                print(server.origin,flush=True)
                try:
                    server.serve_forever()
                except KeyboardInterrupt:
                    pass
        else:
            # Stop at the first ambiguous or failed request. New requests
            # can join between claims, with ordinary jobs taken first.
            for _ in range(getattr(args,"limit",1)):
                state = work_once(queue)
                print(state,flush=True)
                if state!="COMPLETED":
                    return 0 if state=="IDLE" else 1
    except (ValueError,OSError,RuntimeError,sqlite3.Error) as exc:
        if isinstance(exc,OSError) and exc.errno==errno.EADDRINUSE:
            parser.exit(1,"Local port busy. Wait for old connections or use a free loopback port.\n")
        if args.action=="import":
            parser.exit(1,"Input refused. Check inbox filename, ownership, mode 0600, pinned version, "
                        "supported MD profile, limits and duplicate names. No task was submitted.\n")
        parser.exit(1,"Refused. Check the owner, private state, pinned binary and queue.\n")
    return 0


if __name__=="__main__":
    raise SystemExit(main())
