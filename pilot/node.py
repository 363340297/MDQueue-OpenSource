"""Opt-in dedicated CPU node. Never initializes a host, OS account or scheduler."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import pilot as p
import bridge as b
import continuous as c
from mdqueue_core.slot_probe import require
from mdqueue_core.ledger import Journal
from mdqueue_core.accounts import Principal
import json, os, pwd, re, socket, stat, subprocess, time, signal
from getpass import getpass

CONFIG=Path("/etc/mdqueue/node.json")
ROOT=Path("/var/lib/mdqueue-node")


def evidence_site(exc):
    # Emit only a location in pinned, trusted code. Never stringify an
    # exception, path, command, credential, environment or frame local.
    if not isinstance(exc, p.EvidenceError):
        return ""
    from mdqueue_core import supervision as s
    sources = {s._identity.__code__: "identity", s._group.__code__: "group",
               s.job_group.__code__: "job-group", s.Supervisor._launch.__code__: "launch",
               s.Supervisor._record.__code__: "reservation",
               s.Supervisor._same_child.__code__: "same-child",
               p.run_batch.__code__: "batch"}
    result = ""
    tb = exc.__traceback__
    while tb is not None:
        site = sources.get(tb.tb_frame.f_code)
        if site is not None:
            result = f" [{site} L{tb.tb_lineno}]"
        tb = tb.tb_next
    return result


def validate(cfg):
    require(type(cfg) is dict and set(cfg)-{"ordinary_threads","research"}=={
        "node","cluster","users","lead","run","pin","gmx","image","limits","minutes","enabled"})
    c.limits(cfg)
    require(type(cfg["enabled"]) is bool and cfg["lead"] in ("a","b"))
    Journal._request_id(cfg["run"])
    for k in ("cluster","node"):
        require(re.fullmatch("[a-z][a-z0-9-]{0,31}",cfg[k]))
    for k in ("image","pin"):
        require(re.fullmatch("[0-9a-f]{64}",cfg[k]))
    require(re.fullmatch(r"/[a-zA-Z0-9_./-]+/gmx",cfg["gmx"]) and ".." not in Path(cfg["gmx"]).parts)
    users=cfg["users"]
    require(set(users)=={"ctl","a","b"} and len(set(users.values()))==3)
    require(all(type(u) is int and 1000<=u<2**31 for u in users.values()))


def checked_config():
    require(sys.flags.isolated and sys.dont_write_bytecode and sys.platform=="linux"
            and sys.version_info[:2]==(3,12) and 0<os.getuid()==os.geteuid()
            and os.getgid()==os.getegid() and hasattr(os,"pidfd_open"))
    p.pinned(CONFIG)
    p.pinned(ROOT)
    p.pinned(Path(sys.executable).resolve())
    require(p.HERE==Path("/opt/mdqueue/pilot") and CONFIG.stat().st_size<4096)
    def unique(pairs):
        require(len(dict(pairs))==len(pairs))
        return dict(pairs)
    cfg=json.loads(CONFIG.read_bytes(),object_pairs_hook=unique)
    validate(cfg)
    p.pinned(p.HERE)
    p.pinned(p.HERE.parent/"mdqueue_core")
    require(not os.path.lexists(p.CONF) and cfg["image"]==p.image_hash())
    p.MESSAGE_LIMIT = (5 if "research" in cfg else 1) << 20
    require(cfg["node"]==socket.gethostname() and not list(Path("/dev").glob("nvidia*"))
            and not Path("/dev/kfd").exists() and not list(Path("/dev").glob("dri/*")))
    require(set(os.listdir("/sys/class/net"))=={"lo"})
    require(not any(" - "+fs+" " in Path("/proc/self/mountinfo").read_text()
                    for fs in ("9p","virtiofs","nfs","nfs4","cifs")))
    require(Path("/sys/fs/cgroup/cgroup.controllers").is_file() and os.cpu_count()==cfg.get("ordinary_threads",1)
            and os.sched_getaffinity(0)==set(range(os.cpu_count())))
    require(Path("/proc/sys/kernel/random/boot_id").is_file())
    gmx=Path(cfg["gmx"])
    p.pinned(gmx)
    require(gmx.is_file() and 0<gmx.stat().st_size<=256<<20 and p.digest(gmx.read_bytes())==cfg["pin"])
    for name in ("squeue","scontrol","sacct","sbatch"):
        path=p.BIN/name
        p.pinned(path)
        require(subprocess.check_output([path,"--version"],env=p.environment(),timeout=5).strip() in (b"slurm 23.11.4", b"slurm-wlm 23.11.4"))
    require(os.getuid() in cfg["users"].values())
    require(stat.S_IMODE(ROOT.stat().st_mode)==0o711 and CONFIG.is_file())
    require(len({pwd.getpwuid(uid).pw_gid for uid in cfg["users"].values()})==3)
    require(os.getgid()==pwd.getpwuid(os.getuid()).pw_gid!=0 and set(os.getgroups())<={os.getgid()})
    for role,uid in cfg["users"].items():
        user=pwd.getpwuid(uid)
        require(user.pw_shell in ("/usr/sbin/nologin","/sbin/nologin") and
                [s.pw_name for s in pwd.getpwall() if s.pw_uid==uid]==[user.pw_name])
        home=ROOT/role
        st=home.lstat()
        require(stat.S_ISDIR(st.st_mode) and st.st_uid==uid and
                stat.S_IMODE(st.st_mode)==(0o711 if role=="ctl" else 0o700))
        if uid==os.getuid():
            for folder in (("state",) if role=="ctl" else ("work","scratch","inbox")):
                Journal._check_private(home/folder,is_dir=True)
    p.NODE=cfg["node"]
    b.CLUSTER=p.CLUSTER=cfg["cluster"]
    # Pin a deployment identity across daemon restarts. Native supervision separately
    # checks the actual kernel boot ID. An interrupted cycle never reopens itself.
    cfg.update(root=str(ROOT),node_mode=True,dynamic=True,dashboard=True,case="normal",boot=cfg["run"])
    return cfg


# Only this controller process can present this object. No string/JSON construction.
class Operator:
    def __init__(self, uid):
        self.uid=uid


class Registry(b.Registry):
    def _principal(self,db,bearer):
        if type(bearer) is Operator:
            require(self.operator is bearer and os.getuid()==bearer.uid)
            row=db.execute("""SELECT user_id,name,role FROM users JOIN site ON operator=user_id
                WHERE enabled=1 AND role='admin'""").fetchone()
            require(row)
            return Principal(*row)
        return super()._principal(db,bearer)


class Board(c.Queue):
    registry=Registry


def audit_records(cfg,state,peers):
    for q in sorted(state.glob("*.lookup")):
        item=p.get(q)
        require(q.stem==Journal._request_id(item["request"]))
        channel=peers[p.owner(cfg,item["role"])]
        p.send(channel,dict(item,op="lookup"))
        result=p.receive(channel)["ok"]
        print(p.canonical(dict(request=q.stem,state=result["status"],native=result.get("native"))),flush=True)


def controller(q):
    config=q.c
    q.lock_lost()
    require(config["enabled"])
    q.accounts.operator=Operator(config["users"]["ctl"])
    admin=q.accounts.operator
    with q.accounts.transaction() as db:
        q.auth._admin(db,admin)
    stop=False
    def drain(*_):
        nonlocal stop
        stop=True
    signal.signal(signal.SIGINT,drain)
    signal.signal(signal.SIGTERM,drain)
    def run(peers):
        while not stop:
            if not c.advance(q,peers,admin):
                # Round-trip both identities before accepting any subsequent work.
                for who,conn in peers.items():
                    require(p.peer_uid(conn)==config["users"][who])
                    p.send(conn,{"op":"ping"})
                    require(p.receive(conn)=={"ok":True})
                time.sleep(2)
    return run


def status_report(q):
    """One ledger snapshot. Never poll, reconcile or mutate a native job here."""
    with q.accounts.transaction() as db:
        phase, beat = db.execute("SELECT phase,beat FROM instance").fetchone()
        window = q.status(db)
        jobs = {}
        previous = {}
        rows = db.execute("""SELECT e.state, EXISTS(
            SELECT 1 FROM attempts a WHERE a.slot=e.slot) FROM entries e""")
        for state, attempted in rows:
            if window == "HALT" and state not in b.FINAL:
                previous[state] = previous.get(state, 0) + 1
                state = "UNKNOWN" if attempted else "BLOCKED"
            jobs[state] = jobs.get(state, 0) + 1
        report = dict(phase=phase, window=window, jobs=jobs)
        if window == "HALT":
            report.update(stale=True, last_recorded_nonfinal=previous,
                          last_heartbeat_unix=beat, action="RECONCILE_ONLY")
        return report


def dispatch(config,args):
    require(config["enabled"] is True)
    uid=os.getuid()
    op,*rest=args
    if op=="batch":
        require(config["enabled"])
        role,request,cycle=rest
        require(uid==config["users"][p.owner(config,role)])
        Journal._request_id(request)
        Journal._request_id(cycle)
        require((role=="R")==(cycle!=request))
        p.batch(dict(config,cycle=cycle),role,request)
        return p.run_batch(dict(config,cycle=cycle),role,request)
    if op=="agent" and not rest:
        who,=(key for key in ("a","b") if config["users"][key]==uid)
        sock=p.home(config,"ctl")/"control.sock"
        for _ in range(180):
            if sock.is_socket() and not sock.is_symlink() and sock.lstat().st_uid==config["users"]["ctl"]:
                return p.agent(config,who)
            time.sleep(.5)
        raise TimeoutError()
    require(uid==config["users"]["ctl"])
    if op=="init":
        name,=rest
        require(sys.stdin.isatty() and config["enabled"])
        secret=getpass("New administrator passphrase ")
        require(secret==getpass("Repeat passphrase "))
        b.Accounts._password_bytes(secret,creation=True)
        b.Accounts._name(name)
        Board(config,new=True).accounts.bootstrap(name,secret)
        return
    q=Board(config)
    if op=="serve" and rest in ([],["--enable-ai"]):
        with b.LocalServer(q,8767,ai=bool(rest)) as server:
            server.serve_forever()
    elif op=="bind":
        name,first,second=rest
        require(sys.stdin.isatty())
        admin=q.accounts.login(name,getpass("Administrator passphrase ")).bearer
        try:
            q.assign(admin,[first,second])
        finally:
            q.accounts.logout(admin)
    elif op=="ai":
        from mdqueue_core.ai_cli import operator
        operator(q,rest,port=8767)
    elif op in ("close-intake","open-intake") and not rest:
        q.maintenance(op=="close-intake")
    elif op=="status" and not rest:
        print(p.canonical(status_report(q)))
    elif op=="audit" and not rest:
        p.controller(config,True)
    elif op=="catalog" and not rest:
        def inventory(peers):
            if "research" in config:
                # Up to eight bounded native reads per identity during offline catalog.
                for conn in peers.values():
                    conn.settimeout(300)
            return q.catalog(peers)
        p.controller(config,False,catalog=inventory)
    elif op=="run" and rest==["--dispatch"]:
        # Acquire the same socket/ledger lock BEFORE examining any prior RUN state.
        p.controller(config,False,catalog=lambda peers:controller(q)(peers))
    else:
        raise ValueError()


if __name__=="__main__":
    os.umask(0o077)
    if sys.argv[1:]==["image"]:
        print(p.image_hash())
    else:
        try:
            cfg=checked_config()
            if sys.argv[1:]!=["check"]:
                sys.exit(dispatch(cfg,sys.argv[1:]))
            who,=(k for k,v in cfg["users"].items() if v==os.getuid())
            base=p.home(cfg,who)
            if who=="ctl":
                p.SlotProbe(p.BIN,base/"state").idle(p.Allocation(
                    p.CLUSTER,p.NODE,cfg["users"]["a"],"1","mdq-"+p.uuid.uuid4().hex,"2025-01-01T00:00:00"))
            else:
                if "research" in cfg:
                    c.research.volume(base,cfg["research"])
                p.NativeReader(cfg["gmx"],cfg["pin"],base/"scratch",timeout=30)
            print("CONFIG_OK")
        except Exception as exc:
            sys.exit("Node refused operation ("+type(exc).__name__+")"+evidence_site(exc)+". Inspect local status. Do not retry a submission.")
