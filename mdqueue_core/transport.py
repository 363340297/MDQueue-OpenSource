"""Opt-in local command transport for a separately trusted worker.

This is not a remote account binding or privilege broker. The web demo
never constructs it. Only a local unprivileged deployment operator may
configure the executable directory and identity. These tests use fixture
executables; real Slurm has not been invoked or qualified.
"""
from pathlib import Path
import os
import pwd
import re
import selectors
import signal
import stat
import subprocess
import tempfile
import time

from .slurm_adapter import MARKER,ObservationError

COMMANDS=("scontrol","squeue","sacct","sbatch")
FORMAT="--format=JobIDRaw%30,User%64,Cluster%64,JobName%64,Submit%32"


def _file_signature(path,allowed_uid):
    s=path.lstat()
    if (not stat.S_ISREG(s.st_mode) or s.st_uid not in (0,allowed_uid)
            or s.st_mode&0o022 or s.st_mode&(stat.S_ISUID|stat.S_ISGID)
            or not s.st_mode&0o111 or s.st_nlink!=1):
        raise ValueError("Untrusted command file")
    return (s.st_dev,s.st_ino,s.st_uid,s.st_mode,s.st_size,s.st_mtime_ns,s.st_ctime_ns)


class BoundLocalTransport:
    def __init__(self,command_dir: Path,private_home: Path,*,allow_dispatch=False,
                 timeout=10,max_output=2_000_000):
        uid=os.getuid()
        if uid==0 or uid!=os.geteuid() or os.getgid()!=os.getegid():
            raise ValueError("An unprivileged unmapped OS identity is required")
        if type(allow_dispatch) is not bool or not 0<timeout<=60 or not 1<=max_output<=2_000_000:
            raise ValueError("Invalid transport limits")
        self.uid,self.owner=uid,pwd.getpwuid(uid).pw_name
        self.command_dir,self.home=Path(command_dir),Path(private_home)
        self._directory(self.command_dir,private=False)
        self._directory(self.home,private=True)
        self.commands={name:self.command_dir/name for name in COMMANDS}
        self.signatures={name:_file_signature(path,uid) for name,path in self.commands.items()}
        self.allow_dispatch=allow_dispatch
        self.timeout,self.max_output=timeout,max_output

    def _directory(self,path,private):
        if not path.is_absolute() or path.resolve(strict=True)!=path:
            raise ValueError("Trusted directories must be canonical and absolute")
        s=path.lstat()
        if (not stat.S_ISDIR(s.st_mode) or s.st_uid not in ((self.uid,) if private else (0,self.uid))
                or s.st_mode&(0o077 if private else 0o022)):
            raise ValueError("Untrusted command or state directory")

    def _validate(self,argv,data):
        if type(argv) is not tuple or not argv or any(type(x) is not str or "\x00" in x or len(x)>4096 for x in argv):
            raise ValueError("Invalid fixed command arguments")
        command=argv[0]
        if command not in self.commands:
            raise ValueError("Command not permitted")
        if command!="sbatch" and data is not None:
            raise ValueError("Unexpected command input")
        if command=="scontrol":
            valid=argv==("scontrol","show","config")
        elif command=="squeue":
            valid=(len(argv)==6 and argv[1:4]==("--me","--local","--noheader")
                   and (argv[4].startswith("--name=") and MARKER.fullmatch(argv[4][7:]) is not None) and argv[5]=="--format=%i|%u|%j")
        elif command=="sacct":
            valid=(len(argv)==10 and argv[1:6]==("--local","--allocations","--noheader","--parsable2","--duplicates")
                   and argv[6]=="--user="+self.owner and (argv[7].startswith("--name=") and MARKER.fullmatch(argv[7][7:]) is not None)
                   and re.fullmatch(r"--starttime=\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",argv[8])
                   and argv[9]==FORMAT)
        else:
            if not self.allow_dispatch:
                raise ValueError("Explicit dispatch enablement required")
            valid=(len(argv)==10 and argv[1]=="--parsable" and self._job_name(argv[2])
                   and self._workdir(argv[3]) and argv[4:6]==("--export=NIL","--ntasks=1")
                   and self._integer(argv[6],"--cpus-per-task=",1,256)
                   and self._integer(argv[7],"--time=",1,10080)
                   and argv[8:10]==("--output=slurm-%j.out","--error=slurm-%j.err")
                   and type(data) is bytes and 1<=len(data)<=65536)
        if not valid:
            raise ValueError("Command arguments not permitted")
        return command

    @staticmethod
    def _job_name(value):
        return value.startswith("--job-name=") and MARKER.fullmatch(value[11:]) is not None

    @staticmethod
    def _integer(value,prefix,low,high):
        digits=value[len(prefix):] if value.startswith(prefix) else ""
        return bool(re.fullmatch(r"[0-9]{1,5}",digits)) and low<=int(digits)<=high

    @staticmethod
    def _workdir(value):
        prefix="--chdir="
        return (value.startswith(prefix) and Path(value[len(prefix):]).is_absolute()
                and not any(c in value for c in ("\r","\n","%")))

    @staticmethod
    def _stop(proc):
        # Stop only the child command session created by this transport,
        # never a scheduler job. An already accepted job remains UNKNOWN.
        try:
            os.killpg(proc.pid,signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait()

    def __call__(self,argv,data=None):
        try:
            command=self._validate(argv,data)
            if os.getuid()!=self.uid or os.geteuid()!=self.uid:
                raise ValueError("Worker identity changed")
            self._directory(self.command_dir,private=False)
            self._directory(self.home,private=True)
            path=self.commands[command]
            if _file_signature(path,self.uid)!=self.signatures[command]:
                raise ValueError("Trusted command changed; restart after review")
            environment={"PATH":"/usr/bin:/bin","HOME":str(self.home),"LC_ALL":"C","TZ":"UTC"}
            # Local private anonymous temp file avoids pipe deadlock while
            # keeping a bounded script off the command line and environment.
            with tempfile.TemporaryFile(dir=self.home) as inp:
                if data is not None:
                    inp.write(data)
                inp.seek(0)
                with subprocess.Popen((str(path),)+argv[1:],stdin=inp,stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE,cwd=self.home,env=environment,
                                      shell=False,start_new_session=True,close_fds=True) as proc:
                    with selectors.DefaultSelector() as sel:
                        streams={proc.stdout:bytearray(),proc.stderr:bytearray()}
                        for stream in streams:
                            sel.register(stream,selectors.EVENT_READ)
                        deadline=time.monotonic()+self.timeout
                        try:
                            while sel.get_map():
                                left=deadline-time.monotonic()
                                if left<=0:
                                    raise TimeoutError()
                                for key,_ in sel.select(left):
                                    chunk=os.read(key.fileobj.fileno(),65536)
                                    if not chunk:
                                        sel.unregister(key.fileobj)
                                    else:
                                        streams[key.fileobj].extend(chunk)
                                        if sum(map(len,streams.values()))>self.max_output:
                                            raise ValueError("Command output limit")
                            remaining=deadline-time.monotonic()
                            if remaining<=0:
                                raise TimeoutError()
                            if proc.wait(timeout=remaining)!=0 or streams[proc.stderr]:
                                raise ValueError("Command error or warning")
                            return streams[proc.stdout].decode("utf-8")
                        except BaseException:
                            self._stop(proc)
                            raise
        except Exception:
            # Raw stdout/stderr, path, environment, and inputs never escape.
            raise ObservationError("Local command refused, failed, or uncertain") from None
