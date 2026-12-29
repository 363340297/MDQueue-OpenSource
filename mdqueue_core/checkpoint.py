"""Offline checkpoint evidence gate, adapted from MDQueue managed runner.

The trusted TPR/CPT reader is explicitly injected and must attest a full
native read, not a partial header. Pass an explicitly pinned native.NativeReader
for local reads. This gate never signals a simulation or starts continuation.
A real deployment must establish worker identity, durable pause intent,
native process/scheduler exit evidence and the native append validation.
"""
from contextlib import contextmanager,closing
from dataclasses import dataclass
from hashlib import sha256,md5
from pathlib import Path
import os
import re
import sqlite3
import stat
import uuid

from .ledger import Journal
from .observations import JobBinding

WINDOW=1024*1024
MAX_INPUT=256*1024*1024


class EvidenceError(ValueError):
    pass


@dataclass(frozen=True)
class InputRead:
    complete: bool
    initial_step: int
    nsteps: int
    atoms: int | None = None


@dataclass(frozen=True)
class OutputRecord:
    name: str
    offset: int
    checksum_bytes: int
    checksum_md5: str


@dataclass(frozen=True)
class CheckpointRead:
    complete: bool
    step: int
    outputs: tuple[OutputRecord,...]
    atoms: int | None = None


@dataclass(frozen=True)
class PauseIntent:
    # Constructed by trusted controller and durably saved before any action.
    binding: JobBinding
    action_id: str
    pid: int
    birth: str
    requested_ns: int
    input_sha256: str
    previous_checkpoint_sha256: str | None
    output_names: tuple[str,...]
    prefix: str


@dataclass(frozen=True)
class ExitEvidence:
    # Individually verified by trusted process/scheduler and segment readers.
    binding: JobBinding
    action_id: str
    pid: int
    birth: str
    observed_ns: int
    scheduler_terminal: bool
    process_absent: bool
    controlled_stop: bool
    fresh_segment_footer: bool
    fatal_diagnostic: bool
    exit_code: int
    reader_profile: str


@dataclass(frozen=True)
class CheckedPause:
    # An evidence record, not authority to perform a real resume.
    action_id: str
    input_sha256: str
    checkpoint_sha256: str
    step: int
    target_step: int


def _digest(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}",value) is not None


def _name(value):
    return (type(value) is str and re.fullmatch(r"[A-Za-z0-9_.-]{1,128}",value)
            and value not in (".",".."))


def _signature(info):
    return (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)


@contextmanager
def _file(directory_fd,name):
    if not _name(name):
        raise EvidenceError("Unsafe artifact name")
    fd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory_fd)
    try:
        info=os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid!=os.getuid()
                or info.st_mode&0o022 or info.st_nlink!=1):
            raise EvidenceError("Unsafe artifact ownership or type")
        yield fd,info
        after=os.fstat(fd)
        current=os.stat(name,dir_fd=directory_fd,follow_symlinks=False)
        if _signature(info)!=_signature(after) or _signature(info)!=_signature(current):
            raise EvidenceError("Artifact changed during validation")
    finally:
        os.close(fd)


def _hash(fd,size):
    if not 0<size<=MAX_INPUT:
        raise EvidenceError("Input/checkpoint size outside offline limit")
    os.lseek(fd,0,os.SEEK_SET)
    left=size;digest=sha256()
    while left:
        block=os.read(fd,min(left,WINDOW))
        if not block:
            raise EvidenceError("Incomplete file read")
        digest.update(block);left-=len(block)
    if os.read(fd,1):
        raise EvidenceError("File changed during read")
    return digest.hexdigest()


def _reader_call(reader,kind,fd):
    # Independent duplicate; native-reader adapter owns no user-supplied paths.
    duplicate=os.dup(fd)
    try:
        os.lseek(duplicate,0,os.SEEK_SET)
        return reader(kind,duplicate)
    finally:
        os.close(duplicate)


def _validate_intent(intent,exit_evidence):
    if type(intent) is not PauseIntent or type(exit_evidence) is not ExitEvidence:
        raise EvidenceError("Typed controller evidence required")
    intent.binding.validate()
    if os.getuid()==0 or os.getuid()!=os.geteuid() or intent.binding.uid!=os.getuid():
        raise EvidenceError("Unprivileged worker identity must match binding")
    try:
        if str(uuid.UUID(intent.action_id))!=intent.action_id or uuid.UUID(intent.action_id).version!=4:
            raise ValueError()
    except (TypeError,ValueError,AttributeError):
        raise EvidenceError("Invalid control action") from None
    if (type(intent.pid) is not int or intent.pid<=0 or type(intent.birth) is not str
            or not re.fullmatch(r"[0-9]{1,24}",intent.birth)
            or type(intent.requested_ns) is not int or intent.requested_ns<=0
            or not _digest(intent.input_sha256)
            or (intent.previous_checkpoint_sha256 is not None and not _digest(intent.previous_checkpoint_sha256))
            or not _name(intent.prefix) or "." in intent.prefix
            or type(intent.output_names) is not tuple or not 1<=len(intent.output_names)<=64
            or not all(_name(n) for n in intent.output_names)
            or len(set(intent.output_names))!=len(intent.output_names)
            or intent.prefix+".log" not in intent.output_names
            or intent.prefix+".cpt" in intent.output_names or intent.prefix+".tpr" in intent.output_names):
        raise EvidenceError("Invalid controller intent")
    e=exit_evidence
    if ((e.binding,e.action_id,e.pid,e.birth)!=(intent.binding,intent.action_id,intent.pid,intent.birth)
            or type(e.observed_ns) is not int or e.observed_ns<intent.requested_ns
            or not all(x is True for x in (e.scheduler_terminal,e.process_absent,e.controlled_stop,e.fresh_segment_footer))
            or e.fatal_diagnostic is not False or type(e.exit_code) is not int
            or e.reader_profile!="gromacs-2026.3" or e.exit_code!=1):
        raise EvidenceError("Verified controlled exit required")


def _validate_outputs(directory_fd,records,intent):
    if type(records) is not tuple or len(records)!=len(intent.output_names):
        raise EvidenceError("Missing output checksum records")
    if not all(type(r) is OutputRecord for r in records):
        raise EvidenceError("Malformed output checksum records")
    if not all(_name(r.name) for r in records) or set(r.name for r in records)!=set(intent.output_names):
        raise EvidenceError("Unexpected output set")
    snapshots = {}
    for record in records:
        offset,length=record.offset,record.checksum_bytes
        if (type(offset) is not int or not 0<offset<=2**63-1 or type(length) is not int
                or length!=min(offset,WINDOW) or type(record.checksum_md5) is not str
                or not re.fullmatch(r"[0-9a-f]{32}",record.checksum_md5)):
            raise EvidenceError("Invalid checkpoint output window")
        with _file(directory_fd,record.name) as (fd,info):
            snapshots[record.name] = _signature(info)
            if info.st_size<offset:
                raise EvidenceError("Output shorter than checkpoint position")
            os.lseek(fd,offset-length,os.SEEK_SET)
            left=length
            # MD5 is the GROMACS output-window format, not an authenticator.
            value=md5(usedforsecurity=False)
            while left:
                data=os.read(fd,min(left,WINDOW))
                if not data:
                    raise EvidenceError("Incomplete output-window read")
                value.update(data);left-=len(data)
            if value.hexdigest()!=record.checksum_md5:
                raise EvidenceError("Output checksum mismatch")
    return snapshots


def check_pause(directory: Path,intent: PauseIntent,exit_evidence: ExitEvidence,reader):
    """Verify local artifact snapshots; no fallback to stale previous CPT."""
    try:
        _validate_intent(intent,exit_evidence)
        directory=Path(directory)
        Journal._check_private(directory,is_dir=True)
        if not directory.is_absolute() or directory.resolve(strict=True)!=directory:
            raise EvidenceError("Canonical private working directory required")
        # Binding contains digest of the trusted canonical working directory.
        if sha256(str(directory).encode()).hexdigest()!=intent.binding.workdir_digest:
            raise EvidenceError("Working directory binding mismatch")
        root=os.open(directory,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            directory_info = os.fstat(root)
            if (directory_info.st_uid!=os.getuid() or directory_info.st_mode & 0o077
                    or _signature(directory_info)!=_signature(directory.lstat())):
                raise EvidenceError("Private directory changed")
            with _file(root,intent.prefix+".tpr") as (fd,info):
                input_hash=_hash(fd,info.st_size)
                if input_hash!=intent.input_sha256:
                    raise EvidenceError("Immutable simulation input changed")
                tpr=_reader_call(reader,"tpr",fd)
                if (type(tpr) is not InputRead or tpr.complete is not True
                        or type(tpr.initial_step) is not int or type(tpr.nsteps) is not int
                        or not 0<=tpr.initial_step<=2**53 or not 1<=tpr.nsteps<=2**53
                        or tpr.initial_step+tpr.nsteps>2**53):
                    raise EvidenceError("Invalid or incomplete TPR read")
                target=tpr.initial_step+tpr.nsteps
                with _file(root,intent.prefix+".cpt") as (cfd,cinfo):
                    if not intent.requested_ns<=cinfo.st_mtime_ns<=exit_evidence.observed_ns:
                        raise EvidenceError("Checkpoint not written during this action")
                    cpt_hash=_hash(cfd,cinfo.st_size)
                    if cpt_hash==intent.previous_checkpoint_sha256:
                        raise EvidenceError("Old checkpoint cannot establish controlled exit")
                    cpt=_reader_call(reader,"cpt",cfd)
                    if (type(cpt) is not CheckpointRead or cpt.complete is not True
                            or type(cpt.step) is not int or not tpr.initial_step<cpt.step<target):
                        raise EvidenceError("Incomplete or invalid checkpoint read")
                    if tpr.atoms is not None or cpt.atoms is not None:
                        if (type(tpr.atoms) is not int or type(cpt.atoms) is not int
                                or not 0<tpr.atoms==cpt.atoms):
                            raise EvidenceError("TPR and checkpoint atom counts disagree")
                    snapshots = _validate_outputs(root,cpt.outputs,intent)
                    if _hash(cfd,cinfo.st_size)!=cpt_hash or _hash(fd,info.st_size)!=input_hash:
                        raise EvidenceError("Input/checkpoint changed during checks")
                    for name,signature in snapshots.items():
                        if _signature(os.stat(name,dir_fd=root,follow_symlinks=False))!=signature:
                            raise EvidenceError("Output changed during verification")
                    if (directory.resolve(strict=True)!=directory
                            or _signature(directory_info)!=_signature(directory.lstat())):
                        raise EvidenceError("Working directory changed during verification")
                    return CheckedPause(intent.action_id,input_hash,cpt_hash,cpt.step,target)
        finally:
            os.close(root)
    except EvidenceError:
        raise
    except Exception:
        # Never return actual artifact path, contents or reader diagnostics.
        raise EvidenceError("Checkpoint verification unavailable") from None


class EvidenceRegistry:
    """Private persistent single-use receipt ledger for a trusted operator.

    A consumed receipt represents a verified evidence record only; this
    implementation does not prepare a native scheduler request or resume.
    """
    def __init__(self,directory: Path):
        directory=Path(directory)
        directory.mkdir(mode=0o700,exist_ok=True)
        Journal._check_private(directory,is_dir=True)
        self.path=directory/"evidence.sqlite3"
        try:
            fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
        Journal._check_private(self.path,is_dir=False)
        for suffix in ("-journal","-wal","-shm"):
            item=Path(str(self.path)+suffix)
            if item.exists() or item.is_symlink():
                Journal._check_private(item,is_dir=False)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS verified_pause(
              action_id TEXT PRIMARY KEY, owner TEXT NOT NULL, cluster TEXT NOT NULL,
              native_id TEXT NOT NULL, epoch INTEGER NOT NULL,
              checkpoint_sha256 TEXT NOT NULL, step INTEGER NOT NULL,
              UNIQUE(owner,cluster,native_id,epoch)
            )""")

    def consume(self,directory,intent,exit_evidence,reader):
        result=check_pause(directory,intent,exit_evidence,reader)
        b=intent.binding
        Journal._check_private(self.path,is_dir=False)
        try:
            with closing(sqlite3.connect(self.path,timeout=10)) as db, db:
                db.execute("INSERT INTO verified_pause VALUES(?,?,?,?,?,?,?)",
                           (result.action_id,b.owner_id,b.cluster,b.native_id,b.epoch,
                            result.checkpoint_sha256,result.step))
        except sqlite3.IntegrityError:
            raise EvidenceError("Pause evidence already consumed") from None
        return result
