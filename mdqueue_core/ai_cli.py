"""Trusted terminal only. Never run this component inside a model call."""
import argparse
from getpass import getpass
import json
import os
from pathlib import Path
import sys
from .ai_gateway import grant, revoke
from .ledger import Journal


def safe(path):
    if (os.getuid()==0 or os.getuid()!=os.geteuid() or os.getgid()!=os.getegid()
            or not path.is_absolute() or path.parent.resolve(strict=True)!=path.parent):
        raise ValueError()
    Journal._check_private(path.parent,is_dir=True)
    for parent in path.parents:
        s=parent.stat()
        if s.st_uid not in (0,os.getuid()) or (s.st_mode&0o022 and not (s.st_uid==0 and s.st_mode&0o1000)):
            raise ValueError()


def save(path,record):
    safe(path)
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,"w") as stream:
        json.dump(record,stream)
        stream.flush()
        os.fsync(fd)


def load(path):
    safe(path)
    from .checkpoint import _file
    fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        with _file(fd,path.name) as (raw,s):
            if s.st_mode&0o077 or not 0<s.st_size<=1024:
                raise ValueError()
            return json.loads(os.pread(raw,s.st_size,0))
    finally:
        os.close(fd)


def operator(queue,args,port=None):
    parser=argparse.ArgumentParser()
    sub=parser.add_subparsers(dest="mode",required=True)
    create=sub.add_parser("grant")
    create.add_argument("name")
    create.add_argument("file",type=Path)
    create.add_argument("--minutes",type=int,default=10)
    create.add_argument("--allow-submit",action="store_true")
    if port is None:
        create.add_argument("--port",type=int,default=8768)
    remove=sub.add_parser("revoke")
    remove.add_argument("name")
    remove.add_argument("grant_id")
    args=parser.parse_args(args)
    if not sys.stdin.isatty() or os.getuid()==0:
        raise PermissionError()
    session=queue.accounts.login(args.name,getpass("Member passphrase "))
    keep=False
    try:
        if args.mode=="revoke":
            revoke(queue,session.bearer,args.grant_id)
            print("Revoked")
            return
        target=port if port is not None else args.port
        if not 1024<=target<=65535:
            raise ValueError()
        record=grant(queue,session.bearer,"submit" if args.allow_submit else "read",args.minutes)
        save(args.file,dict(record,port=target))
        keep=True
        print("Grant",record["id"],record["scope"],"expires",record["expires"])
    finally:
        if not keep:
            queue.accounts.logout(session.bearer)


def main():
    from .intake import Intake
    os.umask(0o077)
    parser=argparse.ArgumentParser()
    parser.add_argument("--state",type=Path,required=True)
    parsed,rest=parser.parse_known_args()
    try:
        operator(Intake(parsed.state),rest)
    except Exception:
        sys.exit("Authorization unavailable. Check member, workspace and private file.")


if __name__=="__main__":
    main()
