"""Opt-in ordinary CPU policy. No host operations, scheduler commands or paths from clients."""
from hashlib import sha256
import math
import os
import re
import stat
from pathlib import Path

from .checkpoint import _file
from .segment_log import _FATAL
from .slot_probe import require

MIB = 1 << 20
MAXIMA = dict(atoms=50000, steps=1000000, atom_steps=50000000000, jobs=16)
TPR = 32*MIB
CPT = 32*MIB
FRAME = 4*MIB
BLOCK = 65536


def policy(c):
    r = c["research"]
    require("ordinary_threads" in c and type(r) is dict and
            set(r) == {"file_mib", "task_mib", "volume_mib"})
    require(all(type(i) is int for i in r.values()))
    require(64 <= r["file_mib"] <= 256 and 512 <= r["task_mib"] <= 4096)
    require(8192 <= r["volume_mib"] <= 65536 and
            r["file_mib"] < r["task_mib"] <= r["volume_mib"]-4096)
    return r


def volume(root, r):
    """A distinct, bounded work filesystem per execution identity. No shared root disk."""
    work = root/"work"
    st = work.lstat()
    require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not st.st_mode & 0o077)
    require(os.path.ismount(work) and st.st_dev != root.stat().st_dev)
    # Dedicated filesystem roots only. Reject alternate mounts of this device
    # and nested filesystems, even if a bind mount passes an ismount check.
    device = f"{os.major(st.st_dev)}:{os.minor(st.st_dev)}"
    mounts = [line.split() for line in Path("/proc/self/mountinfo").read_text().splitlines()]
    require(all(len(row)>=10 for row in mounts))
    require([row[3:5] for row in mounts if row[2]==device]==[["/",str(work)]])
    require(not any(row[4].startswith(str(work)+"/") for row in mounts))
    fs = os.statvfs(work)
    require(0 < fs.f_blocks*fs.f_frsize <= r["volume_mib"]*MIB)
    require(fs.f_bavail*fs.f_frsize >= (4096+r["task_mib"])*MIB and fs.f_favail >= 128)
    return st.st_dev


def output_budget(data, intervals, r):
    # Include initial and possible final write, use full float coordinates for XTC budget.
    frames = [2 + data.nsteps//v for v in intervals]
    estimates = (frames[0]*16384, frames[1]*16384, frames[2]*(16*data.atoms+4096))
    require(max(estimates) <= r["file_mib"]*MIB)
    require(sum(estimates)+TPR+3*CPT+FRAME+64*MIB <= r["task_mib"]*MIB)


def blocks(fd, size, limit):
    require(0 < size <= limit)
    for pos in range(0,size,BLOCK):
        n = min(BLOCK,size-pos)
        b = os.pread(fd,n,pos)
        require(len(b)==n)
        yield b
    require(not os.pread(fd,1,size))


def fingerprint(fd, info, dest=None):
    h = sha256()
    for part in blocks(fd,info.st_size,TPR):
        h.update(part)
        if dest is not None:
            require(dest.write(part)==len(part))
    return h.hexdigest()


def lines(fd, size, limit):
    # Reject oversized individual lines rather than scanning a truncated prefix.
    left = b""
    for data in blocks(fd,size,limit):
        *complete,left = (left+data).split(b"\n")
        for line in complete:
            require(len(line)<=BLOCK)
            yield line
        require(len(left)<=BLOCK)
    if left:
        yield left


def log(fd, info, threads, stderr=False):
    done = False
    count = 0
    for line in lines(fd,info.st_size,64*MIB):
        require(not _FATAL.search(line) and b"could not be settled" not in line.lower()
                and b"\0" not in line)
        if stderr:
            found = re.match(rb"Using +([0-9]+) OpenMP threads?\b",line)
            if found:
                require(found[1]==str(threads).encode())
                count += 1
        elif b"Finished mdrun" in line:
            done = True
    require(count==1 if stderr else done)


def gro(fd, size, atoms):
    require(type(atoms) is int and 1<=atoms<=MAXIMA["atoms"])
    index = 0
    for index,line in enumerate(lines(fd,size,FRAME),1):
        require(0<len(line)<=1024 and not re.search(rb'[^ -~]|["\\]',line))
        if index==2:
            require(int(line)==atoms)
        elif 3<=index<=atoms+2:
            require(len(line)==68 and int(line[15:20])==index-2 and
                    all(math.isfinite(float(line[i:i+8])) for i in range(20,68,8)))
        elif index==atoms+3:
            box = [float(x) for x in line.split()]
            require(len(box) in (3,9) and min(box[:3])>0 and all(map(math.isfinite,box)))
        else:
            require(index==1)
    require(index==atoms+3)


def bytes_used(d, r):
    total = 0
    with os.scandir(d) as files:
        for i,entry in enumerate(files):
            require(i<48)
            with _file(d,entry.name) as (_,s):
                require(s.st_size<=r["file_mib"]*MIB)
                total += max(s.st_size,s.st_blocks*512)
                require(total <= r["task_mib"]*MIB)
    return total
