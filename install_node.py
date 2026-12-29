"""Build a new private staging tree only. No host or scheduler changes."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sys


def validate(test):
    if not test:
        raise ValueError("Refusing invalid, changed or non-private installation inputs")


def assemble(target):
    base = Path(__file__).resolve().parent
    validate(sys.flags.isolated and sys.dont_write_bytecode and os.getuid() == os.geteuid() != 0)
    validate(target.is_absolute() and target.parent.resolve(strict=True) == target.parent
             and target.name not in (".", "..", "") and not os.path.lexists(target))
    parent = target.parent.stat()
    validate(parent.st_uid == os.getuid() and not parent.st_mode & 0o077)
    pinned = json.loads((base/"node-files.json").read_bytes())
    selected = {"pilot/"+name+".py" for name in ("node", "pilot", "dynamic", "bridge", "continuous")}
    selected.update("mdqueue_core/"+item for item in ("argon.json","ui/index.html","ui/style.css","ui/app.js"))
    validate(selected <= pinned.keys())
    payload = {}
    for key, digest in pinned.items():
        validate(key in selected or re.fullmatch(r"mdqueue_core/[a-z_]+\.py", key))
        path = base / key
        info = path.lstat()
        validate(path.resolve(strict=True) == path and stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                 and info.st_size <= 2 << 20)
        payload[key] = path.read_bytes()
        validate(sha256(payload[key]).hexdigest() == digest)
    target.mkdir(mode=0o700)
    for key, data in payload.items():
        path = target/key
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as f:
            f.write(data)
        path.chmod(0o644)
        validate(sha256(path.read_bytes()).hexdigest() == pinned[key])
    for directory in (target/"pilot", target/"mdqueue_core",target/"mdqueue_core/ui",target):
        directory.chmod(0o755)
    return sha256(json.dumps(pinned,sort_keys=True,separators=(",",":")).encode()).hexdigest()


if __name__ == "__main__":
    os.umask(0o077)
    destination, = sys.argv[1:]
    print(assemble(Path(destination)))
