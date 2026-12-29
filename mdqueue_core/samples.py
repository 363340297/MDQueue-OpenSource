"""Explicit single-user CPU worker for two packaged examples, never imported by HTTP."""
import argparse
from getpass import getpass
from hashlib import sha256
from importlib.resources import files
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

from .accounts import Accounts
from .checkpoint import _file, _validate_outputs
from .native import NativeReader, _program
from .preflight import Workspace
from .priority_gate import _OutputSet
from .progress import read_progress
from .sample_queue import SampleQueue, SAMPLES, abandoned, directory, private, slot, validate
from .segment_log import _FATAL
from .slot_probe import require
from .web import LocalServer


def choose(queue):
    with queue.accounts.transaction() as db:
        now = int(time.time())
        abandoned(db, now)
        if db.execute("SELECT 1 FROM cpu_tasks WHERE state='UNKNOWN'").fetchone():
            return "UNKNOWN"
        db.execute("""UPDATE cpu_tasks SET state='BLOCKED',reason='DISABLED',updated=?
            WHERE state='QUEUED' AND owner IN (SELECT user_id FROM users WHERE enabled=0)""", (now,))
        row = db.execute("SELECT * FROM cpu_tasks WHERE state='QUEUED' ORDER BY id LIMIT 1").fetchone()
        if not row:
            return "IDLE"
        db.execute("UPDATE cpu_tasks SET state='PREPARING',updated=? WHERE id=?", (now, row["id"]))
        return row


def record(queue, task, state, step=0, reason=None, code=None, result=None):
    with queue.accounts.transaction() as db:
        updated = db.execute("""UPDATE cpu_tasks SET state=?,step=?,updated=?,reason=?,exit_code=?,
              result=?,digest=? WHERE id=? AND owner=? AND request=? AND marker=?
              AND state IN ('PREPARING','RUNNING','VERIFYING') AND step<=? AND total>=?""",
            (state, step, int(time.time()), reason, code, result,
             sha256(result).hexdigest() if result else None,
             task["id"], task["owner"], task["request"], task["marker"], step, step))
        require(updated.rowcount == 1)
    return state


def prepare(queue, task):
    owner, request = task["owner"], task["request"]
    payload = validate(task["label"], task["sample"])
    require(SAMPLES[task["sample"]] == task["total"])
    journal = queue._journal(owner, request)
    with journal._transaction() as db:
        row = journal._row(db, request)
        require((row["state"], row["native_id"], row["marker"], row["digest"]) ==
                ("SUBMITTED", str(task["id"]), task["marker"], sha256(payload).hexdigest()))
    root = directory(queue.root, owner, request)
    root.mkdir(mode=0o700, exist_ok=False)
    private(root)
    ws = Workspace(root.parent)
    fd = ws._open_dir(Path(request))
    try:
        require(os.path.samestat(os.fstat(fd), root.lstat()) and not os.listdir(fd))
        sample = json.loads(files("mdqueue_core").joinpath("argon.json").read_bytes())
        mdp = sample["short"].replace("nsteps = 2000\n", f"nsteps = {task['total']}\n")
        for name, data in (("ar.top", sample["top"]), ("start.gro", sample["gro"]), ("input.mdp", mdp)):
            with os.fdopen(os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                   0o600, dir_fd=fd), "w") as out:
                out.write(data)
        return root, fd
    except BaseException:
        os.close(fd)
        raise


def check_frame(data):
    """Accept only the fixed-width final GRO of this 64-atom argon sample."""
    lines = data.splitlines()
    require(len(lines) == 67 and lines[0] == b"Argon" and int(lines[1]) == 64)
    for index, line in enumerate(lines[2:-1], start=1):
        require(len(line) == 68 and int(line[:5]) == index and int(line[15:20]) == index)
        require(line[5:10].strip() == line[10:15].strip() == b"AR")
        require(all(math.isfinite(float(line[j:j+8])) for j in range(20, 68, 8)))
    require([float(x) for x in lines[-1].split()] == [3.2, 3.2, 3.2])


def run_task(queue, task, reader):
    try:
        root, fd = prepare(queue, task)
    except (KeyError, ValueError, OSError):
        return record(queue, task, "BLOCKED", reason="WORKSPACE")
    step = 0
    total = task["total"]
    env = {"HOME": str(root), "TMPDIR": str(root), "PATH": os.defpath, "LC_ALL": "C",
           "TZ": "UTC", "GMX_NO_QUOTES": "1", "OMP_NUM_THREADS": "1"}
    try:
        for stage, argv in (
            ("GROMPP", ("grompp", "-f", "input.mdp", "-c", "start.gro", "-p", "ar.top",
                        "-o", "md.tpr", "-po", "resolved.mdp")),
            ("MDRUN", ("mdrun", "-s", "md.tpr", "-deffnm", "md", "-ntmpi", "1",
                       "-ntomp", "1", "-nb", "cpu", "-pin", "off"))):
            require(os.path.samestat(os.fstat(fd), private(root).lstat()))
            require(reader.signature == _program(reader.program, reader.pin, time.monotonic()+10))
            if stage == "MDRUN":
                with _file(fd, "md.tpr") as (f, _):
                    tpr = reader("tpr", f)
                require(tpr.complete and (tpr.atoms, tpr.initial_step, tpr.nsteps) == (64, 0, total))
                record(queue, task, "RUNNING")
            with (root/(stage+".txt")).open("xb") as err:
                with subprocess.Popen([str(reader.program), *argv], cwd=root, env=env,
                                      stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                      stderr=err, close_fds=True, start_new_session=True) as child:
                    deadline = time.monotonic() + 120
                    while child.poll() is None:
                        if time.monotonic() > deadline:
                            child.kill()
                            return record(queue, task, "FAILED", step, "TIMEOUT", child.wait())
                        try:
                            child.wait(.2)
                        except subprocess.TimeoutExpired:
                            if stage == "MDRUN":
                                try:
                                    clock = read_progress(root/"md.log")
                                except FileNotFoundError:
                                    continue
                                if clock.clock_valid and clock.target_step == total and step < clock.step < total:
                                    step = clock.step
                                    record(queue, task, "RUNNING", step)
                    if child.returncode:
                        return record(queue, task, "FAILED", step, stage, child.returncode)
        record(queue, task, "VERIFYING", step)
        with _file(fd, "md.cpt") as (f, _):
            final = reader("cpt", f)
        require(final.complete and (final.step, final.atoms) == (total, 64))
        _validate_outputs(fd, final.outputs, _OutputSet(("md.log","md.xtc","md.edr")))
        for name in ("md.log", "MDRUN.txt"):
            with _file(fd, name) as (f, info):
                require(0 < info.st_size < 16 << 20)
                data = os.pread(f, info.st_size, 0)
                require(len(data) == info.st_size and not _FATAL.search(data))
        with _file(fd, "md.gro") as (f, info):
            require(0 < info.st_size <= 65536)
            data = os.pread(f, info.st_size, 0)
            require(len(data) == info.st_size)
            check_frame(data)
        return record(queue, task, "COMPLETED", total, code=0, result=data)
    except (ValueError, OSError, RuntimeError, KeyError):
        return record(queue, task, "BLOCKED", step, "OUTPUT")
    finally:
        os.close(fd)


def work_once(queue, program, pin, build):
    with slot(queue.root) as free:
        if not free:
            return "BUSY"
        reader = NativeReader(program, pin, queue.root, build=build)
        selected = choose(queue)
        if isinstance(selected, str):
            return selected
        return run_task(queue, selected, reader)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Loopback sample queue. Separate from mdqueue-demo.")
    parser.add_argument("--state", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("init").add_argument("--name", required=True)
    sub.add_parser("serve").add_argument("--port", type=int, default=8766)
    worker = sub.add_parser("work-once", help="Run at most one fixed 64-atom CPU sample")
    worker.add_argument("--allow-sample-cpu", action="store_true", required=True)
    worker.add_argument("--gmx", type=Path, required=True)
    worker.add_argument("--sha256", required=True)
    worker.add_argument("--build", choices=("2026.3","2026.3-Homebrew"), required=True)
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        if args.action == "init":
            if not sys.stdin.isatty():
                parser.exit(1, "An interactive terminal is required.\n")
            Accounts._name(args.name)
            phrase = getpass("Administrator passphrase (15+ characters) ")
            Accounts._password_bytes(phrase, creation=True)
            if phrase != getpass("Repeat passphrase "):
                parser.exit(1, "Passphrases differ.\n")
            SampleQueue(args.state, new=True).accounts.bootstrap(args.name, phrase)
            print("Sample queue initialized.")
            return 0
        queue = SampleQueue(args.state)
        if args.action == "serve":
            with LocalServer(queue, args.port) as server:
                print(server.origin, flush=True)
                try:
                    server.serve_forever()
                except KeyboardInterrupt:
                    pass
            return 0
        state = work_once(queue, args.gmx, args.sha256, args.build)
        print(state)
        return 0 if state in ("COMPLETED", "IDLE") else 1
    except (OSError, ValueError, RuntimeError):
        parser.exit(1, "Check the empty private initialization directory, account or trusted program.\n")


if __name__ == "__main__":
    raise SystemExit(main())
