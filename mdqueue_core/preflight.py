"""Single-user private workspace checks, not a script sandbox.

The execution service must run as the OS account whose permissions are
checked. Do not call from a privileged multi-user web worker. The root
directory is a fixed, trusted deployment choice, never a user parameter.
"""
from pathlib import Path
import os
import stat
from .slurm_adapter import Workload


def _private(info, owner, directory):
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if (not expected(info.st_mode) or info.st_uid != owner
            or info.st_mode & 0o022 or (not directory and info.st_nlink != 1)):
        raise ValueError("Workspace ownership, type or write permissions are unsafe")


class Workspace:
    def __init__(self, root: Path):
        root = Path(root)
        if not root.is_absolute() or root.resolve(strict=True) != root:
            raise ValueError("Workspace root must be an absolute nonsymlink path")
        self.root = root
        self.uid = os.getuid()
        _private(root.lstat(),self.uid,True)
        if root.stat().st_mode & 0o077:
            raise ValueError("Workspace root must be private")

    def _open_dir(self, relative: Path):
        if relative.is_absolute() or not relative.parts or ".." in relative.parts:
            raise ValueError("Expected a directory inside the workspace")
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open(self.root, flags)
        try:
            _private(os.fstat(fd),self.uid,True)
            for component in relative.parts:
                child = os.open(component, flags, dir_fd=fd)
                os.close(fd)
                fd = child
                _private(os.fstat(fd),self.uid,True)
            return fd
        except BaseException:
            os.close(fd)
            raise

    def load(self, relative: Path, script_name: str, **resources):
        relative = Path(relative)
        if (not isinstance(script_name,str) or Path(script_name).name != script_name
                or script_name in ("",".","..")):
            raise ValueError("Expected a simple script filename")
        fd = self._open_dir(relative)
        try:
            # NONBLOCK avoids hanging on special files; fstat checks regularity
            # before any bytes are read. NOFOLLOW rejects symlink scripts.
            scriptfd = os.open(script_name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=fd)
            try:
                before = os.fstat(scriptfd)
                _private(before,self.uid,False)
                with os.fdopen(scriptfd,"rb",closefd=False) as inp:
                    raw = inp.read(65537)
                after = os.fstat(scriptfd)
                if len(raw)>65536 or (before.st_size,before.st_mtime_ns,before.st_ctime_ns) != (
                        after.st_size,after.st_mtime_ns,after.st_ctime_ns):
                    raise ValueError("Script too large or changed during read")
            finally:
                os.close(scriptfd)
            job = Workload(str(self.root/relative),raw.decode("utf-8"),**resources)
            job.validate()
            return job
        finally:
            os.close(fd)

    def check(self, job: Workload):
        job.validate()
        try:
            relative = Path(job.directory).relative_to(self.root)
        except ValueError:
            raise ValueError("Workload outside permitted workspace") from None
        fd = self._open_dir(relative)
        os.close(fd)
