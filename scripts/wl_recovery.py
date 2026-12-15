"""Recover only disconnected FUSE sessions positively identified by this CLI."""
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
from wl_project import atomic


def identity(point):
    """Use mountinfo without following a potentially disconnected mount."""
    def decode(field):
        return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1],8)), field)
    matches=[]
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        before,after=line.split(" - ",1)
        fields=before.split()
        if decode(fields[4])!=str(point):
            continue
        kind,source,options=after.split()[:3]
        if (kind not in ("fuse","fuse.agentfs") or source!="agentfs" or
                f"user_id={os.getuid()}" not in options.split(",")):
            return None
        matches.append(dict(path=str(point),mount_id=fields[0],device=fields[2],
                            boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                            namespace=os.readlink("/proc/self/ns/mnt")))
    return matches[0] if len(matches)==1 else None


def remember(root,branch,path):
    receipt=identity(path)
    if receipt:
        directory=root/"mounts"
        directory.mkdir(mode=0o700,exist_ok=True)
        atomic(directory/(branch+".json"),receipt)


def reconcile(root,branch):
    """Safe to repeat. Never force, lazy-unmount or detach a healthy session."""
    file=root/"mounts"/(branch+".json")
    if not file.is_file():
        return "no receipt"
    with (root/"startup.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        receipt=json.loads(file.read_text())
        point=Path(receipt["path"])
        if identity(point)!=receipt:
            return "mount absent or replaced"
        try:
            point.stat()
        except OSError as exc:
            if exc.errno!=errno.ENOTCONN:
                raise
        else:
            return "live"
        if identity(point)!=receipt:
            raise RuntimeError("mount identity changed during recovery")
        subprocess.run(["fusermount3","-u","--",point],check=True)
        if identity(point)==receipt:
            raise RuntimeError(f"mount still disconnected at {point}")
        return "disconnected mount removed"
