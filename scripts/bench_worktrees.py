"""Use the bench_build workload on Git worktrees, native and overlay filesystems."""
import argparse
import subprocess
import tempfile
from pathlib import Path

from bench_build import prepare, run


def trial(kind):
    base = Path(tempfile.mkdtemp(prefix="wl-control-"))
    lower = base / "lower"
    tree = base / "workspace"
    prepare(lower)
    print(kind, base, flush=True)
    if kind == "git":
        def git(*args):
            subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false",
                            "-c", "user.name=Bench", "-c", "user.email=bench@example.invalid",
                            *args], cwd=lower, check=True)
        git("init", "-q")
        git("add", ".")
        git("commit", "-qm", "fixture")
        git("worktree", "add", "-q", "--detach", tree)
    elif kind == "native":
        tree = lower
    else:
        upper, work = base / "upper", base / "work"
        for directory in (upper, work, tree):
            directory.mkdir()
        options = f"lowerdir={lower},upperdir={upper},workdir={work}"
        if kind == "overlay":
            subprocess.run(["mount", "-t", "overlay", "overlay", "-o", options, tree], check=True)
        else:
            subprocess.run(["fuse-overlayfs", "-o", options, tree], check=True)
        if not tree.is_mount():
            raise RuntimeError("overlay mount unavailable")
    try:
        run(tree, tree / "target", prepared=True)
        if kind != "native" and "100" in (lower / "src/m0.rs").read_text():
            raise RuntimeError("base source changed")
    finally:
        if kind in ("overlay", "fuse-overlayfs"):
            command = ["umount"] if kind == "overlay" else ["fusermount3", "-u"]
            subprocess.run([*command, tree], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["native", "git", "overlay", "fuse-overlayfs"], nargs="+")
    args = parser.parse_args()
    for backend in args.backend:
        trial(backend)
