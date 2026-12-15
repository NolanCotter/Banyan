"""Compare incremental allocation and serial time to first durable edit on Linux."""

import argparse
import json
import os
import random
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path


def allocated(*roots):
    seen = set()
    total = 0
    for root in roots:
        for path, _, files in os.walk(root):
            for entry in [Path(path), *(Path(path) / f for f in files)]:
                try:
                    st = entry.lstat()
                except FileNotFoundError:
                    continue
                key = st.st_dev, st.st_ino
                if key not in seen:
                    seen.add(key)
                    total += st.st_blocks * 512
    return total


def trial(base, backend, files, mib, repeat, counts):
    root = Path(tempfile.mkdtemp(dir=base))
    repo, state, spaces = root / "repo", root / "state", root / "spaces"
    repo.mkdir()
    spaces.mkdir()
    env = dict(
        os.environ,
        HOME=str(root),
        FORKWEAVE_HOME=str(state),
        WORLDLINE_HOME=str(state),
        GIT_CONFIG_NOSYSTEM="1",
    )

    def run(*cmd):
        return subprocess.check_output(cmd, cwd=repo, env=env)

    def fw(*args):
        return json.loads(run("forkweave", *args))

    rng = random.Random(391)
    for i in range(files):
        dest = repo / f"src{i // 50}"
        dest.mkdir(exist_ok=True)
        (dest / f"f{i}.txt").write_bytes(rng.randbytes(2048))
    if mib:
        (repo / "assets.bin").write_bytes(rng.randbytes(mib << 20))
    (repo / "edit.txt").write_text("before")
    run("git", "init", "-q")
    run("git", "add", ".")
    run(
        "git",
        "-c",
        "user.name=Bench",
        "-c",
        "user.email=bench@example.org",
        "commit",
        "-qm",
        "fixture",
    )
    start = time.monotonic()
    drive = None
    active = []
    times = []
    try:
        if backend == "forkweave":
            drive = fw("init", ".")["drive"]
        setup = time.monotonic() - start

        # Count Git administrative files and all Forkweave state. Do not
        # traverse mounts, which would charge the same visible bytes repeatedly.
        def disk():
            return allocated(repo, state) if drive else allocated(repo, spaces)

        initial = disk()
        elapsed = 0
        for i in range(1, max(counts) + 1):
            name = f"w{i}"
            point = spaces / name
            start = time.monotonic()
            if drive:
                fw("fork", drive, name)
                active.append((name, point))
                fw("mount", name, point)
                if not point.is_mount():
                    raise RuntimeError("missing FUSE mount")
            else:
                run("git", "worktree", "add", "-q", "--detach", point, "HEAD")
            ready = time.monotonic() - start
            file = point / "edit.txt"
            assert file.read_text() == "before"
            with file.open("w") as out:
                out.write(name)
                out.flush()
                os.fsync(out.fileno())
            duration = time.monotonic() - start
            times.append((ready, duration))
            elapsed += duration
            if i in counts:
                for j in range(1, i + 1):
                    assert (spaces / f"w{j}" / "edit.txt").read_text() == f"w{j}"
                assert (repo / "edit.txt").read_text() == "before"
                rss = 0
                if drive:
                    pid = fw("status", drive)["pid"]
                    rss = int(
                        Path(f"/proc/{pid}/status")
                        .read_text()
                        .split("VmRSS:")[1]
                        .split()[0]
                    )
                print(
                    json.dumps(
                        {
                            "backend": backend,
                            "files": files,
                            "mib": mib,
                            "repeat": repeat,
                            "n": i,
                            "setup_s": setup,
                            "initial_bytes": initial,
                            "extra_bytes": disk() - initial,
                            "create_ms": statistics.median(t[0] for t in times) * 1000,
                            "first_edit_ms": statistics.median(t[1] for t in times)
                            * 1000,
                            "serial_s": elapsed,
                            "daemon_rss_kib": rss,
                        }
                    ),
                    flush=True,
                )
    finally:
        for name, point in reversed(active):
            if point.is_mount():
                fw("unmount", name)
        if drive:
            fw("stop", drive)
        if any(p.is_mount() for p in spaces.iterdir()):
            raise RuntimeError(f"retaining mounted trial {root}")
        shutil.rmtree(root)


def summarize(path, counts, repeats):
    """Reject partial or duplicate trials before reporting medians."""
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    indexed = {
        (r["files"], r["mib"], r["n"], r["backend"], r["repeat"]): r for r in rows
    }
    expected = {
        (files, mib, n, b, i)
        for files, mib in FIXTURES
        for n in counts
        for b in ("git", "forkweave")
        for i in range(repeats)
    }
    if set(indexed) != expected or len(rows) != len(expected):
        raise SystemExit("incomplete, unexpected or duplicate results")
    print("files MiB workspaces backend initial_MiB added_MiB setup_s first_edit_ms")
    for key in sorted({k[:-1] for k in expected}):
        group = [indexed[(*key, i)] for i in range(repeats)]

        def median(field, group=group):
            return statistics.median(r[field] for r in group)

        print(
            *key,
            *(
                round(median(k) / scale, 3)
                for k, scale in [
                    ("initial_bytes", 1 << 20),
                    ("extra_bytes", 1 << 20),
                    ("setup_s", 1),
                    ("first_edit_ms", 1),
                ]
            ),
        )


FIXTURES = [(128, 8), (1024, 0)]

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--counts", type=int, nargs="+", default=[10, 50, 100])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument(
        "--summarize", type=Path, help="read JSONL instead of running trials"
    )
    args = parser.parse_args()
    if min(args.counts) < 1 or args.repeats < 1:
        parser.error("counts and repeats must be positive")
    if args.summarize:
        summarize(args.summarize, args.counts, args.repeats)
        raise SystemExit
    if not __debug__ or os.geteuid() == 0:
        raise SystemExit("use a regular user with assertions enabled")
    base = Path(tempfile.mkdtemp(prefix="fw-measure-"))
    for files, mib in FIXTURES:
        for repeat in range(args.repeats):
            for backend in (
                ["git", "forkweave"] if repeat % 2 == 0 else ["forkweave", "git"]
            ):
                trial(base, backend, files, mib, repeat, args.counts)
    base.rmdir()
