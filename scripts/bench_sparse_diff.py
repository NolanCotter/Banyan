"""Compare warm-cache CLI diffs of two saved revisions, including startup."""
import argparse
import statistics
import subprocess
import tempfile
import time
from pathlib import Path


def run(cmd, data=None):
    return subprocess.check_output(cmd, input=data)


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("baseline", type=Path)
parser.add_argument("candidate", type=Path)
parser.add_argument("--files", type=int, default=10000)
args = parser.parse_args()
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    tree = root / "files"
    tree.mkdir()
    for i in range(args.files):
        (tree / f"p{i:06}").write_text(f"{i}\n")
    vol = root / "volume"
    old, new = args.baseline.resolve(), args.candidate.resolve()
    run([old, "init", vol])
    run([old, "import", vol, tree, "--batch", "1000"])
    run([old, "fork", vol, "main", "trial"])
    path = f"p{args.files // 2:06}"
    run([old, "put", vol, path, "--worldline", "trial"], b"changed\n")
    git = ["git", "-C", tree, "-c", "user.name=bench", "-c", "user.email=b@example.invalid",
           "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null"]
    run(git + ["init", "-q"])
    run(git + ["add", "."])
    run(git + ["commit", "-qm", "base"])
    (tree / path).write_bytes(b"changed\n")
    run(git + ["commit", "-qam", "edit"])
    cmds = [[exe, "diff", vol, "main", "trial"] for exe in (old, new)]
    cmds.append(git + ["diff", "--name-status", "--no-renames", "HEAD^", "HEAD"])
    samples = [[], [], []]
    for iteration in range(24):
        for offset in range(3):
            idx = (iteration + offset) % 3
            start = time.perf_counter_ns()
            output = run(cmds[idx]).decode().split()
            elapsed = (time.perf_counter_ns() - start) / 1e6
            assert output == ["M" if idx == 2 else "Modified", path], output
            if iteration >= 3:
                samples[idx].append(elapsed)
    for label, values in zip(("baseline", "candidate", "git"), samples):
        print(label, "median ms", round(statistics.median(values), 3))
