"""Mount a synthetic local branch and compile only on the named SSH host."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--host", required=True)
args = parser.parse_args()
cli = Path(__file__).resolve().parents[1] / "scripts/worldline"
base = Path(tempfile.mkdtemp(prefix="wl-build-"))
env = dict(os.environ, WORLDLINE_HOME=str(base / "data"))
point = base / "source"
print(base, flush=True)


def run(*command):
    return json.loads(subprocess.check_output([cli, *command], env=env))


run("create", "dev")
try:
    run("mount", "dev", point)
    assert point.is_mount()
    (point / "Cargo.toml").write_text('[package]\nname="branchprobe"\nversion="0.1.0"\nedition="2021"\n')
    (point / "src").mkdir()
    (point / "src/main.rs").write_text('fn main() { println!("branch-result"); }\n')
    run("unmount", "dev")
    run("fork", "dev", "experiment")
    subprocess.run([cli, "run", "experiment", "--host", args.host, "--", "sh", "-ec",
                    '"$HOME/.forge/bin/forge" build --offline --no-store; '
                    '"$CARGO_TARGET_DIR/debug/branchprobe" > result.txt'], check=True, env=env)
    assert not run("status", "dev")["mounts"]
    changed = {entry["path"] for entry in run("diff", "experiment")}
    assert "result.txt" in changed and changed <= {"Cargo.lock", "result.txt"}, changed
    run("mount", "experiment", point)
    assert (point / "result.txt").read_text() == "branch-result\n"
    borrowed = subprocess.run([cli, "run", "experiment", "--host", args.host, "--",
                               "sh", "-ec", 'test -x "$CARGO_TARGET_DIR/debug/branchprobe"; exit 37'],
                              env=env)
    assert borrowed.returncode == 37 and point.is_mount()
    assert run("status", "dev")["mounts"]["experiment"] == str(point)
    run("unmount", "experiment")
    run("mount", "dev", point)
    assert not (point / "result.txt").exists()
finally:
    for branch in run("status", "dev")["mounts"]:
        run("unmount", "dev" if branch == "main" else branch)
    run("stop", "dev")
print("PASS: SSH Rust build, returned output, isolated main, native target, cleanup")
