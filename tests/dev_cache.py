"""Exercise CLI-owned and borrowed projections and native compiler output."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


cli = Path(__file__).resolve().parents[1] / "scripts/worldline"
base = Path(tempfile.mkdtemp(prefix="wl-dev-"))
env = dict(os.environ, HOME=str(base), WORLDLINE_HOME=str(base / "state"))


def build(branch, target, value):
    point = base / "source"
    run("mount", branch, point)
    try:
        assert point.is_mount()
        (point / "src").mkdir(exist_ok=True)
        manifest = point / "Cargo.toml"
        if not manifest.exists():
            manifest.write_text('[package]\nname="cacheprobe"\nversion="0.1.0"\nedition="2021"\n')
        (point / "src/main.rs").write_text(f'fn main() {{ println!("{value}"); }}\n')
        # Keep the installed toolchain's HOME, but use the synthetic registry.
        build_env = dict(os.environ, WORLDLINE_HOME=env["WORLDLINE_HOME"])
        subprocess.run([cli, "dev", branch, "--", Path.home() / ".forge/bin/forge",
                        "build", "--offline", "--no-store"], env=build_env, check=True)
        assert not (point / "target").exists()
        assert subprocess.check_output([target / "debug/cacheprobe"], text=True).strip() == value
    finally:
        run("unmount", branch)
    assert all(item["path"] in {"Cargo.toml", "Cargo.lock", "src", "src/main.rs"}
               for item in run("diff", branch))


def run(*args):
    return json.loads(subprocess.check_output([cli, *args], env=env))


run("create", "dev")
try:
    targets = []
    for branch in ("one", "two"):
        run("fork", "dev", branch)
        if branch == "two":
            run("mount", branch, base / "borrowed")
        target = Path(run("dev", branch, "--", "python3", "-c",
                          "import os,json; print(json.dumps(os.environ['CARGO_TARGET_DIR']))"))
        assert target.is_absolute() and target.is_relative_to(base / "state")
        assert not target.exists()
        target.mkdir()
        (target / "artifact").write_text(branch)
        targets.append(target)
        assert (branch in run("status", "dev")["mounts"]) == (branch == "two")
        if branch == "two":
            run("unmount", branch)
        assert run("diff", branch) == []
    assert targets[0] != targets[1]
    seen = set()
    for branch in ("one", "two", "one"):
        subprocess.run([cli, "dev", branch, "--", "python3", "-c", """
from pathlib import Path
import sys
for name in ('node_modules', '.venv', 'target'):
    marker = Path(name) / 'marker'
    marker.parent.mkdir(exist_ok=True)
    if marker.exists():
        assert marker.read_text() == sys.argv[1]
    else:
        assert sys.argv[2] == 'new'
        marker.write_text(sys.argv[1])
""", branch, "existing" if branch in seen else "new"], check=True, env=env)
        seen.add(branch)
        assert run("diff", branch) == []
    failed = subprocess.run([cli, "dev", "one", "--", "sh", "-c", "exit 19"], env=env)
    assert failed.returncode == 19
    assert not run("status", "dev")["mounts"]
    assert (targets[0] / "artifact").read_text() == "one"
    run("fork", "dev", "restricted", "--protect", "target", "--files", "1")
    restricted = base / "restricted"
    mount = run("mount", "restricted", restricted, "--native-caches")
    assert mount["native_caches"] is False
    assert restricted.is_mount()
    try:
        (restricted / "target").mkdir()
        (restricted / "target/blocked").write_bytes(b"blocked")
    except OSError:
        pass
    run("unmount", "restricted")
    assert run("diff", "restricted") == []
    assert not (base / "state/drives/dev/native-caches/restricted").exists()
    if "--rust" in sys.argv:
        build("one", targets[0], "first")
        build("two", targets[1], "other")
        build("one", targets[0], "edited")
        assert subprocess.check_output([targets[1] / "debug/cacheprobe"]).strip() == b"other"
        print("PASS: clean and edited Rust binaries, no compiler artifacts in diff")
    print("PASS: native cache isolation, mount ownership, command failure cleanup")
finally:
    for branch in run("status", "dev")["mounts"]:
        run("unmount", branch)
    run("stop", "dev")
