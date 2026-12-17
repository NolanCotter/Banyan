"""Run a dependency-free Rust build on native, Banyan and split storage."""
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def prepare(root):
    src = root / "src"
    src.mkdir(parents=True)
    (root / "Cargo.toml").write_text('[package]\nname="drivebench"\nversion="0.1.0"\nedition="2021"\n')
    for i in range(100):
        (src / f"m{i}.rs").write_text(f"pub fn value()->usize {{ {i} }}\n")
    (src / "main.rs").write_text("".join(f"mod m{i};\n" for i in range(100))
                                 + 'fn main(){println!("{}",'
                                 + "+".join(f"m{i}::value()" for i in range(100)) + ");}\n")


def run(root, cache, *, prepared=False):
    if not prepared:
        prepare(root)
    env = dict(os.environ, CARGO_TARGET_DIR=str(cache))
    for phase, cmd in (("clean", "build"), ("edit", "build"), ("check", "check")):
        if phase == "edit":
            (root / "src/m0.rs").write_text("pub fn value()->usize { 100 }\n")
        start = time.monotonic()
        subprocess.run([str(Path.home()/".forge/bin/forge"), cmd, "--no-store", "--offline", "-q"],
                       cwd=root, env=env, check=True)
        print(phase, round(time.monotonic()-start, 3), flush=True)
        if cmd == "build":
            expected = b"4950" if phase == "clean" else b"5050"
            if subprocess.check_output([cache/"debug/drivebench"]).strip() != expected:
                raise RuntimeError("stale build")


if __name__ == "__main__":
    base = Path(tempfile.mkdtemp())
    print(base, flush=True)
    banyan = Path(sys.argv[1]).resolve()
    mount = base / "mount"
    mount.mkdir()
    turso = sys.argv[2:] == ["--turso"]
    volume = "bench" if turso else base / "vol"
    subprocess.run([banyan, "init", volume], cwd=base, check=True)
    flags = ["--foreground"] if turso else []
    proc = subprocess.Popen([banyan, "mount", *flags, volume, mount], cwd=base)
    try:
        for _ in range(200):
            if mount.is_mount():
                break
            if proc.poll() is not None:
                raise RuntimeError("mount exited")
            time.sleep(.05)
        else:
            raise TimeoutError("mount")
        for name, root, cache in (("native",base/"native",base/"native/target"),
                                  ("split",mount/"split",base/"cache"),
                                  ("mounted",mount/"all",mount/"all/target")):
            print(name, flush=True)
            run(root, cache)
    finally:
        if mount.is_mount():
            subprocess.run(["fusermount3", "-u", mount], check=True)
        proc.wait(timeout=10)
        if not mount.is_mount():
            shutil.rmtree(base)
