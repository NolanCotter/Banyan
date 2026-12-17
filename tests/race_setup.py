"""Hermetic checks for `banyan race setup`: detection only, no execution,
no overwrite, and only sandbox-ready providers are written.

Run: python3 tests/race_setup.py
"""
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import types

root = Path(__file__).resolve().parents[1]
cli = root / "scripts" / "banyan"
# The happy-path stand-in is this interpreter via a `codex` symlink: its
# resolved path lies under a Landlock-readable prefix on any sane host.
python3 = Path(shutil.which("python3") or sys.executable).resolve()
READABLE = ("/usr", "/bin", "/lib", "/lib64", "/nix/store", "/etc/ssl")
assert any(python3 == Path(p) or Path(p) in python3.parents for p in READABLE), python3
python3_dir = str(Path(sys.executable).resolve().parent)

base = Path(tempfile.mkdtemp(prefix="wl-race-setup-"))
state = base / "state"
user_home = base / "user-home"
fakebin = base / "bin"
work = base / "work"
pyshim = base / "pyshim"
for folder in (state, user_home, fakebin, work, pyshim):
    folder.mkdir(parents=True)
(pyshim / "python3").symlink_to(python3)
marker = base / "executed"
SECRET_KEYS = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY")


def script(name):
    path = fakebin / name
    path.write_text(f"#!/bin/sh\ntouch {marker}\n")
    path.chmod(0o755)
    return path


def run(args, extra_env=None, home=None):
    env = {k: v for k, v in os.environ.items()
           if k not in SECRET_KEYS and k != "WORLDLINE_HOME"}
    env.update(BANYAN_HOME=str(home or state), HOME=str(user_home),
               PATH=os.pathsep.join([str(fakebin), str(pyshim)]),
               WORLDLINE_PROVIDER_SCAN_DIRS="")
    env.update(extra_env or {})
    return subprocess.run([str(cli), "race", "setup", *args], cwd=work, env=env,
                          capture_output=True, text=True, timeout=60)


def report(proc):
    assert proc.returncode == 0, (proc.returncode, proc.stdout, proc.stderr)
    return json.loads(proc.stdout)


def by_name(rep, name):
    return next(p for p in rep["providers"] if p["name"] == name)


script("codex")
script("claude")
providers_file = state / "providers.json"

# Check mode (the default) detects but writes nothing and runs nothing.
# It also works outside a Git checkout, before `banyan init`.
rep = report(run([]))
codex = by_name(rep, "codex")
assert rep["mode"] == "check" and rep["written"] == [] and rep["default"] is None
assert rep["providers_file"] == str(providers_file) and rep["exists"] is False
assert codex["found"] and not codex["sandbox_readable"] and codex["template"] is None
assert any("Landlock-readable" in w for w in codex["warnings"]), codex["warnings"]
assert not providers_file.exists() and not marker.exists()

# --write refuses when no detected binary is sandbox-executable.
proc = run(["--write"])
assert proc.returncode == 1, proc.stdout
assert "nothing written" in json.loads(proc.stdout)["error"]
proc = run(["--write", "--provider", "codex", "--default", "codex"])
assert proc.returncode == 1 and "sandbox-ready" in json.loads(proc.stdout)["error"]
assert not providers_file.exists() and not marker.exists()

# An existing providers.json is never overwritten or merged, valid or not.
for sentinel in ('{"default": "mine", "providers": {"mine": {"argv": ["/bin/true"]}},'
                 ' "benchmarks": {}}\n', "{not json\n"):
    providers_file.write_text(sentinel)
    proc = run(["--write"])
    assert proc.returncode == 1 and "already exists" in json.loads(proc.stdout)["error"]
    assert providers_file.read_text() == sentinel
    rep = report(run([]))
    assert rep["exists"] and rep["existing"]["path"] == str(providers_file)
    assert rep["existing"]["valid_json"] == (sentinel != "{not json\n")
    if "mine" in sentinel:
        assert rep["existing"]["providers"] == ["mine"]
        assert rep["existing"]["default"] == "mine"
    assert providers_file.read_text() == sentinel and not marker.exists()
providers_file.unlink()

# A symlink resolving under a readable prefix is sandbox-ready and is
# written resolved; an incompatible sibling is skipped.
(fakebin / "codex").unlink()
(fakebin / "codex").symlink_to(python3)
rep = report(run(["--write", "--provider", "codex", "--provider", "claude"]))
assert rep["mode"] == "write" and rep["written"] == ["codex"] and rep["default"] == "codex"
assert by_name(rep, "claude")["found"] and not by_name(rep, "claude")["sandbox_readable"]
config = json.loads(providers_file.read_text())
assert config["default"] == "codex" and list(config["providers"]) == ["codex"]
assert config["providers"]["codex"] == {
    "argv": [str(python3), "exec", "--skip-git-repo-check"],
    "allowlist": ["api.openai.com", "chatgpt.com", ".chatgpt.com"]}
assert config["benchmarks"] == {}
assert stat.S_IMODE(providers_file.stat().st_mode) == 0o600
assert not marker.exists()
empty = report(run(["--provider", "codex"], extra_env={"OPENAI_API_KEY": ""}))
assert not by_name(empty, "codex")["env_present"]
from concurrent.futures import ThreadPoolExecutor
with ThreadPoolExecutor(max_workers=4) as pool:
    replies = list(pool.map(lambda _: run(["--write", "--provider", "codex"], home=base/"concurrent"), range(4)))
assert sorted(p.returncode for p in replies) == [0, 1, 1, 1]
assert all(json.loads(p.stdout)["error"] for p in replies if p.returncode)
assert json.loads((base/"concurrent/providers.json").read_text()) == config
saved = providers_file.read_bytes()
proc = run(["--write"])
assert proc.returncode == 1 and providers_file.read_bytes() == saved

# Env keys are forwarded by name only when set in the setup shell; the
# value itself appears neither in the report nor in the written file.
state2 = base / "state2"
state2.mkdir()
proc = run(["--write", "--provider", "codex"], home=state2,
           extra_env={"OPENAI_API_KEY": "cli-secret-value"})
rep = report(proc)
assert "cli-secret-value" not in proc.stdout
assert by_name(rep, "codex")["template"]["env"] == ["OPENAI_API_KEY"]
assert "cli-secret-value" not in (state2 / "providers.json").read_text()

# Unknown providers are rejected by the CLI parser.
proc = run(["--provider", "nope"])
assert proc.returncode == 2 and not marker.exists()

# In-process: injected prefixes/environ exercise env filtering, config
# hints, --default, and rejection paths without touching the real HOME.
os.environ["WORLDLINE_HOME"] = str(base / "state3")
sys.path.insert(0, str(root / "scripts"))
import wl_race  # noqa: E402

fakebin2 = base / "bin2"
fakebin2.mkdir()
for name in ("codex", "claude"):
    fake = fakebin2 / name
    fake.write_text(f"#!/bin/sh\ntouch {marker}\n")
    fake.chmod(0o755)
home2 = base / "user-home2"
(home2 / ".codex").mkdir(parents=True)
state3 = base / "state3"
wl_race.HOME = state3
args = types.SimpleNamespace(write=True, provider=["codex", "claude"], default="claude")
rep, code = wl_race.setup_providers(
    args, environ={"PATH": str(fakebin2), "OPENAI_API_KEY": "unit-secret-value"},
    user_home=home2, prefixes=(fakebin2,))
assert code == 0 and rep["written"] == ["codex", "claude"] and rep["default"] == "claude"
assert by_name(rep, "codex")["template"]["env"] == ["OPENAI_API_KEY"]
assert by_name(rep, "codex")["config_present"] == [".codex"]
assert by_name(rep, "claude")["template"] == {
    "argv": [str((fakebin2 / "claude").resolve()), "-p"], "input": "stdin",
    "allowlist": ["api.anthropic.com"]}
assert any("none of ANTHROPIC_API_KEY" in w for w in by_name(rep, "claude")["warnings"])
assert "unit-secret-value" not in json.dumps(rep)
assert "unit-secret-value" not in (state3 / "providers.json").read_text()
assert not marker.exists()

# A non-executable namesake is not a candidate, and bad selections raise
# before anything is written.
fakebin3 = base / "bin3"
fakebin3.mkdir()
(fakebin3 / "codex").write_text("not executable\n")
template = next(t for t in wl_race.PROVIDER_TEMPLATES if t["name"] == "codex")
assert not wl_race.detect_provider(template, {}, str(fakebin3), home2,
                                   (fakebin3,))["found"]
for bad in (types.SimpleNamespace(write=False, provider=["nope"], default=None),
            types.SimpleNamespace(write=True, provider=["codex"], default="claude")):
    try:
        wl_race.setup_providers(bad, environ={"PATH": str(fakebin2)},
                                user_home=home2, prefixes=(fakebin2,))
    except ValueError:
        pass
    else:
        raise AssertionError(f"expected ValueError for {bad}")
assert not marker.exists()

print("PASS race setup: detect-only default, no execution, no overwrite, "
      "sandbox-ready filtering, env-by-name forwarding")
