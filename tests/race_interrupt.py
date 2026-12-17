"""Cancellation and offline recovery of interrupted races with real drives."""
import json
import sys
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

cli = Path(__file__).resolve().parents[1]/"scripts/worldline"
PY3 = str(Path(sys.executable).resolve())
base = Path(tempfile.mkdtemp(prefix="wl-raceint-"))
home = base/"state"
home.mkdir()
os.environ["WORLDLINE_HOME"]=str(home)
repo = base/"git"
repo.mkdir()
os.chdir(repo)
def git(*a):
    return subprocess.check_output(["git", *a])
def wl(*a):
    return json.loads(subprocess.check_output([cli, *a]))
def wl_raw(*a):
    return subprocess.run([cli, *a], capture_output=True, text=True)
git("init","-q")
git("config","user.name","Interrupt Test")
git("config","user.email","test@example.invalid")
(repo/"hello").write_text("base")
git("add",".")
git("commit","-qm","initial")
state = wl("init",".")
code = "import time; time.sleep(120)"
providers = {"default":"slow","providers":{"slow":{"argv":[PY3,"-c",code]}}}
(home/"providers.json").write_text(json.dumps(providers))

import hashlib
key = hashlib.sha256(os.fsencode(repo.resolve())).hexdigest()[:20]
directory = home/"projects"/key

def latest_run():
    rid = json.loads((directory/"latest.json").read_text())["id"]
    return directory/"runs"/rid

def statuses(run):
    return {p.parent.name: json.loads(p.read_text())["status"]
            for p in sorted(run.glob("agent-*/result.json"))}

try:
    # Cancellation: a sleeping provider is killed within seconds, not
    # after its full 120s runtime, and the race reports failure.
    race = subprocess.Popen([cli,"race","slow task","--agents","2","--timeout","300"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    run = None
    deadline = time.monotonic()+60
    while time.monotonic() < deadline:
        assert race.poll() is None, f"race exited early: {race.stdout.read().decode() if race.stdout else ''}"
        candidate = directory/"runs"
        if candidate.exists():
            runs = list(candidate.iterdir())
            if runs and statuses(runs[0]).values() and all(s=="running" for s in statuses(runs[0]).values()):
                run = runs[0]
                break
        time.sleep(0.5)
    assert run is not None, "agents never started"
    began = time.monotonic()
    wl("race","cancel")
    rc = race.wait(timeout=30)
    elapsed = time.monotonic()-began
    assert rc != 0, f"race exit {rc}"
    assert elapsed < 30, f"cancel took {elapsed}s — provider not interrupted"
    rows = wl("race","status")
    assert all(row["status"]=="failed" for row in rows), rows
    assert any("cancel" in row.get("error","") for row in rows), rows

    # Interruption: kill -9 the racing process mid-flight. The daemon
    # still holds the branch mounts, so recovery must refuse until they
    # are unmounted, then mark the interrupted entries failed.
    race = subprocess.Popen([cli,"race","doomed task","--agents","2","--timeout","300"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    deadline = time.monotonic()+60
    run2 = None
    while time.monotonic() < deadline:
        assert race.poll() is None, "second race exited early"
        for candidate in (directory/"runs").iterdir():
            if candidate == run:
                continue
            states = statuses(candidate)
            if len(states)==2 and all(s=="running" for s in states.values()):
                run2 = candidate
                break
        if run2 is not None:
            break
        time.sleep(0.5)
    assert run2 is not None, "second race never started"
    race.send_signal(signal.SIGKILL)
    race.wait(timeout=10)
    rows = {row["agent"]:row for row in wl("race","status")}
    branches = [row["branch"] for row in rows.values()]
    refusal = wl_raw("race","recover")
    assert refusal.returncode != 0 and "inspect surviving mount" in refusal.stderr+refusal.stdout, refusal.stderr
    for branch in branches:
        wl("unmount",branch)
    wl("race","recover")
    rows = wl("race","status")
    assert all(row["status"]=="failed" and "interrupted" in row.get("error","") for row in rows), rows
    print("PASS cancellation, mount-aware recovery refusal, offline interruption recovery")
finally:
    wl("stop",state["drive"])
