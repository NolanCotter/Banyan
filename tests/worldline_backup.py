#!/usr/bin/env python3
"""Exercise scripts/wl_backup.py against a stub banyan, or a real engine over SSH.

Default mode is hermetic: a stub ``banyan`` executable (JSON control file in
$WL_STUB_CONTROL) mimics inspect/replicate-ssh/status-ssh/restore-ssh/
doctor/verify, so retry, state, background, config and restore-refusal
logic are tested without FUSE, SSH or a build.

Real mode needs an isolated loopback sshd (scripts/with_test_sshd.sh sets
BANYAN_SSH_BINARY / BANYAN_TEST_SSH_PORT) and a real banyan binary:

    scripts/with_test_sshd.sh python3 tests/worldline_backup.py --real /path/to/banyan

It builds a synthetic Worldline-shaped volume (drives/dev/volume) in a
temporary WORLDLINE_HOME, replicates it to a loopback replica, checks the
incremental second round, status lag, a background round, and a verified
fresh restore with payload equality. No user volumes are touched.
"""
import contextlib
import getpass
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import wl_backup  # noqa: E402

PASS = []


def check(label, condition, detail=""):
    assert condition, f"{label}: {detail}"
    PASS.append(label)
    print(f"PASS {label}")


def call(argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = wl_backup.main(argv)
    text = out.getvalue().strip()
    return code, (json.loads(text) if text else None), err.getvalue()


STUB = r'''
import json, os, sys
from pathlib import Path

control_path = Path(os.environ["WL_STUB_CONTROL"])
control = json.loads(control_path.read_text())
argv = sys.argv[1:]
if argv[:1] == ["--key-file"]:
    argv = argv[2:]
control.setdefault("calls", []).append(argv)
control_path.write_text(json.dumps(control))
cmd = argv[0] if argv else ""

def emit(obj):
    print(json.dumps(obj))

if cmd == "--version":
    print("banyan stub")
elif cmd == "inspect":
    emit({"last_tx": control.get("tx", 7), "state_digest": control.get("digest", "d1"),
          "volume_identity": control.get("identity", "src-id"),
          "writer_locked": control.get("writer_locked", False)})
elif cmd == "replicate-ssh":
    if control.get("fail_replicate", 0) > 0:
        control["fail_replicate"] -= 1
        control_path.write_text(json.dumps(control))
        print("transient ssh failure", file=sys.stderr)
        sys.exit(1)
    tx = control.get("tx", 7)
    emit({"target": "h", "destination": argv[2], "generation_path": argv[2] + ".gen",
          "source_last_tx": tx, "destination_last_tx": tx, "healthy": True,
          "verified_chunks": 3, "bad_chunks": 0, "transfer_seconds": 0.01,
          "verification_seconds": 0.01, "pruned_generations": [],
          "skipped_unchanged": control.get("skipped_unchanged", False)})
elif cmd == "status-ssh":
    tx = control.get("tx", 7)
    lag = control.get("lag", 0)
    emit({"target": "h", "destination": argv[2], "generation_path": argv[2] + ".gen",
          "published_tx": tx - lag, "published_generation_mutated": False,
          "writer_locked": False, "source_last_tx": tx, "replica_last_tx": tx - lag,
          "lag_transactions": lag, "replica_ahead_transactions": 0,
          "volume_identity": control.get("identity", "src-id"),
          "identity_matches_source": True,
          "source_state_digest": control.get("digest", "d1"),
          "replica_state_digest": control.get("digest", "d1"),
          "state_matches_source": lag == 0,
          "same_height_state_divergent": False, "healthy": True,
          "verified_chunks": 3, "bad_chunks": 0})
elif cmd == "restore-ssh":
    dest = Path(argv[2])
    if dest.exists():
        print("destination exists", file=sys.stderr)
        sys.exit(1)
    dest.mkdir(parents=True)
    (dest / "payload.txt").write_text("stub-payload\n")
    (dest / "VOLUME").write_text("stub")
    emit({"target": "h", "source_generation": argv[1], "destination": str(dest),
          "last_tx": control.get("tx", 7),
          "state_digest": control.get("restore_digest", control.get("digest", "d1")),
          "volume_identity": control.get("restore_identity", control.get("identity", "src-id")),
          "healthy": True, "verified_chunks": 3, "bad_chunks": 0,
          "transfer_seconds": 0.01, "verification_seconds": 0.01})
elif cmd == "doctor":
    emit({"healthy": True})
elif cmd == "verify":
    emit({"healthy": True, "bad_chunks": 0})
else:
    print(f"stub banyan: unknown command {cmd!r}", file=sys.stderr)
    sys.exit(2)
'''


def stub_mode():
    base = Path(tempfile.mkdtemp(prefix="wl-backup-stub-"))
    home_dir = base / "home"
    home_dir.mkdir(parents=True)
    os.environ["WORLDLINE_HOME"] = str(home_dir)
    control_path = base / "control.json"
    bin_dir = base / "bin"
    bin_dir.mkdir()
    stub = bin_dir / "banyan"
    stub.write_text("#!/usr/bin/env python3\n" + STUB)
    stub.chmod(0o755)
    os.environ["WL_STUB_CONTROL"] = str(control_path)

    def set_control(**kw):
        data = {"tx": 7, "digest": "d1", "identity": "src-id",
                "writer_locked": False, "lag": 0, "fail_replicate": 0,
                "calls": []}
        data.update(kw)
        control_path.write_text(json.dumps(data))
        return data

    def control():
        return json.loads(control_path.read_text())

    def drive(name):
        volume = home_dir / "drives" / name / "volume"
        volume.mkdir(parents=True)
        (volume / "VOLUME").write_text("stub-volume")
        return volume

    def state(name):
        return json.loads((home_dir / "backup-state" / name / "state.json").read_text())

    def replicate_calls():
        return [c for c in control()["calls"] if c and c[0] == "replicate-ssh"]

    remote = "backup@example-host:/srv/banyan/dev"
    common = ["--banyan", str(stub), "--retries", "2", "--retry-delay", "0"]

    drive("dev")
    set_control(fail_replicate=1)
    code, out, err = call(["run", "dev", "--remote", remote] + common)
    check("retry-then-success exit", code == 0, err)
    check("retry-then-success state", state("dev")["status"] == "succeeded"
          and len(state("dev")["attempts"]) == 2, state("dev"))

    drive("exhaust")
    set_control(fail_replicate=9)
    code, out, err = call(["run", "exhaust", "--remote", remote,
                           "--banyan", str(stub), "--retries", "1",
                           "--retry-delay", "0"])
    check("retries-exhausted exit", code == 1 and out["status"] == "failed", (code, out, err))
    check("retries-exhausted attempts", len(state("exhaust")["attempts"]) == 2)

    drive("bare")
    set_control()
    code, out, err = call(["bare", "--remote", remote, "--banyan", str(stub)])
    check("bare drive defaults to run", code == 0 and out["status"] == "succeeded", (code, err))

    drive("locked")
    set_control(writer_locked=True)
    code, out, err = call(["run", "locked", "--remote", remote,
                           "--banyan", str(stub), "--retries", "0",
                           "--require-quiesced"])
    check("require-quiesced refuses live writer", code == 1, (code, err))
    check("require-quiesced never replicates", replicate_calls() == [], control()["calls"])
    check("require-quiesced recorded",
          "writer" in (state("locked")["last_error"] or ""), state("locked"))

    drive("badremote")
    set_control()
    code, out, err = call(["run", "badremote", "--remote", "relative/path",
                           "--banyan", str(stub)])
    check("bad remote fails fast", code == 1 and replicate_calls() == [], (code, err))

    drive("keys")
    set_control()
    code, out, err = call(["run", "keys", "--remote", remote, "--banyan", str(stub),
                           "--key-file", str(base / "k")])
    check("key pairing enforced", code == 1 and replicate_calls() == [], (code, err))

    drive("cfg")
    set_control()
    config = base / "backup.json"
    config.write_text(json.dumps({"remote": remote, "retries": 0}))
    code, out, err = call(["run", "cfg", "--config", str(config), "--banyan", str(stub)])
    check("config supplies remote", code == 0, (code, err))
    config.write_text(json.dumps({"remote": "relative/bad", "retries": 0}))
    code, out, err = call(["run", "cfg", "--config", str(config), "--remote", remote,
                           "--banyan", str(stub)])
    check("flag overrides config", code == 0, (code, err))

    drive("laggy")
    set_control(lag=2)
    code, out, err = call(["status", "laggy", "--remote", remote, "--banyan", str(stub)])
    check("status reports lag, still clean", code == 0
          and out["lag_transactions"] == 2
          and out["state_matches_source"] is False
          and out["healthy"] is True, (code, out, err))

    drive("bg")
    set_control(fail_replicate=1)
    code, out, err = call(["run", "bg", "--remote", remote, "--banyan", str(stub),
                           "--background", "--retries", "2", "--retry-delay", "0.05"])
    check("background launches detached", code == 0 and out["background"] is True
          and out["pid"] != os.getpid(), (code, out, err))
    deadline = time.time() + 15
    seen = None
    while time.time() < deadline:
        seen = state("bg")
        if seen["status"] in ("succeeded", "failed"):
            break
        time.sleep(0.1)
    check("background job completes", seen and seen["status"] == "succeeded"
          and len(seen["attempts"]) == 2, seen)

    drive("rest")
    set_control()
    fresh = base / "restored"
    code, out, err = call(["restore", "rest", str(fresh), "--remote", remote,
                           "--banyan", str(stub)])
    check("restore fresh succeeds", code == 0 and out["healthy"] is True, (code, out, err))
    check("restore payload present", (fresh / "payload.txt").read_text() == "stub-payload\n")
    check("restore post-verified", out["checks"]["doctor"] is True
          and out["checks"]["verify"] is True
          and out["checks"]["inspect"]["state_digest"] == "d1", out)
    code, out, err = call(["restore", "rest", str(fresh), "--remote", remote,
                           "--banyan", str(stub)])
    check("restore refuses existing path", code == 1, (code, err))

    drive("wrongid")
    set_control(restore_identity="someone-else")
    fresh2 = base / "restored-wrong"
    code, out, err = call(["restore", "wrongid", str(fresh2), "--remote", remote,
                           "--banyan", str(stub)])
    check("restore identity mismatch fails closed", code == 1
          and out["healthy"] is False and fresh2.exists(), (code, out, err))

    print(f"STUB PASS ({len(PASS)} checks): {base}")


def real_mode(banyan):
    import subprocess
    if not os.environ.get("BANYAN_SSH_BINARY"):
        print("real mode requires scripts/with_test_sshd.sh "
              "(BANYAN_SSH_BINARY unset); skipping", file=sys.stderr)
        return 2
    banyan = str(Path(banyan).resolve())
    base = Path(tempfile.mkdtemp(prefix="wl-backup-real-"))
    home_dir = base / "home"
    home_dir.mkdir(parents=True)
    os.environ["WORLDLINE_HOME"] = str(home_dir)
    volume = home_dir / "drives" / "dev" / "volume"
    subprocess.run([banyan, "init", str(volume)], check=True, capture_output=True)

    def banyan_run(*args, **kw):
        return subprocess.run([banyan, *args], text=True, capture_output=True, **kw)

    payload1 = b"worldline-backup-real-1\n"
    (base / "one.txt").write_bytes(payload1)
    assert banyan_run("put", str(volume), "one.txt", "--file", str(base / "one.txt")).returncode == 0

    replica = base / "replica"
    remote = f"{getpass.getuser()}@localhost:{replica}"
    extra = ["--remote-banyan", banyan]
    if os.environ.get("BANYAN_TEST_SSH_PORT"):
        extra += ["--ssh-port", os.environ["BANYAN_TEST_SSH_PORT"]]
    common = ["--banyan", banyan, "--remote", remote] + extra

    code, out, err = call(["run", "dev"] + common + ["--retries", "1",
                                                      "--retry-delay", "1"])
    check("real first replication", code == 0 and out["status"] == "succeeded"
          and out["last_report"]["healthy"] is True
          and out["last_report"]["bad_chunks"] == 0
          and out["last_report"]["source_last_tx"]
          == out["last_report"]["destination_last_tx"] > 0, (code, out, err))
    first_tx = out["last_report"]["source_last_tx"]

    code, out, err = call(["run", "dev"] + common)
    check("real unchanged round skips", code == 0
          and out["last_report"]["skipped_unchanged"] is True, (code, out, err))

    payload2 = b"worldline-backup-real-2\n"
    (base / "two.txt").write_bytes(payload2)
    assert banyan_run("put", str(volume), "/two.txt", "--file",
                   str(base / "two.txt")).returncode == 0
    code, out, err = call(["run", "dev"] + common)
    check("real incremental round", code == 0
          and out["last_report"]["source_last_tx"] > first_tx, (code, out, err))

    payload3 = b"worldline-backup-real-3\n"
    (base / "three.txt").write_bytes(payload3)
    assert banyan_run("put", str(volume), "/three.txt", "--file",
                   str(base / "three.txt")).returncode == 0
    code, out, err = call(["run", "dev", "--background"] + common)
    check("real background launches", code == 0 and out["background"] is True,
          (code, out, err))
    state_path = home_dir / "backup-state" / "dev" / "state.json"
    deadline = time.time() + 120
    seen = None
    while time.time() < deadline:
        seen = json.loads(state_path.read_text())
        if seen["status"] in ("succeeded", "failed"):
            break
        time.sleep(0.5)
    check("real background completes", seen and seen["status"] == "succeeded", seen)

    code, out, err = call(["status", "dev"] + common)
    check("real status clean, zero lag", code == 0 and out["healthy"] is True
          and out["lag_transactions"] == 0
          and out["state_matches_source"] is True, (code, out, err))

    fresh = base / "restored"
    code, out, err = call(["restore", "dev", str(fresh)] + common)
    check("real restore verified fresh", code == 0 and out["healthy"] is True
          and out["checks"]["doctor"] is True
          and out["checks"]["verify"] is True, (code, out, err))
    for name, payload in (("one.txt", payload1), ("/two.txt", payload2),
                          ("/three.txt", payload3)):
        got = banyan_run("get", str(fresh), name)
        check(f"real restored payload {name}", got.returncode == 0
              and got.stdout.encode() == payload, got)
    code, out, err = call(["restore", "dev", str(fresh)] + common)
    check("real restore refuses existing path", code == 1, (code, err))

    print(f"REAL PASS ({len(PASS)} checks): {base}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--real":
        sys.exit(real_mode(sys.argv[2]))
    if len(sys.argv) != 1:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    stub_mode()
