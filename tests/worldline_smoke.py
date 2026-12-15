"""Run against an isolated, synthetic Linux daemon with working FUSE."""
import concurrent.futures
import errno
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile


cli = Path(__file__).resolve().parents[1] / "scripts/worldline"
base = Path(tempfile.mkdtemp(prefix="wl-"))
env = dict(os.environ, WORLDLINE_HOME=str(base / "data"))


def run(*args, reject=False):
    result = subprocess.run([cli, *args], env=env, text=True, capture_output=True)
    if reject:
        expected = "unmount" if reject is True else reject
        assert result.returncode and expected in result.stderr, result
        return
    assert result.returncode == 0, result
    return json.loads(result.stdout)


def write(name):
    path = base / name
    run("mount", name, path)
    assert path.is_mount()
    (path / "shared").write_text(name)
    with (path / name).open("w") as file:
        file.write(name)
        file.flush()
        os.fsync(file.fileno())
    assert (path / "shared").read_text() == name


def exercise_mcp():
    def message(method, **params):
        return {"jsonrpc": "2.0", "method": method, "params": params}

    def call(op, workspace, **extra):
        return message("tools/call", name="workspace_" + op,
                       arguments=dict(workspace=workspace, **extra))

    requests = [
        message("initialize", protocolVersion="2025-06-18"),
        message("notifications/initialized"), message("tools/list"),
        call("usage", "blue"), call("fork", "testagent"),
        call("snapshot", "testagent", snapshot="recovery"),
        call("restore", "recovered", snapshot="recovery"),
        call("diff", "recovered"), call("usage", "recovered"),
        call("merge", "recovered"), call("destroy", "testagent"),
    ]
    for i, msg in enumerate(requests):
        if i != 1:
            msg["id"] = i
    output = subprocess.check_output(
        [cli.with_name("worldline-mcp"), "dev", "--allow-destroy", "--files", "2"],
        input="".join(json.dumps(msg) + "\n" for msg in requests), env=env, text=True)
    replies = {row["id"]: row for row in map(json.loads, output.splitlines())}
    assert len(replies) == 10, replies
    assert len(replies[2]["result"]["tools"]) == 6
    assert "error" in replies[3] and "error" in replies[9]
    for i in (4, 5, 6, 7, 8, 10):
        assert not replies[i]["result"]["isError"], replies[i]
    assert "testagent" not in run("status", "dev")["branches"]


pid = run("create", "dev")["pid"]
try:
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda n: run("fork", "dev", n), ["red", "blue"]))
        list(pool.map(write, ["red", "blue"]))
    assert set(run("status", "dev")["mounts"]) == {"red", "blue"}
    run("merge", "red", reject=True)
    run("stop", "dev", reject=True)
    run("fork", "red", "retry", reject=True)
    run("mount", "blue", base / "duplicate", reject=True)
    for name in ("red", "blue"):
        assert (base / name / "shared").read_text() == name
        run("unmount", name)
        assert len(run("diff", name)) == 2
    run("fork", "red", "retry")
    run("merge", "red")
    assert run("diff", "red") == []
    exercise_mcp()
    assert run("status", "dev")["pid"] == pid
    # Only terminate the synthetic process associated with this private root.
    handle = os.pidfd_open(pid)
    try:
        assert str(base / "data/drives/dev").encode() in Path(f"/proc/{pid}/cmdline").read_bytes()
        signal.pidfd_send_signal(handle, signal.SIGKILL)
        select.select([handle], [], [])
    finally:
        os.close(handle)
    status = run("status", "dev")
    assert status["pid"] != pid
    assert len(run("diff", "blue")) == 3
    assert run("usage", "dev")["files_in_worldline"] == 2
    assert "testagent" not in status["branches"]
    run("mount", "recovered", base / "recovered")
    try:
        assert (base / "recovered/shared").read_text() == "red"
        try:
            (base / "recovered/third").touch()
        except OSError as error:
            assert error.errno == errno.EDQUOT, error
            assert not (base / "recovered/third").exists()
        else:
            raise AssertionError("restored file quota lost on restart")
    finally:
        run("unmount", "recovered")
    run("stop", "red", reject="drive name")
    assert run("stop", "dev")["stopped"]
    assert not run("stop", "dev")["stopped"]
    assert run("status", "dev")["pid"] != status["pid"]
    assert run("diff", "red") == []
    print("PASS: parallel mounts, isolation, busy refusal, merge, crash replay, stop/restart", base)
finally:
    for name in ("red", "blue"):
        if (base / name).is_mount():
            run("unmount", name)
    pid = run("status", "dev")["pid"]
    if str(base / "data/drives/dev").encode() in Path(f"/proc/{pid}/cmdline").read_bytes():
        os.kill(pid, signal.SIGTERM)
