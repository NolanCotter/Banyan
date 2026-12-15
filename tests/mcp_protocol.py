"""Check MCP framing and grants without opening a volume."""
import json
import os
from pathlib import Path
import subprocess
import tempfile


server = Path(__file__).resolve().parents[1] / "scripts/forkweave-mcp"


def message(method, ident=None, **params):
    request = dict(jsonrpc="2.0", method=method, params=params)
    if ident is not None:
        request["id"] = ident
    return json.dumps(request).encode() + b"\n"


with tempfile.TemporaryDirectory() as directory:
    refs = Path(directory) / "refs"
    refs.mkdir()
    (refs / "dev").write_text("dev")
    (refs / "other").write_text("dev")
    env = dict(os.environ, FORKWEAVE_HOME=directory)
    wrong = subprocess.run([server, "other", "--allow-merge"], env=env, input=b"", capture_output=True)
    assert wrong.returncode and b"not a branch" in wrong.stderr, wrong
    ready = message("notifications/initialized")
    requests = [
        ready, message("tools/list", 1),
        message("initialize", 2, protocolVersion="2025-06-18"),
        message("tools/list", 3), ready, message("tools/list", 4),
        message("tools/call", 5, name="workspace_merge", arguments={"workspace": "other"}),
        message("tools/call", 6, name="workspace_destroy", arguments={"workspace": "other"}),
        message("tools/call", 7, name="workspace_usage", arguments={"workspace": "other"}),
        message("initialize", 8, protocolVersion="2025-06-18"),
        message("tools/call", name="workspace_fork", arguments={"workspace": "silent"}),
        b"\xff\n", b"x" * 70000 + b"\n", message("ping", "ok"),
    ]
    output = subprocess.check_output([server, "dev"], input=b"".join(requests), env=env)
    replies = [json.loads(line) for line in output.splitlines()]
    legacy_env=dict(env,FORKWEAVE_HOME="",WORLDLINE_HOME=directory)
    legacy_out=subprocess.check_output([server.with_name("worldline-mcp"), "dev"],
        input=message("initialize", 2, protocolVersion="2025-06-18"),env=legacy_env)
    assert json.loads(legacy_out)["result"]["serverInfo"]["name"] == "worldline"
    assert len(replies) == 11, replies
    assert all("error" in replies[i - 1] for i in (1, 3, 5, 6, 7, 8))
    assert replies[1]["result"]["protocolVersion"] == "2025-06-18"
    assert replies[1]["result"]["serverInfo"]["name"] == "forkweave"
    assert len(replies[3]["result"]["tools"]) == 5
    assert replies[-3]["error"]["code"] == -32700
    assert "error" in replies[-2]
    assert replies[-1] == {"jsonrpc": "2.0", "id": "ok", "result": {}}
    assert not (refs / "silent").exists()
    print("PASS: handshake, owner scope, denied tools, notifications and framing")
