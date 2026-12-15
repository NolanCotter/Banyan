"""Stdio MCP adapter: handshake, scoping, grants, limits and isolation between sessions."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

cli = Path(__file__).resolve().parents[1]/"scripts/worldline"
mcp = Path(__file__).resolve().parents[1]/"scripts/worldline-mcp"
base = Path(tempfile.mkdtemp(prefix="wl-mcp-"))
home = base/"state"
home.mkdir()
env = dict(os.environ, WORLDLINE_HOME=str(home))

def wl(*args):
    return json.loads(subprocess.check_output([cli, *args], env=env))

wl("create", "dev")

class Mcp:
    def __init__(self, *extra):
        self.proc = subprocess.Popen([str(mcp), "dev", *extra], env=env,
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.next_id = 0
    def request(self, method, params=None):
        self.next_id += 1
        self.proc.stdin.write((json.dumps({"jsonrpc":"2.0","id":self.next_id,
                                           "method":method,"params":params or {}})+"\n").encode())
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        assert line, f"no response to {method}"
        return json.loads(line)
    def notify(self, method):
        self.proc.stdin.write((json.dumps({"jsonrpc":"2.0","method":method})+"\n").encode())
        self.proc.stdin.flush()
    def start(self):
        reply = self.request("initialize", {"protocolVersion":"2025-06-18"})
        assert reply["result"]["protocolVersion"] == "2025-06-18", reply
        assert "result" in self.request("ping"), "ping failed"
        self.notify("notifications/initialized")
        return reply
    def call(self, tool, **arguments):
        reply = self.request("tools/call", {"name":tool, "arguments":arguments})
        if "error" in reply:
            return None, reply["error"]["message"]
        result = reply["result"]
        return result, (result["content"][0]["text"] if result["content"] else "")
    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=15)

# Unknown protocol versions fall back to a supported one.
probe = Mcp()
reply = probe.request("initialize", {"protocolVersion":"1999-01-01"})
assert reply["result"]["protocolVersion"] == "2025-11-25", reply
probe.close()

# Requests before the initialized notification are refused.
early = Mcp()
early.request("initialize", {"protocolVersion":"2025-06-18"})
reply = early.request("tools/list")
assert "error" in reply and "initialize first" in reply["error"]["message"], reply
early.close()

one = Mcp()
one.start()
tools = {tool["name"] for tool in one.request("tools/list")["result"]["tools"]}
assert "workspace_merge" not in tools and "workspace_destroy" not in tools, tools
assert {"workspace_fork","workspace_diff","workspace_usage","workspace_snapshot","workspace_restore"} <= tools, tools

# Fork creates real isolated workspaces with admission limits.
result, text = one.call("workspace_fork", workspace="agent-1")
assert result and not result["isError"], text
result, text = one.call("workspace_fork", workspace="agent-2")
assert result and not result["isError"], text
status = wl("status", "dev")
assert "agent-1" in status["branches"] and "agent-2" in status["branches"], status

# Usage reads real workspace accounting.
result, text = one.call("workspace_usage", workspace="agent-1")
assert result and not result["isError"], text
usage = json.loads(text)
assert usage["files_in_worldline"] == 0, usage

# A second session cannot act on the first session's workspaces.
two = Mcp()
two.start()
result, message = two.call("workspace_usage", workspace="agent-1")
assert result is None and "outside session" in message, (result, message)
two.close()

# Invalid names and unknown tools are rejected before reaching the CLI.
result, message = one.call("workspace_fork", workspace="../escape")
assert result is None and "invalid" in message, (result, message)
result, message = one.call("workspace_delete", workspace="agent-1")
assert result is None and "not granted" in message, (result, message)

# Snapshots and restores stay inside the owning session.
result, text = one.call("workspace_snapshot", workspace="agent-1", snapshot="saved-1")
assert result and not result["isError"], text
result, text = one.call("workspace_restore", workspace="agent-3", snapshot="saved-1")
assert result and not result["isError"], text
result, message = one.call("workspace_restore", workspace="agent-4", snapshot="never-made")
assert result is None and "outside session" in message, (result, message)

# Session creation limit is enforced. Snapshots count as creations:
# fork x2 + snapshot + restore used 4 of 8, leaving room for 4 more.
for attempt in range(4, 8):
    result, text = one.call("workspace_fork", workspace=f"extra-{attempt}")
    assert result and not result["isError"], (attempt, text)
result, message = one.call("workspace_fork", workspace="one-too-many")
assert result is None and "limit" in message, (result, message)
one.close()

# Operator grants expose merge and destroy.
three = Mcp("--allow-merge", "--allow-destroy")
three.start()
tools = {tool["name"] for tool in three.request("tools/list")["result"]["tools"]}
assert "workspace_merge" in tools and "workspace_destroy" in tools, tools
result, text = three.call("workspace_fork", workspace="disposable")
assert result and not result["isError"], text
result, text = three.call("workspace_destroy", workspace="disposable")
assert result and not result["isError"], text
status = wl("status", "dev")
assert "disposable" not in status["branches"], status
three.close()

wl("stop", "dev")
print("PASS handshake, scoping, isolation, grants, limits against a real drive")
