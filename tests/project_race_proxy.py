"""Real race end-to-end with network "proxy": FUSE mounts, Landlock sandbox,
namespaces, and egress through the allowlist bridge only.

The provider agent runs inside a loopback-only network namespace and proves
both halves of the contract: direct egress is impossible, and the injected
proxy environment reaches an allowlisted upstream. A second provider with an
empty-of-match allowlist proves the deny path inside a real race.

Run: python3 tests/project_race_proxy.py   (needs the built banyan binary)
"""
from pathlib import Path
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

cli = Path(__file__).resolve().parents[1]/"scripts/banyan"
base = Path(tempfile.mkdtemp(prefix="wl-raceproxy-"))
home = base/"state"
home.mkdir()
os.environ["BANYAN_HOME"] = str(home)
repo = base/"git"
repo.mkdir()
os.chdir(repo)
def git(*a):
    return subprocess.check_output(["git", *a])
def wl(*a):
    return json.loads(subprocess.check_output([cli, *a]))
git("init", "-q")
git("config", "user.name", "Proxy Race Test")
git("config", "user.email", "test@example.invalid")
(repo/"hello").write_text("base")
git("add", ".")
git("commit", "-qm", "initial")

# Upstream stand-in API on host loopback. The allowlist uses the literal
# ip:port form, which is the only form permitted to reach a loopback target.
upstream = socket.socket()
upstream.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
upstream.bind(("127.0.0.1", 0))
upstream.listen(8)
uport = upstream.getsockname()[1]
def serve():
    while True:
        try:
            conn, _ = upstream.accept()
        except OSError:
            return
        def h(c):
            try:
                c.recv(4096)
                c.sendall(b"egress-ok")
            except OSError:
                pass
            finally:
                c.close()
        threading.Thread(target=h, args=(conn,), daemon=True).start()
threading.Thread(target=serve, daemon=True).start()

state = wl("init", ".")

# The agent: prove direct egress impossible, then tunnel through the proxy
# env the coordinator injected, writing outcomes into the branch itself so
# the race record carries proof rather than log scraping.
agent_code = """
import os, pathlib, socket, time
out = {}
try:
    socket.create_connection(("127.0.0.1", %d), timeout=2).close()
    out["direct"] = "REACHABLE-BAD"
except OSError:
    out["direct"] = "refused"
proxy = os.environ.get("HTTPS_PROXY", "")
try:
    host, _, port = proxy.rpartition(":")
    c = socket.create_connection((host.replace("http://", ""), int(port)), timeout=5)
    c.sendall(b"CONNECT 127.0.0.1:%d HTTP/1.1\\r\\n\\r\\nPING\\r\\n")
    time.sleep(0.6)
    c.settimeout(2)
    data = b""
    try:
        while True:
            d = c.recv(4096)
            if not d: break
            data += d
    except socket.timeout: pass
    out["proxy"] = "ok" if b"egress-ok" in data else "unexpected"
    c.close()
except OSError as e:
    out["proxy"] = "error"
pathlib.Path("proof.json").write_text(__import__("json").dumps(out))
""" % (uport, uport)

denied_code = """
import os, pathlib, socket
# This provider's allowlist does not cover the upstream: the tunnel must 403.
proxy = os.environ.get("HTTPS_PROXY", "")
try:
    host, _, port = proxy.rpartition(":")
    c = socket.create_connection((host.replace("http://", ""), int(port)), timeout=5)
    c.sendall(b"CONNECT 127.0.0.1:%d HTTP/1.1\\r\\n\\r\\nPING\\r\\n")
    c.settimeout(3)
    data = c.recv(4096)
    verdict = "denied" if b"403" in data else "NOT-DENIED-BAD"
except OSError:
    verdict = "denied"
pathlib.Path("proof.json").write_text(__import__("json").dumps({"deny": verdict}))
""" % uport

providers = {
    "default": "proxied",
    "providers": {
        "proxied": {
            "argv": [sys.executable, "-c", agent_code],
            "input": "stdin",
            "network": "proxy",
            "allowlist": [f"127.0.0.1:{uport}"],
        },
        "denied": {
            "argv": [sys.executable, "-c", denied_code],
            "input": "stdin",
            "network": "proxy",
            "allowlist": ["api.example.invalid"],
        },
    },
    "benchmarks": {},
}
(home/"providers.json").write_text(json.dumps(providers))

def branch_proof(rows, name):
    row = next(r for r in rows if r["agent"] == name)
    point = base/("inspect-" + name)
    wl("mount", row["branch"], point)
    try:
        return json.loads((point/"proof.json").read_text())
    finally:
        wl("unmount", row["branch"])

try:
    rows = wl("race", "proxy proof", "--agents", "2", "--provider", "proxied", "--timeout", "120")
    assert len(rows) == 2 and all(r["status"] == "ready" for r in rows), rows
    for row in rows:
        assert row["run"]["isolation"]["network"] == "proxy", row["run"]["isolation"]
        assert row["run"]["isolation"]["enforced"] is True
    for name in ("agent-1", "agent-2"):
        proof = branch_proof(rows, name)
        assert proof.get("direct") == "refused", proof
        assert proof.get("proxy") == "ok", proof
    print("PASS proxied race: direct egress impossible, allowlisted tunnel works in both agents")

    rows = wl("race", "deny proof", "--agents", "1", "--provider", "denied", "--timeout", "120")
    assert len(rows) == 1 and rows[0]["status"] == "ready", rows
    proof = branch_proof(rows, "agent-1")
    assert proof.get("deny") == "denied", proof
    print("PASS denied race: non-allowlisted upstream refused inside a real race")

    # Refusal without an allowlist: proxy mode with no entries must not run.
    bad = {"default": "x", "providers": {"x": {
        "argv": ["/bin/true"], "network": "proxy"}}, "benchmarks": {}}
    (home/"providers.json").write_text(json.dumps(bad))
    proc = subprocess.run([cli, "race", "should refuse", "--agents", "1", "--timeout", "30"],
                          capture_output=True, text=True)
    assert proc.returncode != 0, "proxy without allowlist raced"
    print("PASS fail-closed: proxy without allowlist refuses to race")

    # CLI-layer proxy: the spec is network-silent, so only the RESOLVED
    # policy is proxy. This must refuse before any scaffolding -- before
    # the snapshot, branches, and run directories exist -- because the
    # execute()-time rejection would otherwise strand them.
    silent = {"default": "x", "providers": {"x": {"argv": ["/bin/true"]}},
              "benchmarks": {}}
    (home/"providers.json").write_text(json.dumps(silent))
    before = set(wl("status", state["drive"])["branches"])
    before_runs = set(home.rglob("runs/*/agent-*"))
    proc = subprocess.run([cli, "race", "should refuse early", "--agents", "1",
                           "--timeout", "30", "--network", "proxy"],
                          capture_output=True, text=True)
    assert proc.returncode != 0, "CLI-level proxy without allowlist raced"
    assert 'requires a nonempty "allowlist"' in proc.stderr + proc.stdout, \
        proc.stderr[-200:]
    assert set(wl("status", state["drive"])["branches"]) == before, \
        "refused race leaked branches"
    leaked = set(home.rglob("runs/*/agent-*")) - before_runs
    assert not leaked, f"refused race leaked run directories: {leaked}"
    print("PASS fail-fast: CLI-layer proxy without allowlist refuses before scaffolding")
finally:
    try:
        wl("stop", state["drive"])
    except Exception:
        pass

print("PASS project race proxy: isolation contract holds inside real races")
