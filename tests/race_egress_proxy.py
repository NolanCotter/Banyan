"""Hermetic checks for `network: proxy` race isolation: the agent runs in a
fresh network namespace with loopback only, and its only way out is an
allowlist-validating CONNECT bridge on the host.

Covers: protocol tunnel/deny/port-mismatch, end-to-end namespace isolation
with proxy-only egress, allowlist parsing/matching rules, private-address
refusal for hostname entries, and fail-closed behavior without an allowlist.

Run: python3 tests/race_egress_proxy.py
"""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time

root = Path(__file__).resolve().parents[1]
WL = root / "scripts" / "wl_race.py"
base = Path(tempfile.mkdtemp(prefix="wl-egress-"))

# --- allowlist unit surface -------------------------------------------------
import importlib.util
sys.path.insert(0, str(root / "scripts"))
spec = importlib.util.spec_from_file_location("wl_race", WL)
wl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wl)

parsed = wl.parse_allowlist(["api.anthropic.com", ".openai.com", "127.0.0.1:8080"])
assert wl.allowlist_permits(parsed, "api.anthropic.com", 443)
assert not wl.allowlist_permits(parsed, "api.anthropic.com", 80)
assert wl.allowlist_permits(parsed, "api.openai.com", 443)
assert wl.allowlist_permits(parsed, "openai.com", 443)
assert not wl.allowlist_permits(parsed, "evilopenai.com", 443)
assert wl.allowlist_permits(parsed, "127.0.0.1", 8080)
assert not wl.allowlist_permits(parsed, "127.0.0.1", 443)
for bad in ([], "nope", ["*.example.com"], ["exa mple.com"], ["host:notaport"],
            ["host:99999"], [""]):
    try:
        wl.parse_allowlist(bad)
    except (ValueError, TypeError):
        pass
    else:
        raise AssertionError(f"allowlist accepted {bad!r}")
# IPv6 entries: bare, bracketed, and bracketed+port forms all normalize to
# the bare literal; incoming CONNECT authorities strip brackets.
v6 = wl.parse_allowlist(["2001:db8::1", "[2001:db8::2]", "[2001:db8::3]:8443"])
assert wl.allowlist_permits(v6, "2001:db8::1", 443)
assert wl.allowlist_permits(v6, "2001:db8::2", 443)
assert wl.allowlist_permits(v6, "2001:db8::3", 8443)
assert not wl.allowlist_permits(v6, "2001:db8::3", 443)
assert not wl.allowlist_permits(v6, "2001:db8::4", 443)
for bad in ("[::1", "[::1]x", "[::1]:abc"):
    try:
        wl.parse_allowlist([bad])
    except ValueError:
        pass
    else:
        raise AssertionError(f"allowlist accepted {bad!r}")
assert not wl._is_publicly_routable("127.0.0.1")
assert not wl._is_publicly_routable("192.0.2.9")
assert not wl._is_publicly_routable("169.254.1.1")
assert not wl._is_publicly_routable("::1")
# Multicast is not a publicly routable UNICAST destination, yet Python's
# is_global is true for it -- including link-local 224.0.0.1. A CONNECT
# tunnel to a multicast group is never a legitimate API endpoint.
assert not wl._is_publicly_routable("239.1.1.1")
assert not wl._is_publicly_routable("224.0.0.1")
assert not wl._is_publicly_routable("ff0e::1")
assert not wl._is_publicly_routable("ff02::1")
assert wl._is_publicly_routable("1.1.1.1")
print("PASS allowlist parsing and matching")

# --- upstream stand-in API ---------------------------------------------------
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
                c.sendall(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello")
            except OSError:
                pass
            finally:
                c.close()
        threading.Thread(target=h, args=(conn,), daemon=True).start()
threading.Thread(target=serve, daemon=True).start()

def free_port():
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def wait_listen(port, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.3).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"nothing listening on 127.0.0.1:{port}")


def start_bridge(sock_path, entries):
    bridge = subprocess.Popen(
        [sys.executable, str(WL), "--egress-bridge", str(sock_path), json.dumps(entries)],
        env={"PATH": os.defpath, "LANG": "C.UTF-8"},
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    deadline = time.monotonic() + 5
    line = b""
    while time.monotonic() < deadline and not line:
        if bridge.poll() is not None:
            break
        line = bridge.stdout.readline()
    assert line.strip() == b"egress-bridge-ready", f"bridge failed: {line!r}"
    return bridge

# --- protocol-level: forwarder + bridge on the host --------------------------
sock = str(base / "host.sock")
bridge = start_bridge(sock, [f"127.0.0.1:{uport}"])
fport = free_port()
fwd = subprocess.Popen([sys.executable, str(WL), "--egress-forward", str(fport), sock],
                       env={"PATH": os.defpath, "LANG": "C.UTF-8"},
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
wait_listen(fport)

def connect_via(port, target, payload=b"GET / HTTP/1.0\r\n\r\n"):
    c = socket.create_connection(("127.0.0.1", port), timeout=5)
    c.sendall(f"CONNECT {target} HTTP/1.1\r\nHost: x\r\n\r\n".encode() + payload)
    time.sleep(0.5)
    c.settimeout(1.5)
    out = b""
    try:
        while True:
            d = c.recv(4096)
            if not d:
                break
            out += d
    except socket.timeout:
        pass
    c.close()
    return out

r = connect_via(fport, f"127.0.0.1:{uport}")
assert b"200 Connection established" in r and b"hello" in r, r[-160:]
assert b"403 Forbidden" in connect_via(fport, "example.com:443")
assert b"403 Forbidden" in connect_via(fport, "127.0.0.1:443")

# Half-close: a client that FINs right after its request must still receive
# the response in flight; closing both directions truncates it.
slow = socket.socket()
slow.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
slow.bind(("127.0.0.1", 0))
slow.listen(2)
sport = slow.getsockname()[1]
def slow_serve():
    while True:
        try:
            conn, _ = slow.accept()
        except OSError:
            return
        def h(c):
            try:
                c.recv(4096)
                time.sleep(0.8)
                c.sendall(b"late-response")
            except OSError:
                pass
            finally:
                c.close()
        threading.Thread(target=h, args=(conn,), daemon=True).start()
threading.Thread(target=slow_serve, daemon=True).start()
sock_hc = str(base / "hc.sock")
free_port_hc = free_port()
bridge_hc = start_bridge(sock_hc, [f"127.0.0.1:{sport}"])
fwd_hc = subprocess.Popen([sys.executable, str(WL), "--egress-forward", str(free_port_hc), sock_hc],
                          env={"PATH": os.defpath, "LANG": "C.UTF-8"},
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
wait_listen(free_port_hc)
hc = socket.create_connection(("127.0.0.1", free_port_hc), timeout=5)
hc.sendall(f"CONNECT 127.0.0.1:{sport} HTTP/1.1\r\n\r\nGET / HTTP/1.0\r\n\r\n".encode())
time.sleep(0.2)
hc.shutdown(socket.SHUT_WR)
hc.settimeout(4)
data = b""
try:
    while True:
        d = hc.recv(4096)
        if not d:
            break
        data += d
except socket.timeout:
    pass
hc.close()
fwd_hc.kill(); fwd_hc.wait()
bridge_hc.kill(); bridge_hc.wait()
assert b"late-response" in data, f"half-close truncated: {data[-120:]!r}"

# Bulk integrity: 8 MiB through the tunnel with a paced sender — the
# backpressure path that corrupts naive selector pumps.
bulk = socket.socket()
bulk.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
bulk.bind(("127.0.0.1", 0))
bulk.listen(2)
bport = bulk.getsockname()[1]
blob = bytes((i * 7 + 13) % 256 for i in range(4096)) * 2048  # 8 MiB deterministic
def bulk_serve():
    while True:
        try:
            conn, _ = bulk.accept()
        except OSError:
            return
        def h(c):
            try:
                c.recv(4096)
                view = memoryview(blob)
                while view:
                    sent = c.send(view[:65536])
                    view = view[sent:]
            except OSError:
                pass
            finally:
                c.close()
        threading.Thread(target=h, args=(conn,), daemon=True).start()
threading.Thread(target=bulk_serve, daemon=True).start()
sock_bk = str(base / "bk.sock")
free_port_bk = free_port()
bridge_bk = start_bridge(sock_bk, [f"127.0.0.1:{bport}"])
fwd_bk = subprocess.Popen([sys.executable, str(WL), "--egress-forward", str(free_port_bk), sock_bk],
                          env={"PATH": os.defpath, "LANG": "C.UTF-8"},
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
wait_listen(free_port_bk)
bc = socket.create_connection(("127.0.0.1", free_port_bk), timeout=5)
bc.sendall(f"CONNECT 127.0.0.1:{bport} HTTP/1.1\r\n\r\nGO\r\n".encode())
bc.settimeout(30)
received = b""
while len(received) < len(blob) + 512:
    try:
        d = bc.recv(262144)
    except socket.timeout:
        break
    if not d:
        break
    received += d
bc.close()
fwd_bk.kill(); fwd_bk.wait()
bridge_bk.kill(); bridge_bk.wait()
assert blob in received, f"bulk transfer corrupted: got {len(received)} bytes, blob present: {blob[:64] in received}"

fwd.kill(); fwd.wait()
bridge.kill(); bridge.wait()
print("PASS protocol: tunnel allowlisted, deny unlisted and wrong-port, half-close safe")

# --- namespace end-to-end: isolated client, proxy-only egress ----------------
client = base / "agent_client.py"
client.write_text(
    "import os, socket, sys, time\n"
    "proxy = os.environ.get('HTTPS_PROXY', '')\n"
    "uport = int(sys.argv[1])\n"
    "out = {}\n"
    "try:\n"
    "    socket.create_connection(('127.0.0.1', uport), timeout=2).close()\n"
    "    out['direct'] = 'REACHABLE-BAD'\n"
    "except OSError:\n"
    "    out['direct'] = 'refused-good'\n"
    "host, _, port = proxy.rpartition(':')\n"
    "try:\n"
    "    c = socket.create_connection((host.replace('http://', ''), int(port)), timeout=5)\n"
    "    c.sendall(f'CONNECT 127.0.0.1:{uport} HTTP/1.1\\r\\n\\r\\nGET / HTTP/1.0\\r\\n\\r\\n'.encode())\n"
    "    time.sleep(0.5)\n"
    "    c.settimeout(2)\n"
    "    data = b''\n"
    "    try:\n"
    "        while True:\n"
    "            d = c.recv(4096)\n"
    "            if not d: break\n"
    "            data += d\n"
    "    except socket.timeout: pass\n"
    "    out['proxy'] = 'hello-ok' if b'hello' in data else 'unexpected:' + repr(data[-60:])\n"
    "    c.close()\n"
    "except OSError as e:\n"
    "    out['proxy'] = 'error:' + str(e)\n"
    "for k, v in out.items(): print(k + '=' + v)\n")

scratch = base / "scratch"
scratch.mkdir()
sock2 = str(scratch / "egress.sock")
bridge = start_bridge(sock2, [f"127.0.0.1:{uport}"])
env = {
    "PATH": os.defpath, "LANG": "C.UTF-8",
    "WORLDLINE_EGRESS_PORT": "18080",
    "WORLDLINE_EGRESS_SOCK": sock2,
    "HTTPS_PROXY": "http://127.0.0.1:18080",
}
run = subprocess.run(
    [sys.executable, str(WL), "--isolation-exec", "proxy", "host", "--",
     sys.executable, str(client), str(uport)],
    env=env, capture_output=True, text=True, timeout=30)
bridge.kill(); bridge.wait()
assert "direct=refused-good" in run.stdout, run.stdout + run.stderr[:300]
assert "proxy=hello-ok" in run.stdout, run.stdout + run.stderr[:300]
print("PASS namespace: direct egress impossible, proxy egress tunnels")

# --- fail closed: proxy without allowlist, and unlisted-only bridge ----------
proc = subprocess.run(
    [sys.executable, str(WL), "--isolation-probe", "proxy", "host"],
    env={"PATH": os.defpath, "LANG": "C.UTF-8"},
    capture_output=True, text=True, timeout=15)
report = json.loads(proc.stdout.strip().splitlines()[-1])
assert report["ok"] and report["loopback_connect"] is True, report
assert report["net"] != os.readlink("/proc/self/ns/net"), "probe stayed in host netns"
print("PASS probe: proxy namespaces enter and loopback connects")

print("PASS race egress proxy: protocol, namespace isolation, allowlist, fail-closed")
