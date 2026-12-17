"""Run command adapters against independent copy-on-write branches."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes
import difflib
import fcntl
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import threading
import tempfile
import uuid
from wl_project import HOME, atomic, command, export, load, lock, mount

CANCEL = threading.Event()
SANDBOX = Path(__file__).with_name("wl_sandbox.py")

# Providers that `race setup` may offer. Templates are starting points only:
# setup never executes a candidate, so argv tails are the documented
# noninteractive forms and should be checked against `<cli> --help`.
# No template adds a permission-bypass flag (e.g. --yolo, --auto).
PROVIDER_TEMPLATES = (
    dict(name="codex", argv=("exec", "--skip-git-repo-check"), env=("OPENAI_API_KEY",),
         allowlist=("api.openai.com", "chatgpt.com", ".chatgpt.com"),
         config=(".codex",),
         note="Codex file auth/config under ~/.codex is invisible inside the race "
              "sandbox (fresh HOME); an exported OPENAI_API_KEY is the supported path."),
    dict(name="claude", argv=("-p",), input="stdin", env=("ANTHROPIC_API_KEY",),
         allowlist=("api.anthropic.com",),
         config=(".claude",),
         note="Claude file credentials/config under ~/.claude are invisible inside "
              "the race sandbox (fresh HOME); an exported ANTHROPIC_API_KEY is the "
              "supported path."),
    dict(name="opencode", argv=("run",), env=("OPENAI_API_KEY", "ANTHROPIC_API_KEY"),
         allowlist=("api.openai.com", "api.anthropic.com"),
         config=(".config/opencode",),
         note="OpenCode provider/model config under ~/.config/opencode is invisible "
              "inside the race sandbox (fresh HOME); use a built-in model or a "
              "forwarded API-key env var."),
    dict(name="gemini", argv=("-p",), env=("GEMINI_API_KEY", "GOOGLE_API_KEY"),
         allowlist=("generativelanguage.googleapis.com",),
         config=(".gemini",),
         note="No approval-mode flag is added; a headless run may still stop for "
              "tool approval depending on version and settings."),
    dict(name="aider", argv=("--message",),
         env=("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY"),
         allowlist=("api.openai.com", "api.anthropic.com", "generativelanguage.googleapis.com"),
         config=(".aider.conf.yml",),
         note="The default model depends on a forwarded API-key env var; "
              "~/.aider.conf.yml is invisible inside the race sandbox (fresh HOME)."),
)
TEMPLATE_NAMES = tuple(t["name"] for t in PROVIDER_TEMPLATES)
# Mirrors the read/execute grants in wl_sandbox.py. A resolved binary
# outside these prefixes cannot be executed inside the Landlock sandbox.
SANDBOX_READ_PREFIXES = tuple(Path(p) for p in
                              ("/usr", "/bin", "/lib", "/lib64", "/nix/store", "/etc/ssl"))

# --- Network / SysV IPC isolation -------------------------------------------
# Landlock (wl_sandbox.py) restricts the filesystem only; it never isolates
# networking or IPC. The modes below are enforced with Linux namespaces
# instead: an unprivileged user+network namespace (plus an IPC namespace when
# requested), entered by the _isolation-exec helper in this same process
# tree before the Landlock sandbox execs the provider. "host" everywhere is
# the legacy default (no namespaces, no network/IPC isolation) and is chosen
# only when nothing below says otherwise; real provider CLIs that call a
# hosted API need it. An explicitly requested non-host mode FAILS CLOSED:
# the probe runs before the provider starts, and if namespace creation or
# loopback setup is unavailable the agent is refused rather than silently
# run on the host network/IPC. There is no fallback path that drops to host.
NETWORK_MODES = ("host", "off", "loopback", "proxy")
IPC_MODES = ("host", "private")
_ISOLATION_KEYS = ("network", "ipc")
_PROVIDER_SPEC_KEYS = frozenset(
    ("argv", "input", "env", "config", "note", "allowlist", *_ISOLATION_KEYS))
_CLONE_NEWUSER = 0x10000000
_CLONE_NEWIPC = 0x08000000
_CLONE_NEWNET = 0x40000000
_ISOLATION_HELPER = Path(__file__).resolve()
_PROBE_CACHE = {}
_PROBE_LOCK = threading.Lock()


# --- Egress proxy core ------------------------------------------------------
# network "proxy" mode: the agent runs in a fresh network namespace with only
# loopback up, exactly like "loopback" mode. What it adds is a controlled way
# out: a forwarder inside the namespace listens on 127.0.0.1 and speaks HTTP
# CONNECT; each request is relayed over a filesystem unix socket (reachable
# across network namespaces) to a bridge process running on the host network.
# The bridge — never the forwarder — validates host and port against the
# provider's allowlist, resolves DNS itself, dials, and then pipes bytes.
# TLS passes end-to-end through the pipe; the proxy cannot read it.
# After resolving, the bridge refuses private/loopback/link-local/reserved
# addresses unless the matching allowlist entry is a literal IP, so a
# hostname allowlist cannot be bent back onto the host's own network.

_EGRESS_CONNECT_TIMEOUT = 15
_EGRESS_MAX_HEADER = 8192
_EGRESS_MAX_CONNECTIONS = 64


class _ConnectionSlots:
    """Bounded concurrent-connection guard: beyond the cap, connections are
    dropped instead of pinning unbounded threads for the race duration."""

    def __init__(self, limit):
        self._semaphore = threading.BoundedSemaphore(limit)

    def acquire(self):
        return self._semaphore.acquire(blocking=False)

    def release(self):
        try:
            self._semaphore.release()
        except ValueError:
            pass


def _pipe_bidirectional(left, right):
    """Pump bytes both ways with blocking sockets and one pump thread per
    direction. A read EOF is a half-close: propagate shutdown(write) to the
    peer and let the reverse direction finish, or responses still in flight
    get truncated. Blocking IO is deliberate: a non-blocking selector pump
    must buffer partial writes by hand, and getting that wrong silently
    corrupts the TLS stream under backpressure."""
    def pump(source, sink):
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                sink.sendall(data)
        except OSError:
            pass
        finally:
            try:
                sink.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    forward = threading.Thread(target=pump, args=(left, right), daemon=True)
    reverse = threading.Thread(target=pump, args=(right, left), daemon=True)
    forward.start()
    reverse.start()
    forward.join()
    reverse.join()
    for stream in (left, right):
        try:
            stream.close()
        except OSError:
            pass


def _egress_bridge_main(argv):
    """Host-side bridge: `wl_race.py --egress-bridge <sock> <allowlist-json>`.

    Serves one unix socket. Each connection starts with one ascii line
    "CONNECT host:port\n"; the bridge answers "OK\n" or "DENIED\n" and,
    on success, pipes the connection to the dialed host. Validation is the
    whole point of the process, so a malformed or unlisted request never
    reaches a socket."""
    sock_path, allow_json = argv[0], argv[1]
    # Die with the coordinator: execute() terminates the bridge in its
    # finally, but a SIGKILLed coordinator never runs it. The same
    # parent-death contract the sandbox deathwatch provides for agents.
    if sys.platform == "linux":
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl(1, 9)  # PR_SET_PDEATHSIG, SIGKILL
        if os.getppid() == 1:
            os._exit(1)  # parent already gone before prctl landed
    parsed = parse_allowlist(json.loads(allow_json))
    try:
        os.unlink(sock_path)
    except FileNotFoundError:
        pass
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(sock_path)
    os.chmod(sock_path, 0o600)
    server.listen(16)
    print("egress-bridge-ready", flush=True)
    slots = _ConnectionSlots(_EGRESS_MAX_CONNECTIONS)

    def handle(conn):
        try:
            conn.settimeout(_EGRESS_CONNECT_TIMEOUT)
            header = b""
            while b"\n" not in header and len(header) < _EGRESS_MAX_HEADER:
                chunk = conn.recv(1024)
                if not chunk:
                    conn.close()
                    return
                header += chunk
            line, _, rest = header.partition(b"\n")
            try:
                verb, target, *_ = line.decode("ascii", "strict").strip().split()
                if target.startswith("["):
                    closing = target.find("]")
                    if closing < 0 or not target[closing + 1:].startswith(":"):
                        raise ValueError("bad bracketed authority")
                    host = target[1:closing]
                    port_text = target[closing + 2:]
                else:
                    host, port_text = target.rsplit(":", 1)
                port = int(port_text)
                if verb != "CONNECT" or not 1 <= port <= 65535:
                    raise ValueError("bad request")
            except (ValueError, UnicodeDecodeError):
                conn.sendall(b"DENIED\n")
                conn.close()
                return
            matched = allowlist_match(parsed, host, port)
            if matched is None:
                conn.sendall(b"DENIED\n")
                conn.close()
                return
            try:
                infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
            except OSError:
                conn.sendall(b"DENIED\n")
                conn.close()
                return
            literal = matched[2] and matched[0] == host.rstrip(".").lower()
            upstream = None
            for family, stype, proto, _canon, address in infos:
                if not literal and not _is_publicly_routable(address[0]):
                    continue
                try:
                    candidate = socket.socket(family, stype, proto)
                    candidate.settimeout(_EGRESS_CONNECT_TIMEOUT)
                    candidate.connect(address)
                    upstream = candidate
                    break
                except OSError:
                    continue
            if upstream is None:
                conn.sendall(b"DENIED\n")
                conn.close()
                return
            conn.sendall(b"OK\n")
            if rest:
                upstream.sendall(rest)
            conn.settimeout(None)
            upstream.settimeout(None)
            _pipe_bidirectional(conn, upstream)
        except OSError:
            try:
                conn.close()
            except OSError:
                pass

    while True:
        conn, _ = server.accept()
        if not slots.acquire():
            conn.close()
            continue
        def guarded(conn=conn):
            try:
                handle(conn)
            finally:
                slots.release()
        threading.Thread(target=guarded, daemon=True).start()


def _egress_forward_main(argv):
    """In-namespace forwarder: `wl_race.py --egress-forward <port> <sock>`.

    Listens on the namespace loopback and speaks enough HTTP CONNECT for a
    provider CLI's proxy env vars. Everything beyond the CONNECT line is
    piped verbatim after the bridge confirms; validation lives exclusively
    on the host side."""
    port, sock_path = int(argv[0]), argv[1]
    # The forwarder stays outside the Landlock sandbox (it must reach the
    # bridge socket) but shares the agent's user namespace, where the agent
    # is its parent after the helper execs the provider chain. Non-dumpable
    # blocks same-uid ptrace injection absent CAP_SYS_PTRACE, which the
    # exec'd agent no longer holds.
    if sys.platform == "linux":
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl(4, 0)  # PR_SET_DUMPABLE, off
        # Die with the chain leader: the forwarder is spawned by the
        # isolation helper before it execs the provider chain (same pid
        # throughout), so parent death means the agent is gone. execute()'s
        # process-group kill covers the normal path, but nothing else
        # stands between an orphaned forwarder and a permanent listener.
        parent = os.getppid()
        libc.prctl(1, 9)  # PR_SET_PDEATHSIG, SIGKILL
        if os.getppid() != parent:
            os._exit(0)  # parent died before the signal was armed
    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", port))
    server.listen(16)

    def handle(conn):
        try:
            conn.settimeout(_EGRESS_CONNECT_TIMEOUT)
            header = b""
            while b"\r\n\r\n" not in header and len(header) < _EGRESS_MAX_HEADER:
                chunk = conn.recv(1024)
                if not chunk:
                    conn.close()
                    return
                header += chunk
            head, _, _tail = header.partition(b"\r\n\r\n")
            first = head.split(b"\r\n", 1)[0]
            try:
                verb, target, *_ = first.decode("ascii", "strict").split()
                host, port_text = target.rsplit(":", 1)
                int(port_text)
                if verb != "CONNECT":
                    raise ValueError("CONNECT only")
            except (ValueError, UnicodeDecodeError):
                conn.sendall(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
                conn.close()
                return
            try:
                bridge = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                bridge.settimeout(_EGRESS_CONNECT_TIMEOUT)
                bridge.connect(sock_path)
                bridge.sendall(f"CONNECT {target}\n".encode("ascii"))
                reply = b""
                while b"\n" not in reply and len(reply) < 128:
                    chunk = bridge.recv(128)
                    if not chunk:
                        raise OSError("bridge closed")
                    reply += chunk
                line, _, rest = reply.partition(b"\n")
                if line.strip() != b"OK":
                    conn.sendall(b"HTTP/1.1 403 Forbidden\r\n\r\n")
                    conn.close()
                    bridge.close()
                    return
                conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
                if rest:
                    conn.sendall(rest)
                if _tail:
                    bridge.sendall(_tail)
                conn.settimeout(None)
                bridge.settimeout(None)
                _pipe_bidirectional(conn, bridge)
            except OSError:
                conn.sendall(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                conn.close()
        except OSError:
            try:
                conn.close()
            except OSError:
                pass

    print("egress-forward-ready", flush=True)
    slots = _ConnectionSlots(_EGRESS_MAX_CONNECTIONS)
    while True:
        conn, _ = server.accept()
        if not slots.acquire():
            conn.close()
            continue
        def guarded(conn=conn):
            try:
                handle(conn)
            finally:
                slots.release()
        threading.Thread(target=guarded, daemon=True).start()


def _reject_isolation_key_lookalikes(mapping, layer):
    """Reject keys that were almost certainly meant to be network/ipc.

    A typo in this layer is security configuration, not harmless metadata:
    silently ignoring it would downgrade the run to host networking. Exact
    unknown provider keys are rejected separately in provider(); this check
    also protects direct resolve_isolation(spec=...) callers.
    """
    offenders = []
    for key in mapping:
        if key in _ISOLATION_KEYS or not isinstance(key, str):
            continue
        folded = key.casefold()
        if folded in _ISOLATION_KEYS or difflib.get_close_matches(
                folded, _ISOLATION_KEYS, n=1, cutoff=0.72):
            offenders.append(str(key))
    if offenders:
        raise ValueError(
            f"{layer} has key(s) that look like mistyped isolation keys: "
            + ", ".join(sorted(offenders))
            + "; exact keys are network, ipc")


def _check_isolation_value(kind, value):
    modes = NETWORK_MODES if kind == "network" else IPC_MODES
    if value not in modes:
        raise ValueError(f"isolation {kind} must be one of "
                         f"{', '.join(modes)}; got {value!r}")
    return value


def resolve_isolation(spec=None, config_isolation=None, cli=None):
    """Resolve network/ipc modes. Precedence: CLI > provider spec >
    top-level providers.json "isolation" > default ("host", "host").

    Returns a dict with the resolved value and its source per key, so the
    run record shows exactly which layer requested (or omitted) isolation.
    Raises ValueError on malformed config rather than guessing."""
    spec = spec or {}
    config_isolation = config_isolation or {}
    cli = cli or {}
    if not isinstance(config_isolation, dict):
        raise ValueError('providers.json "isolation" must be an object '
                         'with "network" and/or "ipc" keys')
    if not isinstance(spec, dict) or not isinstance(cli, dict):
        raise ValueError("isolation spec and CLI layers must be objects")
    _reject_isolation_key_lookalikes(spec, "provider/benchmark spec")
    _reject_isolation_key_lookalikes(cli, "CLI isolation layer")
    unknown = sorted(set(config_isolation) - set(_ISOLATION_KEYS))
    if unknown:
        raise ValueError('providers.json "isolation" has unknown key(s): '
                         + ", ".join(unknown)
                         + "; allowed keys are network, ipc")
    picked = {}
    for layer_name, layer in (("cli", cli), ("provider", spec),
                              ("config", config_isolation)):
        for kind in _ISOLATION_KEYS:
            if kind in picked or kind not in layer:
                continue
            picked[kind] = (_check_isolation_value(kind, layer[kind]),
                            layer_name)
    return {"network": picked.get("network", ("host", "default"))[0],
            "network_source": picked.get("network", ("host", "default"))[1],
            "ipc": picked.get("ipc", ("host", "default"))[0],
            "ipc_source": picked.get("ipc", ("host", "default"))[1]}


def isolation_enforced(policy):
    return policy["network"] != "host" or policy["ipc"] != "host"


def _enter_isolation_namespaces(network, ipc):
    """Enter a new user namespace (plus network/IPC as requested) in this
    process, mapping only our own uid/gid to themselves.

    Self-mapping is what makes this usable unprivileged without an external
    `unshare` binary and without becoming root inside the namespace:
    /proc/self/{setgroups,gid_map,uid_map} accepts a single line mapping
    the writer's own ids. The process keeps its real uid/gid (so the FUSE
    mount and scratch files stay accessible exactly as before), holds
    capabilities inside the new namespace only until the next exec (which
    is what lets the helper raise loopback), and supplementary groups are
    left unmapped. Any failure raises; callers must not exec the provider."""
    if sys.platform != "linux":
        raise RuntimeError("namespace isolation requires Linux")
    libc = ctypes.CDLL(None, use_errno=True)
    flags = _CLONE_NEWUSER
    if network != "host":
        flags |= _CLONE_NEWNET
    if ipc != "host":
        flags |= _CLONE_NEWIPC
    # Capture ids BEFORE unshare: afterwards they read as the unmapped
    # overflow id (65534), which is not ours to map and gets EPERM.
    uid, gid = os.getuid(), os.getgid()
    if libc.unshare(flags) < 0:
        code = ctypes.get_errno()
        raise OSError(code, "unshare namespaces: " + os.strerror(code))

    def write(path, text):
        try:
            with open(path, "w") as stream:
                stream.write(text)
        except OSError as exc:
            raise OSError(exc.errno, f"{path}: {exc.strerror}") from exc

    try:
        write("/proc/self/setgroups", "deny")
    except FileNotFoundError:
        pass  # kernels before setgroups existed need no deny before gid_map
    write("/proc/self/gid_map", f"{gid} {gid} 1\n")
    write("/proc/self/uid_map", f"{uid} {uid} 1\n")


def _loopback_up():
    """Raise `lo` in the new network namespace. Must run before exec,
    while this process still holds its in-namespace capabilities."""
    class _Ifreq(ctypes.Structure):
        _fields_ = [("name", ctypes.c_char * 16),
                    ("flags", ctypes.c_short),
                    ("pad", ctypes.c_char * 22)]

    request = _Ifreq(b"lo", 0x1, b"")  # IFF_UP
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        fcntl.ioctl(sock.fileno(), 0x8914, request)  # SIOCSIFFLAGS
    except OSError as exc:
        raise RuntimeError(f"raising loopback failed: {exc}") from exc
    finally:
        sock.close()


def _loopback_connects():
    server = socket.socket()
    try:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        probe = socket.socket()
        probe.settimeout(2)
        try:
            probe.connect(server.getsockname())
            return True
        except OSError:
            return False
        finally:
            probe.close()
    finally:
        server.close()


def _isolation_child_main(argv):
    """Helper entry: enter namespaces, then exec the sandbox+provider.

    Runs as `python3 wl_race.py --isolation-exec <network> <ipc> -- <cmd>`.
    Exec (never fork) preserves pid/session/death-fd, so the coordinator's
    killpg and wl_sandbox.py's deathwatch keep their existing meaning.
    The helper is deliberately not run with -I: it must import the sibling
    wl_project module, and execute() passes it a constructed allowlist
    environment with no PYTHONPATH. Any isolation failure exits nonzero
    BEFORE the provider is exec'd -- there is no host-network retry."""
    try:
        network = _check_isolation_value("network", argv[0])
        ipc = _check_isolation_value("ipc", argv[1])
        if argv[2] != "--" or not argv[3:]:
            raise ValueError("usage: --isolation-exec <network> <ipc> -- <command>")
        _enter_isolation_namespaces(network, ipc)
        if network in ("loopback", "proxy"):
            _loopback_up()
        if network == "proxy":
            port = os.environ.get("WORLDLINE_EGRESS_PORT")
            sock = os.environ.get("WORLDLINE_EGRESS_SOCK")
            if not port or not sock:
                raise ValueError("proxy mode requires WORLDLINE_EGRESS_PORT/SOCK")
            forwarder = subprocess.Popen(
                [sys.executable, str(_ISOLATION_HELPER), "--egress-forward",
                 port, sock],
                env={"PATH": os.defpath, "LANG": "C.UTF-8"},
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            deadline = time.monotonic() + 20
            ready = False
            while time.monotonic() < deadline:
                if forwarder.poll() is not None:
                    break
                try:
                    probe = socket.create_connection(("127.0.0.1", int(port)), timeout=0.5)
                    probe.close()
                    ready = True
                    break
                except OSError:
                    time.sleep(0.05)
            if not ready:
                forwarder.kill()
                raise RuntimeError("egress forwarder did not start in the namespace")
    except Exception as exc:
        print(f"banyan isolation: refusing to exec provider: {exc}",
              file=sys.stderr)
        return 126
    try:
        os.execvp(argv[3], argv[3:])
    except OSError as exc:
        print(f"banyan isolation: cannot exec sandbox: {exc}",
              file=sys.stderr)
        return 127


def _isolation_probe_main(argv):
    """Helper entry: prove the requested namespaces can be entered here."""
    try:
        network = _check_isolation_value("network", argv[0])
        ipc = _check_isolation_value("ipc", argv[1])
        _enter_isolation_namespaces(network, ipc)
        loopback_connect = None
        if network in ("loopback", "proxy"):
            _loopback_up()
            loopback_connect = _loopback_connects()
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1
    print(json.dumps({
        "ok": True, "uid": os.getuid(), "gid": os.getgid(),
        "net": os.readlink("/proc/self/ns/net"),
        "ipc": os.readlink("/proc/self/ns/ipc"),
        "user": os.readlink("/proc/self/ns/user"),
        "loopback_connect": loopback_connect,
    }))
    return 0


def probe_isolation(network, ipc):
    """(ok, detail) for entering the requested namespaces, via a throwaway
    subprocess -- never in the coordinator, whose own namespaces must stay
    the host's. A probe counts only if the child really landed in different
    net/ipc namespaces than we are in (and loopback really connects when
    loopback was requested). Cached per (network, ipc) for the race run."""
    key = (network, ipc)
    with _PROBE_LOCK:
        if key in _PROBE_CACHE:
            return _PROBE_CACHE[key]
    detail = {"ok": False, "error": "probe did not run"}
    try:
        run = subprocess.run(
            [sys.executable, str(_ISOLATION_HELPER), "--isolation-probe",
             network, ipc],
            env={"PATH": os.defpath, "LANG": "C.UTF-8"},
            capture_output=True, text=True, timeout=15)
        lines = [line for line in run.stdout.splitlines() if line.strip()]
        parsed = json.loads(lines[-1]) if lines else {}
        detail = parsed if isinstance(parsed, dict) else {"ok": False}
        if run.returncode != 0 or not detail.get("ok"):
            detail = {"ok": False,
                      "error": detail.get("error") or run.stderr.strip()
                      or f"probe exited {run.returncode}"}
        elif network != "host" and detail.get("net") == os.readlink("/proc/self/ns/net"):
            detail = {"ok": False, "error": "probe stayed in the host network namespace"}
        elif ipc != "host" and detail.get("ipc") == os.readlink("/proc/self/ns/ipc"):
            detail = {"ok": False, "error": "probe stayed in the host IPC namespace"}
        elif network in ("loopback", "proxy") and detail.get("loopback_connect") is not True:
            detail = {"ok": False, "error": "loopback did not connect in the probe namespace"}
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        detail = {"ok": False, "error": str(exc)}
    result = (bool(detail.get("ok")), detail)
    with _PROBE_LOCK:
        _PROBE_CACHE[key] = result
    return result


def _sandbox_argv(argv, policy):
    """The command the coordinator spawns: Landlock sandbox always, wrapped
    in the namespace helper only when a non-host mode was resolved."""
    command = [sys.executable, "-I", str(SANDBOX), *argv]
    if not isolation_enforced(policy):
        return command
    return [sys.executable, str(_ISOLATION_HELPER), "--isolation-exec",
            policy["network"], policy["ipc"], "--", *command]


def _executable_file(path):
    try:
        return path.is_file() and os.access(path, os.X_OK)
    except OSError:
        return False


def detect_provider(template, environ, search_path, user_home, prefixes):
    """Locate one CLI by PATH/filesystem checks only; never executes it."""
    name = template["name"]
    dirs = []
    for entry in search_path.split(os.pathsep):
        raw = Path(entry or ".")
        dirs.append(raw if raw.is_absolute() else Path.cwd()/raw)
    # Beyond PATH, real installs hide in standard system/user locations.
    # WORLDLINE_PROVIDER_SCAN_DIRS replaces that fallback list wholesale
    # (empty means PATH only) so detection can be made hermetic.
    override = os.environ.get("WORLDLINE_PROVIDER_SCAN_DIRS")
    if override is not None:
        dirs += [Path(entry) for entry in override.split(os.pathsep) if entry]
    else:
        dirs += [Path("/usr/local/bin"), Path("/usr/bin"), Path("/bin"),
                 user_home/".local/bin", user_home/".npm-global/bin",
                 user_home/".nix-profile/bin"]
    candidates, seen, seen_resolved = [], set(), set()
    for folder in dirs:
        cand = folder/name
        if str(cand) in seen:
            continue
        seen.add(str(cand))
        if _executable_file(cand):
            try:
                resolved = cand.resolve()
            except (OSError, RuntimeError):
                resolved = cand.absolute()
            if str(resolved) not in seen_resolved:
                seen_resolved.add(str(resolved))
                candidates.append((cand, resolved))
    readable = lambda p: any(p == prefix or prefix in p.parents for prefix in prefixes)
    ready = [pair for pair in candidates if readable(pair[1])]
    chosen = ready[0] if ready else (candidates[0] if candidates else None)
    env_present = [k for k in template["env"] if environ.get(k)]
    env_missing = [k for k in template["env"] if not environ.get(k)]
    config_present = [hint for hint in template["config"] if (user_home/hint).exists()]
    warnings = []
    if chosen:
        if chosen != candidates[0]:
            warnings.append("Using a later sandbox-readable candidate instead of the first PATH match.")
        if chosen[0] != chosen[1]:
            warnings.append("The template invokes the resolved path directly. Check wrapper behavior before use.")
        if not readable(chosen[1]):
            warnings.append(
                "resolved path is outside the Landlock-readable prefixes "
                "(" + ", ".join(str(p) for p in prefixes) + "); install it under "
                "one of those prefixes (or a symlink resolving there) before "
                "racing with it")
        if template["env"] and not env_present:
            warnings.append(
                "none of " + ", ".join(template["env"]) + " is set in this shell; "
                "export one before `banyan race` if you rely on it, because "
                "file-based auth under HOME is invisible in the sandbox")
        if config_present:
            warnings.append(
                "found " + ", ".join("~/" + hint for hint in config_present) +
                " under the real HOME; race agents run with a fresh HOME, so "
                "config/auth there is invisible inside the sandbox")
        warnings.append(template["note"])
        warnings.append(
            "detection checks the executable path only and does not run the "
            "provider, so a script interpreter or runtime outside the sandbox "
            "prefixes/PATH may still fail at race time")
    spec = None
    if chosen and readable(chosen[1]):
        spec = {"argv": [str(chosen[1]), *template["argv"]]}
        if template.get("input") == "stdin":
            spec["input"] = "stdin"
        if env_present:
            spec["env"] = env_present
        if template.get("allowlist"):
            spec["allowlist"] = list(template["allowlist"])
    return dict(name=name, command=name, found=chosen is not None,
                path=str(chosen[0]) if chosen else None,
                resolved_path=str(chosen[1]) if chosen else None,
                executable=bool(candidates), sandbox_readable=bool(ready),
                candidates=[str(c) for c, _ in candidates],
                env_present=env_present, env_missing=env_missing,
                config_present=config_present, warnings=warnings, template=spec)


def _write_providers_new(path, config):
    """Create providers.json exclusively; an existing file is never replaced."""
    # Publish a complete file with no overwrite window for concurrent setup.
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w") as temporary:
        json.dump(config, temporary, indent=2)
        temporary.write("\n")
        temporary.flush()
        os.fsync(temporary.fileno())
        os.link(temporary.name, path)
    dir_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def setup_providers(args, environ=None, user_home=None, search_path=None, prefixes=None):
    """Report detected providers; write only on explicit --write, only if absent."""
    environ = os.environ if environ is None else environ
    user_home = Path.home() if user_home is None else Path(user_home)
    prefixes = SANDBOX_READ_PREFIXES if prefixes is None else tuple(Path(p) for p in prefixes)
    selected = list(getattr(args, "provider", None) or TEMPLATE_NAMES)
    unknown = [n for n in selected if n not in TEMPLATE_NAMES]
    if unknown:
        raise ValueError("unknown provider(s): " + ", ".join(unknown) +
                         "; choose from " + ", ".join(TEMPLATE_NAMES))
    path_value = environ.get("PATH", "") if search_path is None else search_path
    reports = [detect_provider(t, environ, path_value, user_home, prefixes)
               for t in PROVIDER_TEMPLATES if t["name"] in selected]
    target = HOME/"providers.json"
    exists = os.path.lexists(target)
    existing = None
    if exists:
        existing = dict(path=str(target), valid_json=False, providers=[], default=None)
        try:
            data = json.loads(target.read_text())
        except (OSError, ValueError):
            data = None
        if isinstance(data, dict):
            existing["valid_json"] = True
            if isinstance(data.get("providers"), dict):
                existing["providers"] = sorted(data["providers"])
            if isinstance(data.get("default"), str):
                existing["default"] = data["default"]
    ready = [r for r in reports if r["sandbox_readable"]]
    default = getattr(args, "default", None) or (ready[0]["name"] if ready else None)
    write = bool(getattr(args, "write", False))
    if getattr(args, "default", None) and default not in [r["name"] for r in ready]:
        raise ValueError("--default must name a detected sandbox-ready provider: " +
                         (", ".join(r["name"] for r in ready) or "none detected"))
    report = dict(providers_file=str(target), exists=exists, existing=existing,
                  mode="write" if write else "check", providers=reports,
                  written=[], default=default, error=None)
    if exists:
        if write:
            report["error"] = (str(target) + " already exists; refusing to overwrite "
                               "or merge it (edit it manually)")
            return report, 1
        return report, 0
    if not write:
        return report, 0
    if not ready:
        report["error"] = ("no detected provider is executable from a "
                           "Landlock-readable path; nothing written")
        return report, 1
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    config = {"default": default,
              "providers": {r["name"]: r["template"] for r in ready},
              "benchmarks": {}}
    _write_providers_new(target, config)
    report["written"] = [r["name"] for r in ready]
    return report, 0


def setup_main(argv):
    parser = argparse.ArgumentParser(
        prog=Path(sys.argv[0]).name + " race setup",
        description="Detect installed coding CLIs and optionally write a new "
                    "providers.json. Detection never executes a provider; "
                    "without --write nothing is written, and an existing "
                    "providers.json is never overwritten or merged.")
    parser.add_argument("--write", action="store_true",
                        help="write providers.json (only if absent, and only "
                             "sandbox-ready providers)")
    parser.add_argument("--provider", action="append", choices=TEMPLATE_NAMES,
                        help="repeat to limit detection to these providers")
    parser.add_argument("--default", choices=TEMPLATE_NAMES,
                        help="default provider for a written file")
    args = parser.parse_args(argv)
    try:
        report, code = setup_providers(args)
    except (OSError, ValueError) as exc:
        path = HOME / "providers.json"
        report = dict(error=str(exc), providers_file=str(path),
                      exists=os.path.lexists(path), written=[])
        code = 1
    print(json.dumps(report, indent=2))
    return code


def parse_allowlist(entries):
    """Validate one provider egress allowlist.

    Entries are hostnames or literal IPs, optionally with a :port suffix,
    lowercased. A leading dot matches the apex host and its subdomains:
    ".anthropic.com" covers both "anthropic.com" and "api.anthropic.com".
    No other wildcards exist.
    Returns a list of (host_pattern, port_or_none, is_literal_ip)."""
    if not isinstance(entries, list) or not entries or \
            not all(isinstance(e, str) for e in entries):
        raise ValueError("allowlist must be a nonempty array of host entries")
    import ipaddress
    parsed = []
    for entry in entries:
        text = entry.strip().lower()
        if not text or any(c in text for c in " \t/*@?"):
            raise ValueError(f"malformed allowlist entry {entry!r}")
        host, port = text, None
        if text.startswith("["):
            # Bracketed IPv6: [::1], [::1]:8443. The only unambiguous
            # port-bearing form for a v6 literal.
            closing = text.find("]")
            if closing < 0:
                raise ValueError(f"unclosed bracket in allowlist entry {entry!r}")
            host = text[1:closing]
            tail = text[closing + 1:]
            if tail:
                if not tail.startswith(":") or not tail[1:].isdigit():
                    raise ValueError(f"malformed bracketed allowlist entry {entry!r}")
                port = int(tail[1:])
                if not 1 <= port <= 65535:
                    raise ValueError(f"allowlist port out of range in {entry!r}")
        elif text.count(":") == 1 and not text.startswith("."):
            maybe_host, maybe_port = text.rsplit(":", 1)
            if maybe_port.isdigit():
                host, port = maybe_host, int(maybe_port)
                if not 1 <= port <= 65535:
                    raise ValueError(f"allowlist port out of range in {entry!r}")
        suffix = host.startswith(".")
        bare = host[1:] if suffix else host
        literal = False
        try:
            ipaddress.ip_address(bare)
            literal = True
        except ValueError:
            labels = bare.split(".")
            if (not bare or len(bare) > 253 or any(
                    not lab or len(lab) > 63
                    or not lab.replace("-", "").isalnum()
                    or lab != lab.strip("-") for lab in labels)
                    or any(ord(c) > 127 for c in bare)):
                raise ValueError(f"malformed allowlist host in {entry!r}")
        parsed.append((host, port, literal))
    return parsed


def allowlist_match(parsed, host, port):
    """The allowlist entry matching host/port, or None.

    Returning the entry rather than a boolean matters: the bridge exempts
    resolved-address filtering for literal-IP entries, and that exemption
    must belong to the entry that actually permitted this request."""
    host = host.rstrip(".").lower()
    for entry in parsed:
        pattern, allowed_port, _literal = entry
        if allowed_port is not None and allowed_port != port:
            continue
        if allowed_port is None and port != 443:
            continue  # bare host entries permit TLS only
        if pattern.startswith("."):
            if host == pattern[1:] or host.endswith(pattern):
                return entry
        elif host == pattern:
            return entry
    return None


def allowlist_permits(parsed, host, port):
    return allowlist_match(parsed, host, port) is not None


def _is_publicly_routable(address):
    import ipaddress
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    # Positive proof of global reachability, not absence of the negative
    # set: CGNAT 100.64.0.0/10 is neither private nor loopback yet is very
    # much internal networking (Tailscale et al), and is_global is exactly
    # the "publicly routable" semantic the hostname-entry defense needs.
    # is_global alone is not sufficient: Python reports multicast as global
    # (even link-local 224.0.0.1), and a CONNECT tunnel to a multicast
    # destination is never a legitimate unicast API endpoint.
    return ip.is_global and not ip.is_multicast


def provider(config, name):
    spec = config[name]
    if not isinstance(spec, dict):
        raise ValueError("provider/benchmark spec must be an object")
    unknown = sorted(set(spec) - _PROVIDER_SPEC_KEYS)
    if unknown:
        raise ValueError(
            "provider/benchmark spec has unknown key(s): " + ", ".join(unknown)
            + "; allowed keys are " + ", ".join(sorted(_PROVIDER_SPEC_KEYS)))
    args = spec["argv"]
    if not isinstance(args, list) or not args or not all(isinstance(a, str) for a in args):
        raise ValueError("provider argv must be a nonempty string array")
    if spec.get("input", "argv") not in ("stdin", "argv"):
        raise ValueError("input must be stdin or argv")
    for kind in _ISOLATION_KEYS:
        if kind in spec:
            _check_isolation_value(kind, spec[kind])
    if "allowlist" in spec:
        parse_allowlist(spec["allowlist"])
    if spec.get("network") == "proxy" and "allowlist" not in spec:
        raise ValueError('network "proxy" requires a nonempty "allowlist" in the same spec')
    return spec


def _stop_bridge(bridge, sock):
    """Terminate one egress bridge and unlink its socket. Covers every exit
    path of execute() — normal, timeout, cancel, log-open failure — because
    the bridge outliving its race is a leaked unrestricted dialer."""
    if bridge is None:
        return
    try:
        bridge.terminate()
        bridge.wait(timeout=3)
    except (OSError, subprocess.TimeoutExpired):
        try:
            bridge.kill()
        except OSError:
            pass
    if sock is not None:
        try:
            os.unlink(sock)
        except OSError:
            pass


def _await_group_empty(group, timeout=5):
    """A SIGKILLed process releases its cwd and file handles during kernel
    teardown, not when killpg returns. The agent's cwd is inside the branch
    mount, so unmounting before the last group member is reaped loses to
    EBUSY and leaks the mount. Zombies still count as existing, so this
    also waits out init reaping orphaned members. Best-effort bounded: an
    unkillable member (uninterruptible kernel sleep) must not hang the
    coordinator, so expiry continues exactly as before."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.killpg(group, 0)
        except (ProcessLookupError, PermissionError):
            return True
        time.sleep(0.02)
    return False


def execute(spec, task, point, folder, label, timeout, isolation=None):
    isolation = isolation or {}
    policy = resolve_isolation(spec, isolation.get("config"),
                               isolation.get("cli"))
    if isolation_enforced(policy):
        ok, detail = probe_isolation(policy["network"], policy["ipc"])
        if not ok:
            # Fail closed: an explicit isolation request that cannot be
            # enforced refuses the run. Never fall back to host networking.
            raise RuntimeError(
                f"{label}: isolation requested (network={policy['network']} "
                f"from {policy['network_source']}, ipc={policy['ipc']} "
                f"from {policy['ipc_source']}) but Linux namespaces are "
                f"unavailable: {detail.get('error', detail)}; refusing to "
                f"run on the host network/IPC (pass --network host / remove "
                f"the isolation keys only to accept unisolated execution)")
    scratch = folder/label
    scratch.mkdir(mode=0o700)
    env = dict(PATH=os.defpath, HOME=str(scratch), TMPDIR=str(scratch),
               LANG="C.UTF-8", WORLDLINE_AGENT=folder.name, BANYAN_AGENT=folder.name)
    for key in spec.get("env", []):
        if key in env or key.startswith(("LD_", "PYTHON")):
            raise ValueError(f"reserved variable {key}")
        env[key] = os.environ[key]
    argv = spec["argv"].copy()
    payload = None
    if spec.get("input") == "stdin":
        payload = task.encode()
    elif task:
        argv.append(task)

    # network "proxy": a bridge process on the host validates and dials,
    # the in-namespace forwarder (started by the isolation helper) is the
    # only way out. The port is fixed because the namespace is fresh and
    # empty; agent and benchmark never share one namespace.
    bridge = None
    if policy["network"] == "proxy":
        entries = spec.get("allowlist")
        if not entries:
            raise ValueError(
                f'{label}: network "proxy" requires a nonempty "allowlist" '
                "in the provider/benchmark spec")
        parse_allowlist(entries)  # validated in provider(); recheck direct specs
        port = "18080" if label == "agent" else "18081"
        sock = Path(tempfile.gettempdir())/f"banyan-egress-{uuid.uuid4().hex}.sock"
        bridge = subprocess.Popen(
            [sys.executable, str(_ISOLATION_HELPER), "--egress-bridge",
             str(sock), json.dumps(entries)],
            env={"PATH": os.defpath, "LANG": "C.UTF-8"},
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        # Fail closed: the agent must never start without a live bridge.
        ready_line = b""
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and b"\n" not in ready_line:
            if bridge.poll() is not None:
                break
            try:
                import selectors as _sel
                with _sel.DefaultSelector() as picker:
                    picker.register(bridge.stdout, _sel.EVENT_READ)
                    if picker.select(0.2):
                        ready_line += bridge.stdout.readline()
            except OSError:
                break
        if ready_line.strip() != b"egress-bridge-ready":
            _stop_bridge(bridge, sock)
            bridge = None
            raise RuntimeError(
                f"{label}: egress bridge did not start; refusing to run the "
                "agent without controlled egress")
        env["WORLDLINE_EGRESS_PORT"] = port
        env["WORLDLINE_EGRESS_SOCK"] = str(sock)
        # Injected after the passthrough loop on purpose: in proxy mode the
        # point is that this proxy is the only egress, so an inherited proxy
        # variable must not win.
        env["HTTP_PROXY"] = f"http://127.0.0.1:{port}"
        env["HTTPS_PROXY"] = f"http://127.0.0.1:{port}"
        env["NO_PROXY"] = "localhost,127.0.0.1"
    start = time.monotonic()
    # Deathwatch channel: the read end travels with the agent; the write
    # end is held exactly as long as this coordinator manages the agent.
    # Any coordinator death — SIGKILL included — closes it, and the
    # watchdog forked inside the sandbox kills the agent's process group.
    try:
        death_r, death_w = os.pipe()
    except OSError:
        _stop_bridge(bridge, sock if bridge is not None else None)
        raise
    env["WORLDLINE_DEATH_FD"] = str(death_r)
    try:
        with (folder/(label+".log")).open("xb") as log:
            try:
                with subprocess.Popen(_sandbox_argv(argv, policy), env=env, cwd=point,
                                      start_new_session=True, stdin=subprocess.PIPE,
                                      stdout=log, stderr=subprocess.STDOUT,
                                      pass_fds=(death_r,)) as child:
                    os.close(death_r)
                    try:
                        deadline = start + timeout
                        while True:
                            if CANCEL.is_set() or (folder.parent/"cancel").exists():
                                raise RuntimeError("race cancelled")
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise RuntimeError(f"{label} exceeded {timeout}s")
                            try:
                                child.communicate(payload, timeout=min(1, remaining))
                                break
                            except subprocess.TimeoutExpired:
                                payload = None
                    finally:
                        try:
                            os.killpg(child.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        _await_group_empty(child.pid)
            finally:
                os.close(death_w)
    finally:
        _stop_bridge(bridge, sock if bridge is not None else None)
    return {"exit":child.returncode, "seconds":round(time.monotonic()-start, 4),
            "isolation":{"network":policy["network"],
                         "network_source":policy["network_source"],
                         "ipc":policy["ipc"], "ipc_source":policy["ipc_source"],
                         "enforced":isolation_enforced(policy)}}


def worker(job):
    folder, record, spec, task, bench, timeout, isolation = job
    def save(status):
        record["status"] = status
        atomic(folder/"result.json", record)
    try:
        save("running")
        with mount(record["branch"]) as point:
            record["run"] = execute(spec, task, point, folder, "agent", timeout, isolation)
            if not record["run"]["exit"] and bench:
                record["benchmark"] = execute(bench, "", point, folder, "benchmark", timeout, isolation)
        record["changes"] = command("diff", record["branch"])
        if not record["run"]["exit"] and not record.get("benchmark", {}).get("exit"):
            # A diff contains sizes, not content hashes. Freeze the actual
            # result so later edits to the live branch cannot change selection.
            record["snapshot"] = "result-" + record["branch"]
            command("snapshot", record["branch"], record["snapshot"])
        save("failed" if record["run"]["exit"] or record.get("benchmark", {}).get("exit") else "ready")
    except Exception as error:
        record["error"] = str(error)
        save("failed")
    return record


def start(directory, state, args):
    if not 1 <= args.agents <= 32 or args.timeout < 1:
        raise ValueError("use 1–32 agents and a positive timeout")
    config = json.loads((HOME/"providers.json").read_text())
    names = args.provider or [config["default"]]
    specs = [provider(config["providers"], n) for n in names]
    bench = provider(config["benchmarks"], args.benchmark) if args.benchmark else None
    cli_isolation = {kind: getattr(args, kind)
                     for kind in _ISOLATION_KEYS
                     if getattr(args, kind, None) is not None}
    config_isolation = config.get("isolation")
    # Validate the top-level isolation block now, before any snapshot or
    # branch is created; a malformed block must not half-start a race.
    resolve_isolation(None, config_isolation, cli_isolation)
    isolation = {"config": config_isolation, "cli": cli_isolation}
    # Probe namespace availability before creating the snapshot, branches,
    # run directories, or mount points. execute() probes again before each
    # child (the cache makes this cheap), but doing it here keeps an
    # unsupported host from leaving half-created race scaffolding behind.
    probe_specs = list(specs) + ([bench] if bench else [])
    combos = set()
    for spec in probe_specs:
        policy = resolve_isolation(spec, config_isolation, cli_isolation)
        if policy["network"] == "proxy" and not spec.get("allowlist"):
            # The allowlist requirement is enforced in execute() against the
            # RESOLVED policy -- proxy can arrive from the CLI or the
            # top-level isolation block even when the spec itself is silent.
            # Catching it here keeps a doomed run from creating its snapshot,
            # branches, and run directories first.
            raise ValueError(
                'resolved network "proxy" requires a nonempty "allowlist" '
                "in the provider/benchmark spec")
        if isolation_enforced(policy):
            combos.add((policy["network"], policy["ipc"]))
    for network, ipc in sorted(combos):
        ok, detail = probe_isolation(network, ipc)
        if not ok:
            raise RuntimeError(
                f"requested race isolation (network={network}, ipc={ipc}) "
                f"cannot be enforced on this host: "
                f"{detail.get('error', detail)}; refusing to start")
    rid = uuid.uuid4().hex[:12]
    runs = directory/"runs"/rid
    runs.mkdir(parents=True)
    jobs = []
    snapshot = "s-" + rid
    command("snapshot", state["drive"], snapshot)
    atomic(directory/"latest.json", dict(id=rid, task=args.task, snapshot=snapshot, agents=args.agents))
    for i in range(args.agents):
        label = f"agent-{i+1}"
        folder = runs/label
        folder.mkdir()
        branch = f"r-{rid}-{i+1}"
        record = dict(agent=label, branch=branch, provider=names[i%len(names)], status="creating")
        atomic(folder/"result.json", record)
        begin = time.monotonic()
        command("restore", snapshot, branch)
        record["fork_seconds"] = round(time.monotonic()-begin, 4)
        jobs.append((folder, record, specs[i%len(specs)], args.task, bench, args.timeout, isolation))
    with ThreadPoolExecutor(max_workers=args.agents) as pool:
        return list(pool.map(worker, jobs))


def main(argv):
    # Internal namespace-helper entries, spawned by execute()/probe_isolation
    # as this same file. Checked before any race-word handling.
    if argv[:1] == ["--isolation-exec"]:
        return _isolation_child_main(argv[1:])
    if argv[:1] == ["--isolation-probe"]:
        return _isolation_probe_main(argv[1:])
    if argv[:1] == ["--egress-bridge"]:
        return _egress_bridge_main(argv[1:])
    if argv[:1] == ["--egress-forward"]:
        return _egress_forward_main(argv[1:])
    os.umask(0o077)
    op = argv[0]
    # `setup` is a reserved race word (like status/cancel/recover) and is
    # handled before load(): providers.json is global, so easy setup must
    # work before `banyan init` and outside any Git checkout.
    if op == "race" and len(argv) > 1 and argv[1] == "setup":
        return setup_main(argv[2:])
    parser = argparse.ArgumentParser(prog=Path(sys.argv[0]).name+" "+op, description=__doc__)
    if op == "race":
        parser.add_argument("task", help="task text, status, cancel, recover or setup")
        parser.add_argument("--agents", type=int, default=2)
        parser.add_argument("--provider", action="append", help="repeat to rotate providers")
        parser.add_argument("--benchmark", help="named benchmark in providers.json")
        parser.add_argument("--timeout", type=int, default=1800)
        parser.add_argument("--network", choices=NETWORK_MODES,
                            help="network isolation: host (default, "
                                 "unrestricted), off (empty network "
                                 "namespace), loopback (loopback only). "
                                 "Explicit off/loopback fail closed when "
                                 "namespaces are unavailable")
        parser.add_argument("--ipc", choices=IPC_MODES,
                            help="SysV IPC isolation: host (default) or "
                                 "private (own IPC namespace)")
    elif op != "compare":
        parser.add_argument("agent")
        parser.add_argument("--run-id", help="require this exact race")
        if op=="commit":
            parser.add_argument("-m", "--message")
    args = parser.parse_args(argv[1:])
    root, directory, state = load()
    if op=="race" and args.task not in ("status", "cancel", "recover"):
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: CANCEL.set())
        with lock(directory):
            results = start(directory, state, args)
        print(json.dumps(results, indent=2))
        if any(r["status"]!="ready" for r in results):
            raise SystemExit(1)
        return
    latest = json.loads((directory/"latest.json").read_text())
    if getattr(args, "run_id", None) is not None and args.run_id != latest["id"]:
        raise RuntimeError("race changed since review")
    runs = directory/"runs"/latest["id"]
    if op=="race" and args.task=="cancel":
        (runs/"cancel").touch(mode=0o600)
        print(json.dumps({"cancel_requested":latest["id"]}))
        return
    if op=="race" and args.task=="recover":
        with lock(directory):
            mounts = command("status", state["drive"])["mounts"]
            for file in runs.glob("agent-*/result.json"):
                row = json.loads(file.read_text())
                if row["status"] in ("creating", "running"):
                    if row["branch"] in mounts:
                        raise RuntimeError("inspect surviving mount before recovery: " + mounts[row["branch"]])
                    row.update(status="failed", error="interrupted before completion")
                    atomic(file, row)
    if op in ("compare","race"):
        print(json.dumps([json.loads(p.read_text()) for p in sorted(runs.glob("agent-*/result.json"))],indent=2))
        return
    if args.agent not in {f"agent-{i+1}" for i in range(latest["agents"])}:
        raise ValueError("unknown agent")
    folder = runs/args.agent
    file = folder/"result.json"
    with lock(directory):
        if json.loads((directory/"latest.json").read_text()) != latest:
            raise RuntimeError("race changed during selection")
        record = json.loads(file.read_text())
        branch = record["branch"]
        if op=="inspect":
            result = dict(record, logs=str(folder))
        elif op=="reject" and record["status"] in ("ready","failed"):
            result = command("destroy", branch, "--confirm")
            record["status"]="rejected"
            atomic(file,record)
        elif op=="accept" and record["status"]=="ready":
            if command("diff",branch)!=record["changes"]:
                raise RuntimeError("branch or base changed after evaluation")
            selected = "selected-" + uuid.uuid4().hex[:16]
            command("restore", record["snapshot"], selected)
            result = command("merge", selected)
            record["selection"] = selected
            record["status"]="accepted"
            atomic(file,record)
        elif op=="commit" and record["status"]=="accepted":
            frozen = "export-" + uuid.uuid4().hex[:16]
            command("restore", record["snapshot"], frozen)
            result = export(root,directory,state,frozen,args.message or latest["task"], ref_name=branch)
            record.update(result,status="committed")
            atomic(file,record)
        else:
            raise RuntimeError(f"cannot {op} a {record['status']} result")
    print(json.dumps(result,indent=2))


if __name__ == "__main__":
    # Direct-script entry exists for the --isolation-exec/--isolation-probe
    # helper subprocesses; normal races enter via scripts/banyan.
    raise SystemExit(main(sys.argv[1:]))
