"""Run command adapters against independent copy-on-write branches."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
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
         config=(".codex",),
         note="Codex file auth/config under ~/.codex is invisible inside the race "
              "sandbox (fresh HOME); an exported OPENAI_API_KEY is the supported path."),
    dict(name="claude", argv=("-p",), input="stdin", env=("ANTHROPIC_API_KEY",),
         config=(".claude",),
         note="Claude file credentials/config under ~/.claude are invisible inside "
              "the race sandbox (fresh HOME); an exported ANTHROPIC_API_KEY is the "
              "supported path."),
    dict(name="opencode", argv=("run",), env=("OPENAI_API_KEY", "ANTHROPIC_API_KEY"),
         config=(".config/opencode",),
         note="OpenCode provider/model config under ~/.config/opencode is invisible "
              "inside the race sandbox (fresh HOME); use a built-in model or a "
              "forwarded API-key env var."),
    dict(name="gemini", argv=("-p",), env=("GEMINI_API_KEY", "GOOGLE_API_KEY"),
         config=(".gemini",),
         note="No approval-mode flag is added; a headless run may still stop for "
              "tool approval depending on version and settings."),
    dict(name="aider", argv=("--message",),
         env=("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY"),
         config=(".aider.conf.yml",),
         note="The default model depends on a forwarded API-key env var; "
              "~/.aider.conf.yml is invisible inside the race sandbox (fresh HOME)."),
)
TEMPLATE_NAMES = tuple(t["name"] for t in PROVIDER_TEMPLATES)
# Mirrors the read/execute grants in wl_sandbox.py. A resolved binary
# outside these prefixes cannot be executed inside the Landlock sandbox.
SANDBOX_READ_PREFIXES = tuple(Path(p) for p in
                              ("/usr", "/bin", "/lib", "/lib64", "/nix/store", "/etc/ssl"))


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
                "export one before `forkweave race` if you rely on it, because "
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


def provider(config, name):
    spec = config[name]
    args = spec["argv"]
    if not isinstance(args, list) or not args or not all(isinstance(a, str) for a in args):
        raise ValueError("provider argv must be a nonempty string array")
    if spec.get("input", "argv") not in ("stdin", "argv"):
        raise ValueError("input must be stdin or argv")
    return spec


def execute(spec, task, point, folder, label, timeout):
    scratch = folder/label
    scratch.mkdir(mode=0o700)
    env = dict(PATH=os.defpath, HOME=str(scratch), TMPDIR=str(scratch),
               LANG="C.UTF-8", WORLDLINE_AGENT=folder.name, FORKWEAVE_AGENT=folder.name)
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
    start = time.monotonic()
    # Deathwatch channel: the read end travels with the agent; the write
    # end is held exactly as long as this coordinator manages the agent.
    # Any coordinator death — SIGKILL included — closes it, and the
    # watchdog forked inside the sandbox kills the agent's process group.
    death_r, death_w = os.pipe()
    env["WORLDLINE_DEATH_FD"] = str(death_r)
    with (folder/(label+".log")).open("xb") as log:
        try:
            with subprocess.Popen([sys.executable, "-I", SANDBOX, *argv], env=env, cwd=point,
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
        finally:
            os.close(death_w)
    return {"exit":child.returncode, "seconds":round(time.monotonic()-start, 4)}


def worker(job):
    folder, record, spec, task, bench, timeout = job
    def save(status):
        record["status"] = status
        atomic(folder/"result.json", record)
    try:
        save("running")
        with mount(record["branch"]) as point:
            record["run"] = execute(spec, task, point, folder, "agent", timeout)
            if not record["run"]["exit"] and bench:
                record["benchmark"] = execute(bench, "", point, folder, "benchmark", timeout)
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
        jobs.append((folder, record, specs[i%len(specs)], args.task, bench, args.timeout))
    with ThreadPoolExecutor(max_workers=args.agents) as pool:
        return list(pool.map(worker, jobs))


def main(argv):
    os.umask(0o077)
    op = argv[0]
    # `setup` is a reserved race word (like status/cancel/recover) and is
    # handled before load(): providers.json is global, so easy setup must
    # work before `forkweave init` and outside any Git checkout.
    if op == "race" and len(argv) > 1 and argv[1] == "setup":
        return setup_main(argv[2:])
    parser = argparse.ArgumentParser(prog=Path(sys.argv[0]).name+" "+op, description=__doc__)
    if op == "race":
        parser.add_argument("task", help="task text, status, cancel, recover or setup")
        parser.add_argument("--agents", type=int, default=2)
        parser.add_argument("--provider", action="append", help="repeat to rotate providers")
        parser.add_argument("--benchmark", help="named benchmark in providers.json")
        parser.add_argument("--timeout", type=int, default=1800)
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
