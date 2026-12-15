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
import uuid
from wl_project import HOME, atomic, command, export, load, lock, mount

CANCEL = threading.Event()
SANDBOX = Path(__file__).with_name("wl_sandbox.py")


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
    parser = argparse.ArgumentParser(prog=Path(sys.argv[0]).name+" "+op, description=__doc__)
    if op == "race":
        parser.add_argument("task", help="task text, status, cancel or recover")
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
