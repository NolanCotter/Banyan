#!/usr/bin/env python3
"""Banyan offsite backup: incremental SSH replication, retry, status, restore.

Called by ``banyan backup ...``; ``main(argv)`` receives the arguments
after ``backup`` and returns a process exit code. Every command prints one
JSON object to stdout; errors go to stderr. All replication, verification
and restore work is done by the existing ``banyan`` engine commands
(``replicate-ssh``, ``status-ssh``, ``restore-ssh``) which publish immutable,
verified remote generations and coordinate with a live writer through the
volume snapshot lock. This wrapper never opens a volume writable and never
takes the volume writer lock itself.

See docs/BACKUP.md for the full operator contract.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import time

NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
CONFIG_KEYS = {
    "banyan", "remote", "remote_banyan", "key_file", "remote_key_file", "ssh_port",
    "identity_file", "keep_generations", "retries", "retry_delay",
    "retry_max_delay", "timeout", "watch", "require_quiesced",
    "adopt_unidentified_replica", "state_dir",
}
DEFAULTS = {
    "retries": 2,
    "retry_delay": 5.0,
    "retry_max_delay": 300.0,
    "timeout": 0,  # 0 = no per-attempt timeout
    "watch": 0,    # 0 = one-shot
}


class BackupError(RuntimeError):
    """Operator-visible failure; message is printed to stderr."""


def home():
    return Path(os.environ.get("WORLDLINE_HOME", Path.home() / ".local/share/worldline")).resolve()


def banyan_binary(explicit=None):
    """Resolve the engine binary (never the Python CLI of the same name).

    Order: explicit --banyan/config value, $BANYAN_BANYAN (preferred) or
    $WORLDLINE_BANYAN, a sibling ``banyan-engine`` (complete-bundle and
    installed layouts, where sibling ``banyan`` is the Python CLI), the
    repository's ``target/{release,debug}/banyan`` relative to this
    script (source layouts, where the plain name is the engine), then
    ``banyan-engine`` on PATH.
    """
    if explicit:
        return explicit
    env = os.environ.get("BANYAN_BANYAN") or os.environ.get("WORLDLINE_BANYAN")
    if env:
        return env
    here = Path(__file__).resolve().parent
    sibling = here / "banyan-engine"
    if sibling.is_file() and os.access(sibling, os.X_OK):
        return str(sibling)
    for profile in ("release", "debug"):
        candidate = here.parent / "target" / profile / "banyan"
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return shutil.which("banyan-engine") or "banyan-engine"


def validate_name(text):
    if not NAME_RE.fullmatch(text or ""):
        raise BackupError(f"expected a simple drive name, got {text!r}")
    return text


def drive_type(text):
    if not NAME_RE.fullmatch(text or ""):
        raise argparse.ArgumentTypeError(
            "expected a simple name, up to 64 characters")
    return text


def resolve_volume(drive, volume_override=None):
    if volume_override:
        volume = Path(volume_override).resolve()
    else:
        volume = home() / "drives" / drive / "volume"
    if not (volume / "VOLUME").is_file():
        raise BackupError(
            f"no Banyan volume at {volume} (drive {drive!r}); "
            "check the drive name or pass --volume")
    return volume


def validate_remote(remote):
    """Mirror the engine's destination rules; fail fast before any attempt."""
    if not remote or any(c.isspace() or ord(c) < 32 for c in remote):
        raise BackupError(f"invalid replication destination: {remote!r}")
    target, sep, path = remote.partition(":")
    if not sep or not target or "/" in target or target.startswith("-"):
        raise BackupError(
            f"replication destination must be [user@]host:/absolute/path, got {remote!r}")
    path = path.rstrip("/")
    if not path or path == "/" or not path.startswith("/"):
        raise BackupError(
            f"replication destination path must be absolute and non-root, got {remote!r}")
    return remote


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with tmp.open("w") as file:
        json.dump(data, file, indent=2, sort_keys=True)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    os.replace(tmp, path)
    fsync_dir(path.parent)


def read_json(path):
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise BackupError(f"cannot read {path}: {exc}") from exc


def pid_alive(pid):
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, PermissionError, OverflowError, ValueError):
        return False
    except OSError:
        return False
    # Guard against pid reuse: a live worker's cmdline mentions this module.
    try:
        cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return True  # /proc unavailable or raced exit; kill(pid, 0) succeeded
    return b"wl_backup" in cmdline or b"_worker" in cmdline


def run_banyan(banyan, args, timeout=0, key_file=None):
    """Run one read-only engine command; return (exit_code, report, stderr)."""
    argv = [banyan]
    if key_file:
        argv += ["--key-file", key_file]
    argv += args
    try:
        proc = subprocess.run(argv, text=True, capture_output=True,
                              timeout=timeout or None)
    except subprocess.TimeoutExpired as exc:
        tail = (exc.stderr or b"")
        if isinstance(tail, bytes):
            tail = tail.decode("utf-8", "replace")
        raise BackupError(
            f"timed out after {timeout}s running: {' '.join(argv[:2])} ...; "
            "the engine may have left an unpublished remote generation; "
            "the next round publishes a fresh one") from exc
    except OSError as exc:
        raise BackupError(f"cannot execute banyan binary {banyan!r}: {exc}") from exc
    report = None
    if proc.stdout.strip():
        try:
            report = json.loads(proc.stdout)
        except ValueError:
            if proc.returncode == 0:
                raise BackupError(
                    f"banyan returned non-JSON output for {args[0] if args else ''}: "
                    f"{proc.stdout.strip()[:200]!r}")
    return proc.returncode, report, proc.stderr.strip()


def inspect_volume(banyan, volume, key_file=None):
    """Best-effort read-only inspect; None when the engine cannot report."""
    try:
        code, report, _ = run_banyan(banyan, ["inspect", str(volume)], key_file=key_file)
    except BackupError:
        return None
    return report if code == 0 and isinstance(report, dict) else None


def ssh_args(settings):
    args = []
    if settings.get("remote_banyan"):
        args += ["--remote-banyan", settings["remote_banyan"]]
    if settings.get("remote_key_file"):
        args += ["--remote-key-file", settings["remote_key_file"]]
    if settings.get("ssh_port"):
        args += ["--ssh-port", str(settings["ssh_port"])]
    if settings.get("identity_file"):
        args += ["--identity-file", settings["identity_file"]]
    return args


class JobState:
    """Atomic JSON state record for one drive's replication job."""

    def __init__(self, state_dir, drive, settings):
        self.dir = Path(state_dir)
        self.path = self.dir / "state.json"
        self.log_path = self.dir / "job.log"
        self.spec_path = self.dir / "job-spec.json"
        self.data = {
            "version": 1,
            "drive": drive,
            "volume": settings.get("volume"),
            "remote": settings.get("remote"),
            "status": "running",
            "pid": os.getpid(),
            "started_at": time.time(),
            "updated_at": time.time(),
            "attempts": [],
            "rounds": 0,
            "last_report": None,
            "last_error": None,
            "config": {k: settings[k] for k in sorted(settings)
                       if k not in ("attempts",)},
        }

    def save(self, status=None):
        if status:
            self.data["status"] = status
        self.data["updated_at"] = time.time()
        self.data["pid"] = os.getpid()
        atomic_write_json(self.path, self.data)

    def record_attempt(self, attempt):
        self.data["attempts"].append(attempt)
        if attempt.get("report") is not None:
            self.data["last_report"] = attempt["report"]
        self.data["last_error"] = attempt.get("error")
        self.save()

    @classmethod
    def load(cls, state_dir):
        data = read_json(Path(state_dir) / "state.json")
        return data


def state_dir_for(drive, explicit=None):
    if explicit:
        return Path(explicit).expanduser().resolve()
    return home() / "backup-state" / drive


def load_config(explicit):
    path = None
    if explicit:
        path = Path(explicit).expanduser()
    else:
        env = os.environ.get("WORLDLINE_BACKUP_CONFIG")
        candidate = Path(env).expanduser() if env else home() / "backup-config.json"
        if candidate.is_file():
            path = candidate
    if path is None:
        return {}
    data = read_json(path)
    if not isinstance(data, dict):
        raise BackupError(f"backup config {path} must be a JSON object")
    unknown = sorted(set(data) - CONFIG_KEYS - {"to"})
    if unknown:
        raise BackupError(f"unknown backup config key(s) {unknown} in {path}")
    if "to" in data:
        data.setdefault("remote", data.pop("to"))
    return data


def merge_settings(config, args):
    settings = dict(DEFAULTS)
    settings.update({k: v for k, v in config.items() if v is not None})
    for key in ("remote", "remote_banyan", "key_file", "remote_key_file",
                "ssh_port", "identity_file", "keep_generations", "state_dir",
                "banyan"):
        value = getattr(args, key, None)
        if value is not None:
            settings[key] = value
    for key, attr in (("retries", "retries"), ("retry_delay", "retry_delay"),
                      ("retry_max_delay", "retry_max_delay"),
                      ("timeout", "timeout"), ("watch", "watch")):
        value = getattr(args, attr, None)
        if value is not None:
            settings[key] = value
    if getattr(args, "require_quiesced", False):
        settings["require_quiesced"] = True
    if getattr(args, "adopt_unidentified_replica", False):
        settings["adopt_unidentified_replica"] = True
    settings["banyan"] = banyan_binary(settings.get("banyan"))
    return settings


def validate_settings(settings, need_remote=True, need_volume_check=True):
    if need_remote:
        validate_remote(settings.get("remote"))
    if bool(settings.get("key_file")) != bool(settings.get("remote_key_file")):
        # The engine requires both or neither; fail before any attempt.
        if settings.get("key_file") or settings.get("remote_key_file"):
            raise BackupError(
                "external-key replication requires both --key-file (local) "
                "and --remote-key-file (remote); internal-key requires neither")
    keep = settings.get("keep_generations")
    if keep is not None and int(keep) < 1:
        raise BackupError("--keep-generations must be at least 1")
    if int(settings.get("retries", 0)) < 0:
        raise BackupError("--retries must be at least 0")
    if float(settings.get("retry_delay", 0)) < 0 or float(settings.get("retry_max_delay", 0)) < 0:
        raise BackupError("retry delays must be at least 0")
    if int(settings.get("watch", 0)) < 0:
        raise BackupError("--watch must be at least 0")
    if need_volume_check and settings.get("volume"):
        if not (Path(settings["volume"]) / "VOLUME").is_file():
            raise BackupError(f"no Banyan volume at {settings['volume']}")


def replicate_once(settings, volume):
    """One engine round. Returns (ok, report, error). Never opens writable."""
    args = ["replicate-ssh", str(volume), settings["remote"]] + ssh_args(settings)
    if settings.get("keep_generations"):
        args += ["--keep-generations", str(settings["keep_generations"])]
    if settings.get("adopt_unidentified_replica"):
        args.append("--adopt-unidentified-replica")
    code, report, stderr = run_banyan(settings["banyan"], args,
                                   timeout=settings.get("timeout", 0),
                                   key_file=settings.get("key_file"))
    if code != 0:
        return False, report if isinstance(report, dict) else None, \
            stderr or f"replicate-ssh exited {code}"
    if not isinstance(report, dict):
        return False, None, "replicate-ssh returned no JSON report"
    if not report.get("healthy") or report.get("bad_chunks", 1) != 0:
        return False, report, \
            f"unhealthy report: healthy={report.get('healthy')} bad_chunks={report.get('bad_chunks')}"
    if report.get("destination_last_tx") != report.get("source_last_tx"):
        return False, report, (
            f"replica lagging after round: source_last_tx={report.get('source_last_tx')} "
            f"destination_last_tx={report.get('destination_last_tx')}")
    return True, report, None


def run_with_retries(settings, volume, state):
    """Replicate with bounded exponential-backoff retries. Returns exit code."""
    retries = int(settings.get("retries", 0))
    base = float(settings.get("retry_delay", 5.0))
    cap = float(settings.get("retry_max_delay", 300.0))
    for attempt in range(1, retries + 2):
        started = time.time()
        record = {"n": attempt, "started_at": started}
        try:
            writer_locked = None
            info = inspect_volume(settings["banyan"], volume, settings.get("key_file"))
            if info is not None:
                writer_locked = info.get("writer_locked")
                record["writer_locked"] = writer_locked
                record["source_last_tx_seen"] = info.get("last_tx")
            if settings.get("require_quiesced") and writer_locked is not False:
                raise BackupError(
                    "source writer is live (writer.lock held); --require-quiesced "
                    "refuses to replicate. Stop the drive with `banyan stop` "
                    "or omit --require-quiesced (the engine coordinates live "
                    "writers through snapshot.lock).")
            ok, report, error = replicate_once(settings, volume)
        except BackupError as exc:
            ok, report, error = False, None, str(exc)
        record["finished_at"] = time.time()
        record["report"] = report
        if ok:
            record["healthy"] = True
            state.record_attempt(record)
            return 0
        record["healthy"] = False
        record["error"] = error
        record["stderr_tail"] = (error or "")[-2000:]
        state.record_attempt(record)
        if attempt <= retries:
            delay = min(cap, base * (2 ** (attempt - 1))) if base else 0.0
            state.save("retrying")
            if delay:
                time.sleep(delay)
    return 1


def execute_run(settings, volume, state):
    watch = int(settings.get("watch", 0))
    while True:
        state.data["rounds"] = state.data.get("rounds", 0) + 1
        state.save("running")
        code = run_with_retries(settings, volume, state)
        if code == 0:
            state.save("succeeded")
        else:
            state.save("failed")
        if not watch:
            return code
        if code != 0 and state.data.get("last_error"):
            print(f"{Path(sys.argv[0]).name} backup: round failed ({state.data['last_error']}); "
                  f"watch continues", file=sys.stderr)
        time.sleep(watch)


def start_background(settings, drive, volume, lock_fd):
    sdir = state_dir_for(drive, settings.get("state_dir"))
    existing = JobState.load(sdir)
    if existing and existing.get("status") in ("running", "retrying") \
            and pid_alive(existing.get("pid")):
        raise BackupError(
            f"a backup job for drive {drive!r} is already running "
            f"(pid {existing.get('pid')}); check `banyan backup status {drive}`")
    sdir.mkdir(parents=True, exist_ok=True)
    spec_state_dir = str(sdir)
    spec = dict(settings)
    spec.update({"drive": drive, "volume": str(volume),
                 "state_dir": spec_state_dir, "_background": True})
    atomic_write_json(sdir / "job-spec.json", spec)
    state = JobState(spec_state_dir, drive, spec)
    state.save("running")
    log = open(state.log_path, "ab")
    try:
        proc = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "_worker",
             str(state.spec_path)],
            stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            start_new_session=True, close_fds=True, pass_fds=(lock_fd,))
    except OSError as exc:
        state.data["last_error"] = f"cannot start background worker: {exc}"
        state.save("failed")
        raise BackupError(state.data["last_error"]) from exc
    finally:
        log.close()
    return {
        "background": True,
        "pid": proc.pid,
        "drive": drive,
        "remote": settings.get("remote"),
        "state_file": str(state.path),
        "log_file": str(state.log_path),
        "status": "running",
    }


def do_run(args):
    config = {} if getattr(args, "no_config", False) else load_config(args.config)
    settings = merge_settings(config, args)
    drive = args.drive
    volume = resolve_volume(drive, getattr(args, "volume", None))
    settings["volume"] = str(volume)
    validate_settings(settings)
    # Reserve before touching the job spec. A detached worker inherits the
    # same open description, closing the gap between spawn and PID recording.
    directory = state_dir_for(drive, settings.get("state_dir"))
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (directory/"run.lock").open("a") as guard:
        try:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BackupError(f"a backup job for drive {drive!r} is already running") from None
        return run_locked(args, settings, drive, volume, guard.fileno())


def run_locked(args, settings, drive, volume, lock_fd):
    if args.background:
        result = start_background(settings, drive, volume, lock_fd)
        print(json.dumps(result, indent=2))
        return 0
    state = JobState(state_dir_for(drive, settings.get("state_dir")), drive, settings)
    code = execute_run(settings, volume, state)
    print(json.dumps({
        "background": False,
        "drive": drive,
        "remote": settings.get("remote"),
        "status": state.data["status"],
        "rounds": state.data.get("rounds", 0),
        "attempts": len(state.data["attempts"]),
        "state_file": str(state.path),
        "last_report": state.data.get("last_report"),
        "last_error": state.data.get("last_error"),
    }, indent=2))
    return code


def do_status(args):
    config = load_config(args.config)
    settings = merge_settings(config, args)
    drive = args.drive
    volume = resolve_volume(drive, getattr(args, "volume", None))
    settings["volume"] = str(volume)
    validate_settings(settings)
    sdir = state_dir_for(drive, settings.get("state_dir"))
    local = JobState.load(sdir)
    result = {
        "drive": drive,
        "volume": str(volume),
        "remote": settings.get("remote"),
        "job_alive": bool(local and pid_alive(local.get("pid"))),
        "local_state": local,
        "replica": None,
    }
    info = inspect_volume(settings["banyan"], volume, settings.get("key_file"))
    result["source"] = info
    if args.no_live:
        if local is None:
            raise BackupError(f"no recorded backup job for drive {drive!r} "
                              f"under {sdir}; run `banyan backup run {drive}` first")
        result["healthy"] = local.get("status") == "succeeded"
        print(json.dumps(result, indent=2))
        return 0 if result["healthy"] else 1
    code, report, stderr = run_banyan(
        settings["banyan"],
        ["status-ssh", str(volume), settings["remote"]] + ssh_args(settings),
        timeout=settings.get("timeout", 0), key_file=settings.get("key_file"))
    result["replica"] = report
    if code != 0 or not isinstance(report, dict):
        result["healthy"] = False
        result["error"] = stderr or f"status-ssh exited {code}"
        print(json.dumps(result, indent=2))
        return 1
    result["healthy"] = bool(
        report.get("healthy")
        and not report.get("published_generation_mutated")
        and not report.get("same_height_state_divergent")
        and report.get("writer_locked") is False)
    result["lag_transactions"] = report.get("lag_transactions")
    result["state_matches_source"] = report.get("state_matches_source")
    for key in ("published_generation_mutated", "same_height_state_divergent",
                "bad_chunks"):
        result[key] = report.get(key)
    print(json.dumps(result, indent=2))
    return 0 if result["healthy"] else 1


def do_restore(args):
    config = load_config(args.config)
    settings = merge_settings(config, args)
    drive = args.drive
    fresh = Path(args.fresh).expanduser()
    if fresh.exists() or fresh.is_symlink():
        raise BackupError(f"restore destination already exists: {fresh}; "
                          "restore only into a fresh path")
    volume = None
    if not getattr(args, "volume", None):
        candidate = home() / "drives" / drive / "volume"
        volume = candidate if (candidate / "VOLUME").is_file() else None
    else:
        volume = resolve_volume(drive, args.volume)
    settings["volume"] = str(volume) if volume else None
    validate_settings(settings, need_remote=True, need_volume_check=False)
    if paths_overlap(fresh, volume):
        raise BackupError("restore destination overlaps the source volume")
    fresh.parent.mkdir(parents=True, exist_ok=True)
    if fresh.exists() or fresh.is_symlink():
        raise BackupError(f"restore destination appeared during setup: {fresh}")
    retries = int(settings.get("retries", 0))
    base = float(settings.get("retry_delay", 5.0))
    cap = float(settings.get("retry_max_delay", 300.0))
    last_error = None
    for attempt in range(1, retries + 2):
        if fresh.exists() or fresh.is_symlink():
            raise BackupError(
                f"restore destination appeared before attempt {attempt}: {fresh}; "
                "inspect it before retrying (nothing was overwritten)")
        try:
            code, report, stderr = run_banyan(
                settings["banyan"],
                ["restore-ssh", settings["remote"], str(fresh)] + ssh_args(settings),
                timeout=settings.get("timeout", 0),
                key_file=settings.get("key_file"))
        except BackupError as exc:
            code, report, stderr = 1, None, str(exc)
        if code == 0 and isinstance(report, dict) and report.get("healthy") \
                and report.get("bad_chunks", 1) == 0:
            return finish_restore(settings, drive, volume, fresh, report)
        last_error = stderr or f"restore-ssh exited {code}"
        if fresh.exists() or fresh.is_symlink():
            raise BackupError(
                f"restore failed ({last_error}) and {fresh} now exists; "
                "preserved untouched for inspection, not retried or removed")
        if attempt <= retries:
            delay = min(cap, base * (2 ** (attempt - 1))) if base else 0.0
            if delay:
                time.sleep(delay)
    raise BackupError(f"restore failed after {retries + 1} attempt(s): {last_error}")


def paths_overlap(fresh, volume):
    if not volume:
        return False
    try:
        fresh_abs = fresh.resolve()
        volume_abs = Path(volume).resolve()
    except OSError:
        return False
    return fresh_abs == volume_abs or fresh_abs in volume_abs.parents \
        or volume_abs in fresh_abs.parents


def finish_restore(settings, drive, volume, fresh, report):
    banyan = settings["banyan"]
    key = settings.get("key_file")
    checks = {}
    ok = True
    for name in ("doctor", "verify"):
        try:
            code, _, stderr = run_banyan(banyan, [name, str(fresh)], key_file=key)
            checks[name] = code == 0
            if code != 0:
                ok = False
                checks[name + "_error"] = stderr
        except BackupError as exc:
            checks[name] = False
            checks[name + "_error"] = str(exc)
            ok = False
    info = inspect_volume(banyan, fresh, key)
    checks["inspect"] = info
    if info is None:
        ok = False
    else:
        if info.get("last_tx") != report.get("last_tx"):
            ok = False
            checks["inspect_error"] = (
                f"restored last_tx {info.get('last_tx')} != "
                f"restore report {report.get('last_tx')}")
        if info.get("state_digest") != report.get("state_digest"):
            ok = False
            checks["inspect_error"] = (
                f"restored state_digest {info.get('state_digest')} != "
                f"restore report {report.get('state_digest')}")
    if volume:
        source_info = inspect_volume(banyan, volume, key)
        if source_info and report.get("volume_identity") \
                and source_info.get("volume_identity") \
                != report.get("volume_identity"):
            ok = False
            checks["identity_error"] = (
                "replica volume identity does not match drive "
                f"{drive!r} source; refusing to call this a verified restore "
                "of that drive")
    result = {
        "drive": drive,
        "restored_to": str(fresh),
        "remote": settings.get("remote"),
        "healthy": bool(ok and report.get("healthy")),
        "last_tx": report.get("last_tx"),
        "state_digest": report.get("state_digest"),
        "volume_identity": report.get("volume_identity"),
        "verified_chunks": report.get("verified_chunks"),
        "bad_chunks": report.get("bad_chunks"),
        "checks": checks,
    }
    print(json.dumps(result, indent=2))
    if not result["healthy"]:
        print(f"{Path(sys.argv[0]).name} backup: restore published to {fresh} but post-restore "
              "verification failed; the directory is preserved for inspection "
              "and must not be promoted yet", file=sys.stderr)
        return 1
    return 0


def run_worker(spec_path):
    spec = read_json(Path(spec_path))
    if not isinstance(spec, dict):
        print("banyan backup worker: invalid job spec", file=sys.stderr)
        return 2
    drive = spec.get("drive")
    volume = Path(spec.get("volume") or "")
    state = JobState(spec.get("state_dir"), drive, spec)
    # Preserve attempts recorded by the spawning parent (it saved once).
    try:
        code = execute_run(spec, volume, state)
    except Exception as exc:  # worker must always leave a terminal state
        state.data["last_error"] = f"{type(exc).__name__}: {exc}"
        state.save("failed")
        print(f"banyan backup worker: {exc}", file=sys.stderr)
        return 1
    return code


def assess_promotion(report, report_ok, old_primary_fenced):
    """Pure verdict for `promote-plan` from a live status-ssh report.

    Promotion itself is never performed here (no automatic election):
    the plan is `ready` only when the published replica is healthy and
    the operator has explicitly confirmed the old primary is fenced.
    """
    blockers = []
    if not report_ok or not isinstance(report, dict):
        blockers.append("live status-ssh report unavailable or failed")
        report = {}
    else:
        if not report.get("healthy"):
            blockers.append("published replica is not healthy")
        if report.get("published_generation_mutated"):
            blockers.append("published generation mutated after publication")
        if report.get("same_height_state_divergent"):
            blockers.append("replica diverges from source at the same height")
        if report.get("writer_locked") is not False:
            blockers.append(
                "published generation reports a live writer "
                "(writer_locked is not False); fence the old primary first")
        if report.get("bad_chunks", 1) != 0:
            blockers.append(f"replica has bad chunks: {report.get('bad_chunks')}")
        if report.get("lag_transactions") is None:
            blockers.append("replica lag is unknown; recovery point cannot be accepted")
    if not old_primary_fenced:
        blockers.append(
            "old primary is not confirmed fenced (--old-primary-fenced "
            "not given); promotion would risk two writers (see "
            "docs/OPERATIONS.md incident triage)")
    return blockers


def do_promote_plan(args):
    """Print a promotion checklist; never promote or fence anything."""
    config = load_config(args.config)
    settings = merge_settings(config, args)
    drive = args.drive
    volume = resolve_volume(drive, getattr(args, "volume", None))
    settings["volume"] = str(volume)
    validate_settings(settings)
    code, report, stderr = run_banyan(
        settings["banyan"],
        ["status-ssh", str(volume), settings["remote"]] + ssh_args(settings),
        timeout=settings.get("timeout", 0), key_file=settings.get("key_file"))
    report_ok = code == 0 and isinstance(report, dict)
    blockers = assess_promotion(report, report_ok,
                                getattr(args, "old_primary_fenced", False))
    replica = report if isinstance(report, dict) else {}
    steps = [
        {"n": 1, "action": "Stop writers on the old primary and fence it "
                           "(unmount/stop the drive; for sync-SSH sets use "
                           "failover-ssh fencing). Confirm no process holds "
                           "its writer lock, then re-run this plan with "
                           "--old-primary-fenced."},
        {"n": 2, "action": "Accept the recovery point explicitly: record "
                           "lag_transactions / last_tx below as the data-loss "
                           "bound you are accepting (async replica)."},
        {"n": 3, "action": "Restore the published generation to a fresh path",
         "command": f"banyan backup restore {drive} <fresh-path> "
                    f"--remote {settings.get('remote')}"},
        {"n": 4, "action": "Verify the restored copy (doctor/verify/inspect "
                           "run by restore) and run application-level checks "
                           "against it before any writer points at it."},
        {"n": 5, "action": "Point writers at the restored copy only after "
                           "steps 1-4. Keep the old primary fenced; reseed "
                           "it from the promoted copy later, never revive "
                           "it in place by deleting coordination files."},
    ]
    result = {
        "drive": drive,
        "volume": str(volume),
        "remote": settings.get("remote"),
        "promoted": False,
        "ready": not blockers,
        "blockers": blockers,
        "recovery_point": {
            "source_last_tx": replica.get("source_last_tx"),
            "replica_last_tx": replica.get("replica_last_tx"),
            "lag_transactions": replica.get("lag_transactions"),
            "state_matches_source": replica.get("state_matches_source"),
        },
        "replica": replica if report_ok else None,
        "status_error": None if report_ok else (stderr or f"status-ssh exited {code}"),
        "steps": steps,
    }
    print(json.dumps(result, indent=2))
    return 0 if result["ready"] else 1


def render_systemd_units(drive, settings, on_calendar):
    """Pure systemd service+timer text for scheduled one-shot backups."""
    validate_name(drive)
    if not on_calendar or not re.fullmatch(r"[A-Za-z0-9:.*,\- ]+", on_calendar):
        raise BackupError(f"invalid --on-calendar value: {on_calendar!r}")
    argv = [sys.executable, str(Path(__file__).resolve()), "run", drive,
            "--no-config"]
    if settings.get("remote"):
        argv += ["--remote", str(settings["remote"])]
    if settings.get("banyan"):
        argv += ["--banyan", str(settings["banyan"])]
    if settings.get("volume"):
        argv += ["--volume", str(settings["volume"])]
    if settings.get("remote_banyan"):
        argv += ["--remote-banyan", str(settings["remote_banyan"])]
    if settings.get("key_file"):
        argv += ["--key-file", str(settings["key_file"])]
    if settings.get("remote_key_file"):
        argv += ["--remote-key-file", str(settings["remote_key_file"])]
    if settings.get("ssh_port"):
        argv += ["--ssh-port", str(settings["ssh_port"])]
    if settings.get("identity_file"):
        argv += ["--identity-file", str(settings["identity_file"])]
    if settings.get("keep_generations"):
        argv += ["--keep-generations", str(settings["keep_generations"])]
    if settings.get("adopt_unidentified_replica"):
        argv.append("--adopt-unidentified-replica")
    if settings.get("require_quiesced"):
        argv.append("--require-quiesced")
    if settings.get("state_dir"):
        argv += ["--state-dir", str(settings["state_dir"])]
    # Pin every behavior-affecting setting into the rendered unit. In
    # particular, force watch=0: the timer owns recurrence, and without this
    # a later/default config file could turn the oneshot service into a
    # long-running watcher. This intentionally pins the settings as rendered;
    # regenerate the unit after changing the backup config.
    argv += ["--timeout", str(int(settings.get("timeout", 0) or 0)),
             "--retries", str(int(settings.get("retries", 2))),
             "--retry-delay", str(float(settings.get("retry_delay", 5.0))),
             "--retry-max-delay", str(float(settings.get("retry_max_delay", 300.0))),
             "--watch", "0"]
    exec_start = shlex.join(argv).replace("%", "%%")
    service = (
        "[Unit]\n"
        f"Description=Banyan offsite backup replication for drive {drive}\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n\n"
        "[Service]\n"
        "Type=oneshot\n"
        # Empty fault variables are inert because injection compares exact
        # non-empty point names. Pin the SSH helper rather than inheriting a
        # test shim from the user-manager environment.
        "Environment=BANYAN_VOLUME_FAULT=\n"
        "Environment=BANYAN_VOLUME_FAULT_N=\n"
        "Environment=BANYAN_ERASURE_FAULT=\n"
        "Environment=BANYAN_ERASURE_FAULT_SLEEP_MS=\n"
        "Environment=BANYAN_ERASURE_SCAN_FAULT=\n"
        "Environment=BANYAN_SYNC_FAULT=\n"
        "Environment=BANYAN_SYNC_FAULT_N=\n"
        "Environment=BANYAN_SSH_BINARY=ssh\n"
        f"ExecStart={exec_start}\n"
    )
    timer = (
        "[Unit]\n"
        f"Description=Periodic Banyan backup for drive {drive}\n\n"
        "[Timer]\n"
        f"OnCalendar={on_calendar}\n"
        "Persistent=true\n"
        f"Unit=banyan-backup-{drive}.service\n\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )
    return service, timer


def do_timer_plan(args):
    """Print (and optionally write) systemd units; never installs them."""
    config = load_config(args.config)
    settings = merge_settings(config, args)
    # A unit runs later under systemd's environment, not necessarily the
    # operator's shell. Resolve and pin the concrete volume and state dir now;
    # otherwise BANYAN_HOME differences could silently back up (or record)
    # a different drive. resolve_volume also fails early for a mistyped path.
    volume = resolve_volume(args.drive, getattr(args, "volume", None))
    settings["volume"] = str(volume)
    settings["state_dir"] = str(state_dir_for(args.drive, settings.get("state_dir")))
    validate_settings(settings, need_remote=True, need_volume_check=False)
    on_calendar = getattr(args, "on_calendar", "hourly") or "hourly"
    service, timer = render_systemd_units(args.drive, settings, on_calendar)
    result = {
        "drive": args.drive,
        "on_calendar": on_calendar,
        "service_name": f"banyan-backup-{args.drive}.service",
        "timer_name": f"banyan-backup-{args.drive}.timer",
        "service": service,
        "timer": timer,
        "written": [],
        "install_instructions": [
            "systemctl --user link <output-dir>/banyan-backup-" + args.drive + ".service <output-dir>/banyan-backup-" + args.drive + ".timer  # or copy into ~/.config/systemd/user/",
            "systemctl --user daemon-reload",
            "systemctl --user enable --now banyan-backup-" + args.drive + ".timer",
            "systemctl --user list-timers banyan-backup-" + args.drive + ".timer",
        ],
    }
    output_dir = getattr(args, "output_dir", None)
    if output_dir:
        out = Path(output_dir).expanduser()
        out.mkdir(parents=True, exist_ok=True)
        targets = [out / result["service_name"], out / result["timer_name"]]
        for target in targets:
            if target.exists() or target.is_symlink():
                raise BackupError(f"refusing to overwrite existing unit file: {target}")
        for target, content in zip(targets, (service, timer)):
            target.write_text(content)
            result["written"].append(str(target))
    print(json.dumps(result, indent=2))
    return 0


def add_common(parser):
    parser.add_argument("--remote", "--to", dest="remote",
                        help="[user@]host:/absolute/replica/path")
    parser.add_argument("--config", help="JSON backup config file")
    parser.add_argument("--banyan", help="local banyan engine binary (default: $BANYAN_BANYAN/$WORLDLINE_BANYAN, sibling banyan-engine, repo target/release|debug/banyan, PATH banyan-engine)")
    parser.add_argument("--volume", help="volume path override (default: drives/<drive>/volume)")
    parser.add_argument("--remote-banyan", help="banyan path/command on the remote host")
    parser.add_argument("--key-file", help="local external volume key file")
    parser.add_argument("--remote-key-file", help="external volume key file on the remote host")
    parser.add_argument("--ssh-port", type=int, help="SSH port")
    parser.add_argument("--identity-file", help="SSH identity file on this host")
    parser.add_argument("--state-dir", help="job state directory")
    parser.add_argument("--retries", type=int, help="additional attempts after the first")
    parser.add_argument("--retry-delay", type=float, help="first retry delay in seconds")
    parser.add_argument("--retry-max-delay", type=float, help="retry delay cap in seconds")
    parser.add_argument("--timeout", type=int,
                        help="per-attempt timeout in seconds (0 = none)")


def build_parser():
    parser = argparse.ArgumentParser(
        prog=Path(sys.argv[0]).name+" backup",
        description="Incremental offsite replication of a Banyan drive "
                    "over SSH (see docs/BACKUP.md).")
    sub = parser.add_subparsers(dest="op")

    run = sub.add_parser("run", help="replicate now (default when omitted)")
    run.add_argument("drive", type=drive_type)
    add_common(run)
    run.add_argument("--no-config", action="store_true",
                     help="ignore backup config files and use only explicit flags")
    run.add_argument("--background", "-b", action="store_true",
                     help="detach and return immediately; progress in the state file")
    run.add_argument("--watch", type=int,
                     help="repeat successful rounds every N seconds until stopped")
    run.add_argument("--keep-generations", type=int,
                     help="retain only the newest N remote generations")
    run.add_argument("--require-quiesced", action="store_true",
                     help="refuse (and retry) while the source writer lock is held")
    run.add_argument("--adopt-unidentified-replica", action="store_true",
                     help="bind to a legacy remote generation with no volume.id "
                          "(only after verifying it belongs to this drive)")

    status = sub.add_parser("status", help="report replica health/lag plus local job state")
    status.add_argument("drive", type=drive_type)
    add_common(status)
    status.add_argument("--no-live", action="store_true",
                        help="report only the recorded local job state (no SSH)")

    restore = sub.add_parser("restore", help="restore the published replica to a fresh path")
    restore.add_argument("drive", type=drive_type)
    restore.add_argument("fresh", help="fresh destination path (must not exist)")
    add_common(restore)

    promote = sub.add_parser(
        "promote-plan",
        help="print a promotion checklist and tested verdict; never promotes")
    promote.add_argument("drive", type=drive_type)
    add_common(promote)
    promote.add_argument("--old-primary-fenced", action="store_true",
                         help="operator confirms the old primary's writers "
                              "are stopped and the copy is fenced")

    timer = sub.add_parser(
        "timer-plan",
        help="print systemd service/timer units for scheduled backups; "
             "never installs them")
    timer.add_argument("drive", type=drive_type)
    add_common(timer)
    timer.add_argument("--on-calendar", default="hourly",
                       help="systemd OnCalendar value (default: hourly)")
    timer.add_argument("--output-dir",
                       help="also write the unit files here (refuses overwrite)")
    return parser


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ["_worker"]:
        if len(argv) != 2:
            print("usage: wl_backup.py _worker SPEC", file=sys.stderr)
            return 2
        return run_worker(argv[1])
    # Bare form: `banyan backup <drive> --remote ...` means `run`.
    if argv and argv[0] not in ("run", "replicate", "status", "restore",
                                "promote-plan", "timer-plan", "-h", "--help"):
        argv = ["run"] + argv
    elif argv[:1] in (["replicate"],):
        argv[0] = "run"
    parser = build_parser()
    try:
        with contextlib.redirect_stderr(sys.stderr):
            args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code or 0)
    if not getattr(args, "op", None):
        parser.print_help(sys.stderr)
        return 2
    try:
        if args.op == "run":
            return do_run(args)
        if args.op == "status":
            return do_status(args)
        if args.op == "restore":
            return do_restore(args)
        if args.op == "promote-plan":
            return do_promote_plan(args)
        if args.op == "timer-plan":
            return do_timer_plan(args)
        parser.print_help(sys.stderr)
        return 2
    except BackupError as exc:
        print(f"{Path(sys.argv[0]).name} backup: {exc}", file=sys.stderr)
        return 1
    except BrokenPipeError:
        return 1


if __name__ == "__main__":
    sys.exit(main())
