#!/usr/bin/env python3
"""Deployment restore drill runner (template + executor + evidence).

    # inspect / dry-run (default; touches nothing):
    restore_drill.py --spec SPEC.json
    restore_drill.py --spec SPEC.json --evidence-out EVIDENCE.json
    # live drill into the spec's own fresh destination:
    BANYAN_RESTORE_DRILL_OK=1 restore_drill.py --spec SPEC.json \
        --i-know-this-writes --evidence-out EVIDENCE.json

A spec (see ``restore_drill_template.json``) names ONE deployment
restore: a local backup directory or an SSH replica, the fresh
destination, key custody, the target storage label, optional expected
``last_tx``/``state_digest``/``volume_identity``, and optional
application-level check commands. The runner:

1. Refuses (blocked, exit 3) unless the destination does not exist,
   does not overlap the source, the binary is executable, and — for
   external-key specs — the key file exists (its contents are never
   read or copied into evidence).
2. Restores into a staging sibling (``cp -a`` + ``sync -f`` for local
   sources, ``banyan restore-ssh`` for remote sources), then runs
   ``banyan doctor``/``verify``/``inspect`` and compares the expected
   fields when the spec provides them.
3. Runs the operator's application checks against the *staging* copy
   (``{RESTORED}`` in each check token is replaced with the staging
   path). Only after every check passes is staging renamed to the
   destination and the parent directory synced. A failed drill leaves
   staging in place for inspection and never publishes.

Timing (staging start -> published) is recorded as ``restore_seconds``
(RTO evidence for this run only — one run qualifies nothing by itself).

This replaces nothing in ``scripts/backup_restore_smoke.sh``: that
script proves the *synthetic* path; this runner proves a *named
deployment's* path when an operator supplies real spec values. Exit
codes: 0 pass/dry-run, 1 fail, 2 usage/refusal, 3 blocked.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify_common import (  # noqa: E402
    EXIT_BLOCKED, EXIT_FAIL, EXIT_OK, EXIT_REFUSED, add_common_live_args,
    base_record, check_tool, emit, file_probe_version, finish,
    live_gate_reasons, prereq, run_cmd, sha256_file, tail,
)

REQUIRED_SPEC_KEYS = ("banyan", "destination", "target_storage_label")


def load_spec(path):
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read spec {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"spec {path} must be a JSON object")
    return data


def paths_overlap(left, right):
    if not right:
        return False
    try:
        a = Path(left).resolve()
        b = Path(right).resolve()
    except OSError:
        return False
    return a == b or a in b.parents or b in a.parents


def valid_remote_spec(remote):
    """Mirror the engine's [user@]host:/absolute/non-root-path contract."""
    if not remote or any(c.isspace() or ord(c) < 32 for c in str(remote)):
        return False
    target, sep, path = str(remote).partition(":")
    if not sep or not target or "/" in target or target.startswith("-"):
        return False
    path = path.rstrip("/")
    return bool(path and path != "/" and path.startswith("/"))


def validate_spec(spec, path_exists=None):
    """Prerequisites for a live run; pure except filesystem probes."""
    path_exists = path_exists or (lambda p: Path(p).exists() or Path(p).is_symlink())
    items = []
    for key in REQUIRED_SPEC_KEYS:
        items.append(prereq(f"spec-has-{key}", bool(spec.get(key)),
                            str(spec.get(key) or "<unset>")))
    mode = spec.get("source_mode", "local")
    items.append(prereq("source-mode-known", mode in ("local", "remote"),
                        f"source_mode={mode!r}"))
    if mode == "local":
        source = spec.get("backup_path")
        items.append(prereq("backup-path-exists",
                            bool(source) and Path(source).is_dir(),
                            str(source or "<unset>")))
        items.append(check_tool("cp"))
    else:
        remote = spec.get("remote")
        valid = valid_remote_spec(remote)
        items.append(prereq("remote-well-formed", valid, str(remote or "<unset>")))
        source = remote
    dest = spec.get("destination")
    if dest:
        items.append(prereq("destination-fresh", not path_exists(dest),
                            f"{dest} must not exist"))
        items.append(prereq("destination-not-overlapping-source",
                            not paths_overlap(dest, source),
                            f"destination {dest} vs source {source}"))
        items.append(prereq("destination-parent-exists-or-creatable",
                            Path(dest).absolute().parent.is_dir()
                            or Path(dest).absolute().parent.parent.is_dir(),
                            str(Path(dest).absolute().parent)))
    banyan = spec.get("banyan")
    items.append(prereq("banyan-executable",
                        bool(banyan) and os.access(str(banyan), os.X_OK),
                        str(banyan or "<unset>")))
    custody = spec.get("key_custody", "internal")
    items.append(prereq("key-custody-known", custody in ("internal", "external"),
                        f"key_custody={custody!r}"))
    if custody == "external":
        key = spec.get("key_file")
        items.append(prereq("key-file-exists",
                            bool(key) and Path(key).is_file(),
                            str(key or "<unset>; contents are never read")))
    if mode == "remote":
        for tool in ("rsync", "ssh"):
            items.append(check_tool(tool))
    items.append(prereq("target-storage-labelled",
                        bool(spec.get("target_storage_label")),
                        str(spec.get("target_storage_label") or "<unset>")))
    return items


def banyan_argv(spec, command_and_args):
    argv = [str(spec["banyan"])]
    if spec.get("key_custody") == "external" and spec.get("key_file"):
        argv += ["--key-file", str(spec["key_file"])]
    return argv + [str(a) for a in command_and_args]


def run_checked(spec, argv, timeout=None):
    code, out, err = run_cmd(argv, timeout=timeout)
    return code, out, err


def execute_live(spec):
    """Run the drill; returns (ok, details). Raises OSError on setup errors."""
    details = {}
    dest = Path(spec["destination"]).absolute()
    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(f"{dest}.staging.{os.getpid()}")
    if staging.exists() or staging.is_symlink():
        raise OSError(f"staging path already exists: {staging}")
    started = time.time()
    details["staging_path"] = str(staging)
    try:
        if spec.get("source_mode", "local") == "local":
            # Use cp -a rather than shutil.copytree: backup copies must
            # preserve symlinks, sparse files, hard links, permissions,
            # timestamps, and xattrs as faithfully as the local filesystem
            # allows. copytree follows symlinks by default and does not
            # preserve hard-link or sparse-file structure.
            code, out, err = run_cmd(
                ["cp", "-a", spec["backup_path"], str(staging)])
            details["copy_exit"] = code
            details["copy_tail"] = tail(out + err, 1000)
            if code != 0:
                return False, {**details, "stage": "copy"}
            code, out, err = run_cmd(["sync", "-f", str(staging)])
            details["sync_exit"] = code
            details["sync_tail"] = tail(out + err, 500)
            if code != 0:
                return False, {**details, "stage": "sync-staging"}
        else:
            staging.mkdir(parents=True)
            staging.rmdir()  # engine restore-ssh wants a fresh path
            argv = banyan_argv(spec, ["restore-ssh", spec["remote"], str(staging)])
            if spec.get("remote_key_file"):
                argv += ["--remote-key-file", str(spec["remote_key_file"])]
            code, out, err = run_checked(spec, argv,
                                         timeout=spec.get("timeout_seconds") or None)
            details["restore_ssh_tail"] = tail(out + err)
            if code != 0:
                return False, {**details, "stage": "restore-ssh", "exit": code}
        for name in ("doctor", "verify"):
            code, out, err = run_checked(spec, banyan_argv(spec, [name, str(staging)]))
            details[f"{name}_exit"] = code
            details[f"{name}_tail"] = tail(out + err, 1000)
            if code != 0:
                return False, {**details, "stage": name}
        code, out, err = run_checked(spec, banyan_argv(spec, ["inspect", str(staging)]))
        details["inspect_exit"] = code
        info = None
        if code == 0:
            try:
                info = json.loads(out)
            except ValueError:
                info = None
        details["inspect"] = info
        if info is None:
            return False, {**details, "stage": "inspect"}
        mismatches = {}
        for spec_key, info_key in (("expected_last_tx", "last_tx"),
                                   ("expected_state_digest", "state_digest"),
                                   ("expected_volume_identity", "volume_identity")):
            expected = spec.get(spec_key)
            if expected is not None and info.get(info_key) != expected:
                mismatches[info_key] = {"expected": expected,
                                        "actual": info.get(info_key)}
        details["expected_mismatches"] = mismatches
        if mismatches:
            return False, {**details, "stage": "expected-fields"}
        app_results = []
        for index, check in enumerate(spec.get("app_checks") or []):
            tokens = [str(t).replace("{RESTORED}", str(staging)) for t in check]
            try:
                proc = subprocess.run(tokens, text=True, capture_output=True,
                                      timeout=spec.get("app_check_timeout_seconds", 600))
                rc, out, err = proc.returncode, proc.stdout, proc.stderr
            except (OSError, subprocess.TimeoutExpired) as exc:
                rc, out, err = 127, "", str(exc)
            app_results.append({"index": index, "argv": tokens, "exit": rc,
                                "stdout_tail": tail(out), "stderr_tail": tail(err)})
            if rc != 0:
                details["app_checks"] = app_results
                return False, {**details, "stage": f"app-check-{index}"}
        details["app_checks"] = app_results
        if dest.exists() or dest.is_symlink():
            return False, {**details, "stage": "destination-appeared"}
        os.rename(staging, dest)
        code, out, err = run_cmd(["sync", "-f", str(dest.parent)])
        details["post_publish_sync_exit"] = code
        details["post_publish_sync_tail"] = tail(out + err, 500)
        details["restore_seconds"] = round(time.time() - started, 3)
        details["published_to"] = str(dest)
        if code != 0:
            return False, {**details, "stage": "post-publish-sync"}
        return True, details
    except OSError:
        raise
    finally:
        pass  # failed drills intentionally preserve staging for inspection


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Deployment restore drill with evidence records.")
    parser.add_argument("--spec", required=True, help="restore drill spec JSON")
    add_common_live_args(parser, "BANYAN_RESTORE_DRILL_OK")
    args = parser.parse_args(argv)

    record = base_record("deployment-restore-drill", Path(__file__).name)
    try:
        spec = load_spec(args.spec)
    except ValueError as exc:
        record["blocked_reasons"].append(str(exc))
        emit(finish(record, "blocked"), args.evidence_out)
        return EXIT_REFUSED
    record["details"]["spec_path"] = str(Path(args.spec).absolute())
    record["details"]["spec_summary"] = {
        key: spec.get(key) for key in
        ("source_mode", "backup_path", "remote", "destination",
         "target_storage_label", "key_custody", "expected_last_tx",
         "expected_state_digest", "expected_volume_identity")
        if spec.get(key) is not None}
    record["details"]["key_file_referenced"] = bool(spec.get("key_file"))

    items = validate_spec(spec)
    record["prerequisites"] = items
    gate = live_gate_reasons(args, "BANYAN_RESTORE_DRILL_OK")
    record["details"]["live_gate_reasons"] = gate
    unmet = [p for p in items if not p["ok"]]

    if not args.i_know_this_writes:
        record["details"]["plan"] = (
            "restore to staging sibling, doctor/verify/inspect, compare "
            "expected fields, run app checks on staging, rename to the "
            "fresh destination only after all pass; failures preserve "
            "staging for inspection")
        record["blocked_reasons"] = (
            [f"prerequisite unmet: {p['name']} ({p['detail']})" for p in unmet]
            + gate)
        emit(finish(record, "dry-run"), args.evidence_out)
        return EXIT_OK

    if gate or unmet:
        record["blocked_reasons"] = gate + [
            f"prerequisite unmet: {p['name']} ({p['detail']})" for p in unmet]
        emit(finish(record, "blocked"), args.evidence_out)
        return EXIT_BLOCKED

    _, version, _ = file_probe_version(spec["banyan"])
    record["details"]["banyan_version"] = version
    record["details"]["banyan_sha256"] = sha256_file(spec["banyan"])
    try:
        ok, details = execute_live(spec)
    except OSError as exc:
        record["details"]["error"] = str(exc)
        emit(finish(record, "fail"), args.evidence_out)
        return EXIT_FAIL
    record["details"].update(details)
    emit(finish(record, "pass" if ok else "fail"), args.evidence_out)
    return EXIT_OK if ok else EXIT_FAIL


if __name__ == "__main__":
    sys.exit(main())
