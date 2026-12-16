#!/usr/bin/env python3
"""Shared evidence/prerequisite helpers for the qualification harnesses.

Every harness in this directory emits one JSON evidence record with this
schema (see README.md in this directory for the full contract):

    {
      "schema_version": 1,
      "kind": "<harness-kind>",
      "tool": "<script name>",
      "started_at": "<UTC ISO-8601>",
      "ended_at": "<UTC ISO-8601>",
      "result": "pass" | "fail" | "blocked" | "dry-run" | "mismatch" | "match" | "recorded",
      "prerequisites": [{"name": str, "ok": bool, "detail": str}, ...],
      "blocked_reasons": [str, ...],
      "details": { ... harness-specific ... }
    }

Rules enforced here and by the callers:

- Evidence records never claim more than was executed. A harness that
  could not run because a prerequisite, device, host, or deployment is
  unavailable records ``result: "blocked"`` with the reasons; the mere
  existence of a harness is never evidence.
- Live (mutating) mode always requires an explicit acknowledgment flag
  plus an environment gate. There is no interactive prompt.
- Exit codes: 0 = pass/dry-run, 1 = fail/mismatch, 2 = usage/refusal,
  3 = blocked (prerequisites unmet; nothing was executed).
"""
from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

SCHEMA_VERSION = 1

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_REFUSED = 2
EXIT_BLOCKED = 3


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def first_diff_offset(left: Path, right: Path):
    """Offset of the first differing byte, or None when byte-identical."""
    with open(left, "rb") as lf, open(right, "rb") as rf:
        offset = 0
        while True:
            lchunk = lf.read(1024 * 1024)
            rchunk = rf.read(1024 * 1024)
            if lchunk == rchunk:
                if not lchunk:
                    return None
                offset += len(lchunk)
                continue
            for index, (lb, rb) in enumerate(zip(lchunk, rchunk)):
                if lb != rb:
                    return offset + index
            return offset + min(len(lchunk), len(rchunk))


def prereq(name, ok, detail=""):
    return {"name": name, "ok": bool(ok), "detail": str(detail)}


def check_tool(name, binary=None):
    found = shutil.which(binary or name)
    return prereq(name, found is not None,
                  found or f"{binary or name} not on PATH")


def check_is_root():
    euid = os.geteuid() if hasattr(os, "geteuid") else None
    return prereq("effective-uid-0", euid == 0,
                  f"euid={euid}" if euid is not None else "no geteuid on this platform")


def host_info():
    return {
        "hostname": platform.node() or "unknown",
        "system": platform.system(),
        "machine": platform.machine(),
        "python": platform.python_version(),
    }


def base_record(kind, tool):
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": kind,
        "tool": tool,
        "started_at": utc_now(),
        "ended_at": None,
        "host": host_info(),
        "result": None,
        "prerequisites": [],
        "blocked_reasons": [],
        "details": {},
    }


def finish(record, result):
    record["result"] = result
    record["ended_at"] = utc_now()
    return record


def emit(record, evidence_out=None):
    """Write the record to --evidence-out (atomic-ish) and print it."""
    text = json.dumps(record, indent=2, sort_keys=True) + "\n"
    if evidence_out:
        path = Path(evidence_out)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        tmp.write_text(text)
        os.replace(tmp, path)
    print(text, end="")
    return text


def live_gate_reasons(args, env_name, flag_name="--i-know-this-writes"):
    """Reasons live mode is not acknowledged; empty list means gated-in."""
    reasons = []
    if not getattr(args, "i_know_this_writes", False):
        reasons.append(f"live mode requires {flag_name}")
    if os.environ.get(env_name) != "1":
        reasons.append(f"live mode requires {env_name}=1 in the environment")
    if getattr(args, "dry_run", False) and getattr(args, "i_know_this_writes", False):
        reasons.append("--dry-run and --i-know-this-writes are mutually exclusive")
    return reasons


def add_common_live_args(parser, env_name):
    parser.add_argument("--dry-run", action="store_true",
                        help="print the plan and prerequisite results; touch nothing (default)")
    parser.add_argument("--i-know-this-writes", action="store_true",
                        help=f"acknowledge live mode (also requires {env_name}=1)")
    parser.add_argument("--evidence-out", help="write the JSON evidence record here")


def run_cmd(argv, timeout=None, input_text=None):
    """Run a command, returning (exit_code, stdout, stderr); never raises for rc!=0."""
    try:
        proc = subprocess.run(argv, text=True, errors="replace",
                              capture_output=True, timeout=timeout,
                              input=input_text)
        return proc.returncode, proc.stdout, proc.stderr
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout.decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        err = exc.stderr.decode("utf-8", "replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        return 124, out, err or f"timed out after {timeout}s"
    except OSError as exc:
        return 127, "", str(exc)


def tail(text, limit=2000):
    text = (text or "").strip()
    return text[-limit:] if len(text) > limit else text


def file_probe_version(binary):
    """Best-effort `binary --version` first line; ('', error) on failure."""
    code, out, err = run_cmd([str(binary), "--version"], timeout=30)
    line = out.strip().splitlines()[0] if out.strip() else ""
    return code, line, tail(err)
