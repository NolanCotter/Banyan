#!/usr/bin/env python3
"""tc/netem replication network-fault matrix runner.

    # plan only (default; touches nothing, needs no privileges):
    replication_fault_matrix.py --iface banyan-q0 --cmd CMD [ARGS...]
    replication_fault_matrix.py --list-cases
    # live (root + a dedicated test interface/veth, exact confirmation):
    BANYAN_NETEM_OK=1 replication_fault_matrix.py --iface banyan-q0 \
        --confirm-iface banyan-q0 --i-know-this-writes \
        --cmd scripts/with_test_sshd.sh scripts/sync_ssh_e2e.sh /path/to/banyan

Each case applies one ``tc netem`` profile to ``--iface``, runs the
operator's replication workload command once, records its exit code
and duration, then removes the qdisc (in a ``finally`` block, and
verifies removal). The workload command owns its own assertions
(e.g. ``sync_ssh_e2e.sh``); this runner owns only fault application,
ordering, and evidence. A case whose command exits 0 under its fault
is recorded ``pass`` for that case — the matrix as a whole is
evidence only for the cases actually executed, on the interface and
host actually used.

Graceful degradation is the default path: without root, without
``tc``, without the named interface, or without the exact
``--confirm-iface`` match, every case is ``blocked`` in the evidence
record and nothing is applied. The default-route interface is refused
even when named exactly: use a dedicated test interface/veth.

``--assume-prereqs-met`` exists for hermetic tests with stubbed
``tc``/workload commands (see tests/qualification_harnesses.py). It
skips only the privilege/interface probes; the live-mode gates above
still apply. Do not use it to bypass safety checks on a real host.

Exit codes: 0 pass/dry-run, 1 a case failed, 2 usage/refusal,
3 blocked (prerequisites unmet; nothing applied).
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify_common import (  # noqa: E402
    EXIT_BLOCKED, EXIT_FAIL, EXIT_OK, EXIT_REFUSED, add_common_live_args,
    base_record, check_is_root, check_tool, emit, finish,
    live_gate_reasons, prereq, run_cmd, tail,
)


def netem_args(profile):
    """tc netem argument list for a named profile (pure)."""
    table = {
        "baseline": None,
        "delay-100ms": ["netem", "delay", "100ms"],
        "delay-300ms-loss5": ["netem", "delay", "300ms", "loss", "5%"],
        "loss-20": ["netem", "loss", "20%"],
        "reorder": ["netem", "delay", "50ms", "reorder", "25%", "50%"],
        "duplicate-5": ["netem", "delay", "20ms", "duplicate", "5%"],
        "rate-1mbit": ["netem", "rate", "1mbit"],
        "blackhole": ["netem", "loss", "100%"],
    }
    if profile not in table:
        raise ValueError(f"unknown fault profile: {profile}")
    return table[profile]


CASES = ["baseline", "delay-100ms", "delay-300ms-loss5", "loss-20",
         "reorder", "duplicate-5", "rate-1mbit", "blackhole"]


def default_route_iface(route_text):
    match = re.search(r"\bdev\s+(\S+)", route_text or "")
    return match.group(1) if match else None


def iface_safety_reasons(iface, confirm_iface, route_text=""):
    reasons = []
    if not iface:
        reasons.append("--iface is required")
        return reasons
    if confirm_iface != iface:
        reasons.append(
            f"--confirm-iface must exactly match --iface ({iface!r}); "
            f"got {confirm_iface!r}")
    route_iface = default_route_iface(route_text)
    if route_iface and iface == route_iface:
        reasons.append(
            f"{iface} is the default-route interface; use a dedicated "
            "test interface/veth instead")
    return reasons


def discover_default_route_iface():
    _, out, _ = run_cmd(["ip", "route", "show", "default"])
    return out


def matrix_prerequisites(args, iface_exists=None, route_text=None):
    tc_binary = os.environ.get("BANYAN_QUAL_TC", "tc")
    items = [check_tool("tc", tc_binary)]
    if not args.assume_prereqs_met:
        items.append(check_is_root())
        exists = iface_exists or (lambda name: Path(f"/sys/class/net/{name}").exists())
        items.append(prereq("iface-exists", exists(args.iface),
                            f"/sys/class/net/{args.iface}"))
        items.append(check_tool("ip"))
    route_text = route_text if route_text is not None else discover_default_route_iface()
    safety = iface_safety_reasons(args.iface, args.confirm_iface, route_text)
    items.append(prereq("iface-confirmed", not safety, "; ".join(safety)))
    items.append(prereq("workload-command-given", bool(args.cmd),
                        " ".join(args.cmd) if args.cmd else "<unset>"))
    return items


def apply_profile(tc, iface, profile):
    args = netem_args(profile)
    if args is None:
        return 0, "", ""
    return run_cmd([tc, "qdisc", "replace", "dev", iface, "root", *args])


def remove_profile(tc, iface):
    return run_cmd([tc, "qdisc", "del", "dev", iface, "root"])


def verify_profile_removed(tc, iface):
    """Return (ok, detail): removal is proven only when no netem remains."""
    code, out, err = run_cmd([tc, "qdisc", "show", "dev", iface])
    if code != 0:
        return False, f"tc qdisc show failed ({code}): {tail(err or out, 300)}"
    if "netem" in out:
        return False, f"netem still present after delete: {tail(out, 300)}"
    return True, tail(out, 300)


def run_case(tc, iface, profile, cmd, timeout):
    started = time.time()
    row = {"case": profile, "netem": netem_args(profile),
           "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    applied = False
    if netem_args(profile) is None:
        # The baseline is the control for every impaired comparison. If a
        # previous interrupted run left netem behind, do not silently measure
        # that residue as a clean baseline; fail conservatively and let the
        # operator clean the dedicated interface deliberately.
        clean, clean_detail = verify_profile_removed(tc, iface)
        row["baseline_clean"] = clean
        row["baseline_verify_detail"] = clean_detail
        if not clean:
            row["result"] = "fail"
            row["detail"] = "baseline interface already has residual netem"
            row["seconds"] = round(time.time() - started, 3)
            return row

    try:
        code, out, err = apply_profile(tc, iface, profile)
        row["apply_exit"] = code
        applied = code == 0 and netem_args(profile) is not None
        if code != 0:
            row.update(result="fail", detail=tail(err or out, 500))
            return row
        code, out, err = run_cmd(cmd, timeout=timeout)
        row["command_exit"] = code
        row["stdout_tail"] = tail(out)
        row["stderr_tail"] = tail(err)
        row["result"] = "pass" if code == 0 else "fail"
    finally:
        # Only delete a qdisc this case successfully applied. A failed apply
        # must not remove a pre-existing administrator qdisc by mistake.
        if applied:
            code, out, err = remove_profile(tc, iface)
            row["remove_exit"] = code
            if code != 0:
                row["remove_detail"] = tail(err or out, 500)
                row["result"] = "fail"
            else:
                removed, detail = verify_profile_removed(tc, iface)
                row["remove_verify"] = "pass" if removed else "fail"
                row["remove_verify_detail"] = detail
                if not removed:
                    row["result"] = "fail"
    row["seconds"] = round(time.time() - started, 3)
    return row


def build_parser():
    parser = argparse.ArgumentParser(
        description="tc/netem replication fault matrix with evidence.")
    parser.add_argument("--list-cases", action="store_true",
                        help="print the case table and exit")
    add_common_live_args(parser, "BANYAN_NETEM_OK")
    parser.add_argument("--iface", default="banyan-q0",
                        help="dedicated test interface (default banyan-q0)")
    parser.add_argument("--confirm-iface",
                        help="must exactly equal --iface to apply faults")
    parser.add_argument("--cases", default=",".join(CASES),
                        help="comma-separated subset of: " + ",".join(CASES))
    parser.add_argument("--case-timeout", type=int, default=1800)
    parser.add_argument("--assume-prereqs-met", action="store_true",
                        help="test-only: skip privilege/interface probes "
                             "(live gates still apply)")
    parser.add_argument("--cmd", nargs=argparse.REMAINDER,
                        help="workload command run once per case (after --)")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.list_cases:
        for name in CASES:
            print(f"{name}\t{netem_args(name) or '(no qdisc)'}")
        return EXIT_OK
    cases = [c.strip() for c in args.cases.split(",") if c.strip()]
    unknown = [c for c in cases if c not in CASES]
    if unknown or not cases:
        print(f"unknown/empty --cases: {args.cases}", file=sys.stderr)
        return EXIT_REFUSED
    if args.cmd and args.cmd[:1] == ["--"]:
        args.cmd = args.cmd[1:]

    record = base_record("replication-fault-matrix", Path(__file__).name)
    record["details"].update({
        "iface": args.iface,
        "cases": [{"case": c, "netem": netem_args(c)} for c in cases],
        "workload_command": args.cmd or None,
        "assume_prereqs_met": bool(args.assume_prereqs_met),
    })
    items = matrix_prerequisites(args)
    record["prerequisites"] = items
    gate = live_gate_reasons(args, "BANYAN_NETEM_OK")
    record["details"]["live_gate_reasons"] = gate
    unmet = [p for p in items if not p["ok"]]

    if not args.i_know_this_writes:
        record["details"]["plan"] = (
            "per case: tc qdisc replace (or none for baseline), run the "
            "workload command once, tc qdisc del in finally, record exit "
            "code/duration/output tails")
        record["blocked_reasons"] = (
            [f"prerequisite unmet: {p['name']} ({p['detail']})" for p in unmet]
            + gate)
        emit(finish(record, "dry-run"), args.evidence_out)
        return EXIT_OK

    if gate or unmet:
        record["blocked_reasons"] = gate + [
            f"prerequisite unmet: {p['name']} ({p['detail']})" for p in unmet]
        record["details"]["cases"] = [
            {"case": c, "result": "blocked"} for c in cases]
        emit(finish(record, "blocked"), args.evidence_out)
        return EXIT_BLOCKED

    tc = os.environ.get("BANYAN_QUAL_TC", "tc")
    rows = [run_case(tc, args.iface, c, args.cmd, args.case_timeout)
            for c in cases]
    record["details"]["cases"] = rows
    failed = [r["case"] for r in rows if r["result"] != "pass"]
    record["details"]["failed_cases"] = failed
    emit(finish(record, "pass" if not failed else "fail"), args.evidence_out)
    return EXIT_OK if not failed else EXIT_FAIL


if __name__ == "__main__":
    sys.exit(main())
