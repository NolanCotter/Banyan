#!/usr/bin/env python3
"""Controlled power-loss qualification drills (dm-flakey / hypervisor / smart plug).

    # process-kill model (existing drill, evidence-wrapped):
    powerloss_drill.py --mode process-kill [--banyan PATH] [--rounds N] ...
    # physical device under test behind a smart plug (existing drill):
    powerloss_drill.py --mode smartplug --dut USER@HOST --plug-ctl PATH ...
    # hypervisor hard power cut (same helper contract as a smart plug):
    powerloss_drill.py --mode hypervisor --dut USER@HOST --guest-ctl PATH ...
    # dm-flakey in-guest (root; loop file created by this script):
    powerloss_drill.py --mode dm-flakey --banyan PATH --confirm-loop-file ABS_PATH ...

Default mode is --dry-run: prerequisite checks and the exact plan are
printed as a JSON evidence record with ``result: "dry-run"``; nothing
is touched. Live mode requires ``--i-know-this-writes`` AND
``BANYAN_POWERDRILL_OK=1``. Exit codes: 0 pass/dry-run, 1 fail,
2 usage/refusal, 3 blocked (prerequisites unmet; nothing executed).

Safety invariants (dm-flakey mode):

- The only block device ever created, formatted, mounted, or removed
  is a loop device backed by a fresh file this script created under
  ``--work-root`` (``/tmp`` or ``/mnt/sde`` only, never ``prod``, never
  ``$HOME``). An operator must name that exact backing-file path with
  ``--confirm-loop-file``; the script refuses to reuse an existing file.
- System disks, partitions, and existing device-mapper names are
  refused by construction: the target is always the mapper this script
  just created, and creation refuses a pre-existing mapper name.
- Teardown (unmount, dm-remove, loop-detach) runs in a ``finally``
  block on every path, including failures.
- The acknowledged-write ledger lives OUTSIDE the device under test
  (in the work root), mirroring the smart-plug drill.

``hypervisor`` mode delegates to ``scripts/powercut_smartplug_drill.sh``
with the operator's hypervisor control helper in the plug-helper role:
the helper is invoked as ``<ctl> on|off|state`` (``state`` prints
exactly ``on``/``off``) and must hard-cut guest power (e.g.
``virsh destroy`` / QEMU ``quit``), not graceful-shutdown it. The
guest still needs ssh reachability and a sacrificial volume, exactly
like a physical DUT. ``smartplug`` likewise delegates unchanged, so
there is one implementation of each proven drill; this wrapper only
adds prerequisite checks and the shared evidence record.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify_common import (  # noqa: E402
    EXIT_BLOCKED, EXIT_FAIL, EXIT_OK, EXIT_REFUSED, add_common_live_args,
    base_record, check_is_root, check_tool, emit, file_probe_version,
    finish, live_gate_reasons, prereq, run_cmd, sha256_file, tail,
)

REPO = Path(__file__).resolve().parents[2]
DM_NAME = "banyan-qual-flakey"
DRILL_WORK_DIR_NAME = "banyan-dmflakey-work"
BACKING_FILE_NAME = "banyan-dmflakey-backing.img"
DM_SIZE_BYTES = 256 * 1024 * 1024
DM_SECTORS = DM_SIZE_BYTES // 512


# --------------------------------------------------------------------------
# Pure helpers (unit-tested without privileges)
# --------------------------------------------------------------------------

def flakey_table(loop_device, drop_writes):
    """dm-flakey table for one device: passthrough or drop-writes window.

    The kernel target's arguments are ``dev offset up_secs down_secs``
    followed by a feature count and feature words. A long up interval with
    a zero down interval is the passthrough table. An immediate drop window
    uses zero up seconds, a long down interval, and the ``drop_writes``
    feature; there is no percentage argument in dm-flakey.
    """
    if drop_writes:
        return f"0 {DM_SECTORS} flakey {loop_device} 0 0 600 1 drop_writes"
    return f"0 {DM_SECTORS} flakey {loop_device} 0 1000000 0"


def validate_work_root(work_root):
    """Return (resolved_path, reasons). Mirrors powercut_drill.sh interlocks."""
    reasons = []
    root = Path(work_root)
    if not root.is_absolute():
        reasons.append(f"work root must be absolute: {work_root}")
        return root, reasons
    resolved = root.resolve()
    text = str(resolved).lower()
    if "prod" in text:
        reasons.append(f"work root must not contain 'prod': {resolved}")
    home = os.path.expanduser("~")
    try:
        resolved.relative_to(home)
        reasons.append(f"work root must not be under $HOME: {resolved}")
    except ValueError:
        pass
    if not (str(resolved) == "/tmp" or str(resolved).startswith("/tmp/")
            or str(resolved) == "/mnt/sde"
            or str(resolved).startswith("/mnt/sde/")):
        reasons.append(f"work root must be under /tmp or /mnt/sde: {resolved}")
    return resolved, reasons


def dm_preflight(banyan, work_root, confirm_loop_file,
                 mapper_exists=None, path_exists=None):
    """Prerequisite list for live dm-flakey mode. Probes are injectable."""
    path_exists = path_exists or (lambda p: Path(p).exists())
    if mapper_exists is None:
        def mapper_exists(name):
            return Path(f"/dev/mapper/{name}").exists()
    resolved, root_reasons = validate_work_root(work_root)
    drill_work = resolved / DRILL_WORK_DIR_NAME
    backing = drill_work / BACKING_FILE_NAME
    items = [
        check_is_root(),
        check_tool("dmsetup"),
        check_tool("losetup"),
        check_tool("mkfs.ext4"),
        check_tool("mount"),
        check_tool("umount"),
        prereq("work-root", not root_reasons, "; ".join(root_reasons) or str(resolved)),
        prereq("banyan-executable", bool(banyan) and os.access(str(banyan), os.X_OK),
               str(banyan or "<unset>")),
        prereq("drill-work-dir-fresh", not path_exists(drill_work),
               f"{drill_work} must not already exist"),
        prereq("backing-file-fresh", not path_exists(backing),
               f"{backing} must not already exist"),
        prereq("mapper-name-free", not mapper_exists(DM_NAME),
               f"/dev/mapper/{DM_NAME} must not already exist"),
    ]
    if confirm_loop_file:
        items.append(prereq(
            "confirm-loop-file-matches",
            Path(confirm_loop_file).resolve() == backing.resolve(),
            f"expected exactly {backing}"))
    else:
        items.append(prereq(
            "confirm-loop-file-matches", False,
            f"live dm-flakey requires --confirm-loop-file {backing}"))
    return items, backing


def delegated_argv(args):
    """argv for the delegated bash drills (process-kill / smartplug)."""
    if args.mode == "process-kill":
        argv = [str(REPO / "scripts" / "powercut_drill.sh")]
        if args.banyan:
            # Delegated drill resolves $BANYAN_BIN itself; handled by env.
            pass
        argv += ["--rounds", str(args.rounds), "--work-root", args.work_root]
        return argv
    ctl = args.plug_ctl if args.mode == "smartplug" else args.guest_ctl
    argv = [str(REPO / "scripts" / "powercut_smartplug_drill.sh"),
            "--dut", args.dut, "--plug-ctl", ctl,
            "--rounds", str(args.rounds), "--work-root", args.work_root]
    if args.dut_banyan:
        argv += ["--dut-banyan", args.dut_banyan]
    if args.dut_workdir:
        argv += ["--dut-workdir", args.dut_workdir]
    return argv


# --------------------------------------------------------------------------
# dm-flakey live flow
# --------------------------------------------------------------------------

class DrillError(RuntimeError):
    pass


def _must(argv, label):
    code, out, err = run_cmd(argv)
    if code != 0:
        raise DrillError(f"{label} failed ({code}): {tail(err or out, 500)}")
    return out.strip()


def switch_flakey_table(loop_device, drop_writes):
    """Atomically replace the live table through suspend/load/resume.

    ``dmsetup reload/load`` alone only loads the inactive table. Without a
    suspend+resume cycle the drop-writes table never becomes live. The
    ``--nolockfs`` suspend deliberately avoids flushing the mounted filesystem
    first: acknowledged application/fsync writes are exactly what the drill
    is meant to test.
    """
    _must(["dmsetup", "suspend", "--nolockfs", DM_NAME], "dmsetup suspend")
    try:
        _must(["dmsetup", "load", DM_NAME, "--table",
               flakey_table(loop_device, drop_writes)], "dmsetup load")
    finally:
        code, out, err = run_cmd(["dmsetup", "resume", DM_NAME])
        if code != 0:
            raise DrillError(
                f"dmsetup resume failed ({code}): {tail(err or out, 500)}")


def run_dm_flakey_live(args, backing):
    """Execute the dm-flakey drill; returns the details dict for evidence."""
    work = backing.parent
    if work.name != DRILL_WORK_DIR_NAME or backing.name != BACKING_FILE_NAME:
        raise DrillError(
            f"refusing unexpected dm-flakey backing path {backing}; "
            f"expected {DRILL_WORK_DIR_NAME}/{BACKING_FILE_NAME}")
    loop_device = None
    mapper = f"/dev/mapper/{DM_NAME}"
    mountpoint = work / "mnt"
    volume = mountpoint / "vol"
    ledger = work / "acked.tsv"
    rounds_done, acked, dropped_rounds = [], [], []
    dropped_sequences, dropped_put_failures = [], []
    work_created = False
    mapper_created = False
    mounted = False
    details = {}

    def teardown():
        rows = []
        commands = []
        if mounted:
            commands.append(("umount", ["umount", str(mountpoint)]))
        else:
            rows.append({"step": "umount", "exit": 0,
                         "detail": "skipped; filesystem was not mounted"})
        if mapper_created:
            commands.append(("dm-remove", ["dmsetup", "remove", DM_NAME]))
        else:
            rows.append({"step": "dm-remove", "exit": 0,
                         "detail": "skipped; qualification mapper was not created"})
        if loop_device:
            commands.append(("loop-detach", ["losetup", "-d", loop_device]))
        else:
            rows.append({"step": "loop-detach", "exit": 0,
                         "detail": "skipped; loop device was not allocated"})
        for label, argv in commands:
            code, out, err = run_cmd(argv)
            row = {"step": label, "exit": code}
            if code != 0:
                row["detail"] = tail(err or out, 300)
            rows.append(row)
        if not work_created:
            rows.append({"step": "remove-script-created-work-dir",
                         "exit": 0,
                         "detail": "skipped; script did not create the work dir"})
        elif all(row["exit"] == 0 for row in rows):
            shutil.rmtree(work, ignore_errors=True)
            rows.append({"step": "remove-script-created-work-dir",
                         "exit": 0 if not work.exists() else 1})
        else:
            rows.append({"step": "remove-script-created-work-dir",
                         "exit": None,
                         "detail": "skipped because device teardown failed; "
                                   "work dir preserved for manual cleanup"})
        return rows

    try:
        # The preflight requires this directory not to exist. Create it
        # exclusively here as a race hardening step: teardown may remove this
        # directory only because this script created a fresh one. Keep even
        # this setup inside the evidence-preserving try: a permission or race
        # failure must still produce teardown rows rather than a traceback.
        work.mkdir(parents=True, exist_ok=False)
        work_created = True
        ledger.write_text("")
        with open(backing, "xb") as handle:
            handle.truncate(DM_SIZE_BYTES)
        loop_device = _must(["losetup", "--find", "--show", str(backing)],
                            "losetup")
        _must(["mkfs.ext4", "-q", loop_device], "mkfs.ext4")
        _must(["dmsetup", "create", DM_NAME, "--table",
               flakey_table(loop_device, drop_writes=False)], "dmsetup create")
        mapper_created = True
        mountpoint.mkdir(parents=True, exist_ok=True)
        _must(["mount", mapper, str(mountpoint)], "mount")
        mounted = True
        _must([str(args.banyan), "init", str(volume)], "banyan init")

        sequence = 0
        for round_no in range(1, args.rounds + 1):
            # Deterministic sequencing: a fixed number of acknowledged
            # puts, then one put inside a drop-writes window, then the
            # table is restored before verification. No timing races.
            for _ in range(2):
                sequence += 1
                payload = work / f"payload-{sequence}.bin"
                payload.write_bytes(
                    (f"banyan-dmflakey seq={sequence}\n" * 8000)[:16384].encode())
                _must([str(args.banyan), "put", str(volume),
                       f"obj-{sequence}.bin", "--file", str(payload)], "banyan put")
                digest = hashlib.sha256(payload.read_bytes()).hexdigest()
                with ledger.open("a") as handle:
                    handle.write(f"{sequence}\t{digest}\n")
                acked.append(sequence)
            switch_flakey_table(loop_device, drop_writes=True)
            dropped_rounds.append(round_no)
            sequence += 1
            payload = work / f"payload-{sequence}.bin"
            payload.write_bytes(
                (f"banyan-dmflakey seq={sequence} dropped\n" * 8000)[:16384].encode())
            # The lying device may let this put "succeed". Whether it is
            # recorded acknowledged is decided by the verify phase below,
            # not trusted here: the object is checked, never ledgered.
            drop_code, _, _ = run_cmd([str(args.banyan), "put", str(volume),
                                       f"obj-{sequence}.bin", "--file", str(payload)])
            dropped_sequences.append(sequence)
            if drop_code != 0:
                dropped_put_failures.append({"sequence": sequence, "exit": drop_code})
            # Force all still-dirty filesystem writeback into the dropping
            # device before restoring passthrough. Otherwise a clean later
            # unmount could flush those pages for real and hide exactly the
            # missing-durability behavior this drill is meant to detect.
            _must(["sync", "-f", str(mountpoint)], "sync drop window")
            switch_flakey_table(loop_device, drop_writes=False)
            rounds_done.append(round_no)

        _must(["mount", "-o", "remount,ro", str(mountpoint)], "remount-ro")
        _must(["umount", str(mountpoint)], "umount-verify")
        mounted = False
        _must(["mount", mapper, str(mountpoint)], "mount-verify")
        mounted = True

        dropped_still_present = []
        for seq in dropped_sequences:
            code, _, _ = run_cmd([str(args.banyan), "get", str(volume),
                                  f"obj-{seq}.bin"])
            if code == 0:
                dropped_still_present.append(seq)

        lost, torn, checked = [], [], 0
        for line in ledger.read_text().splitlines():
            if not line.strip():
                continue
            seq, digest = line.split("\t")
            checked += 1
            code, out, _ = run_cmd([str(args.banyan), "get", str(volume),
                                    f"obj-{seq}.bin"])
            if code != 0:
                lost.append(int(seq))
                continue
            # Payloads above are ASCII, so text capture is exact here;
            # doctor/verify below are the authoritative chunk checks.
            if hashlib.sha256(out.encode()).hexdigest() != digest:
                torn.append(int(seq))
        doctor_code, doctor_out, doctor_err = run_cmd(
            [str(args.banyan), "doctor", str(volume)])
        verify_code, verify_out, verify_err = run_cmd(
            [str(args.banyan), "verify", str(volume)])

        ok = (not lost and not torn and not dropped_still_present
              and not dropped_put_failures
              and doctor_code == 0 and verify_code == 0)
        details.update({
            "dm_name": DM_NAME,
            "backing_file": str(backing),
            "rounds_completed": rounds_done,
            "drop_windows": dropped_rounds,
            "acked_checked": checked,
            "acked_lost": lost,
            "acked_torn": torn,
            "dropped_sequences": dropped_sequences,
            "dropped_put_failures": dropped_put_failures,
            "dropped_still_present": dropped_still_present,
            "fault_injection_observed": not dropped_still_present,
            "doctor_exit": doctor_code,
            "doctor_tail": tail(doctor_out + doctor_err),
            "verify_exit": verify_code,
            "verify_tail": tail(verify_out + verify_err),
            "verdict": "pass" if ok else "fail",
        })
        return details
    except Exception as exc:
        # Do not discard partial evidence. ``finally`` still runs and mutates
        # this same dict before the caller receives it, so setup/teardown
        # state survives failures such as mkfs, mount, or drill-step errors.
        details["error"] = str(exc)
        details["verdict"] = "fail"
        return details
    finally:
        teardown_rows = teardown()
        details["teardown"] = teardown_rows
        teardown_ok = all(row["exit"] == 0 for row in teardown_rows)
        details["teardown_ok"] = teardown_ok
        if not teardown_ok:
            details["verdict"] = "fail"


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def build_parser():
    parser = argparse.ArgumentParser(
        description="Controlled power-loss drills with evidence records.")
    parser.add_argument("--mode", required=True,
                        choices=("dm-flakey", "hypervisor", "smartplug",
                                 "process-kill"))
    add_common_live_args(parser, "BANYAN_POWERDRILL_OK")
    parser.add_argument("--banyan", help="banyan binary (dm-flakey/process-kill modes)")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--work-root", default=os.environ.get(
        "BANYAN_POWERDRILL_ROOT", tempfile.gettempdir()))
    parser.add_argument("--confirm-loop-file",
                        help="dm-flakey: exact backing-file path to create")
    parser.add_argument("--dut", help="smartplug/hypervisor: ssh target USER@HOST")
    parser.add_argument("--plug-ctl", help="smartplug: on|off|state helper path")
    parser.add_argument("--guest-ctl", help="hypervisor: on|off|state helper path")
    parser.add_argument("--dut-banyan")
    parser.add_argument("--dut-workdir")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    record = base_record(f"powerloss-{args.mode}", Path(__file__).name)
    record["details"]["mode"] = args.mode
    record["details"]["rounds"] = args.rounds

    if args.rounds < 1 or args.rounds > 50:
        record["blocked_reasons"].append("--rounds must be 1..50")
        emit(finish(record, "blocked"), args.evidence_out)
        return EXIT_REFUSED

    backing = None
    if args.mode == "dm-flakey":
        items, backing = dm_preflight(args.banyan, args.work_root,
                                      args.confirm_loop_file)
        record["prerequisites"] = items
        record["details"]["backing_file"] = str(backing)
        record["details"]["flakey_table_passthrough"] = flakey_table(
            "<loop-device>", drop_writes=False)
        record["details"]["flakey_table_drop_writes"] = flakey_table(
            "<loop-device>", drop_writes=True)
    elif args.mode == "process-kill":
        record["prerequisites"] = [
            prereq("delegate-exists", (REPO / "scripts/powercut_drill.sh").is_file(),
                   "scripts/powercut_drill.sh"),
            check_tool("bash"),
        ]
        if args.banyan:
            record["prerequisites"].append(prereq(
                "banyan-executable", Path(args.banyan).is_file(),
                f"{args.banyan} (passed to delegate via BANYAN_BIN)"))
    else:  # smartplug / hypervisor (delegated, identical helper contract)
        ctl = args.plug_ctl if args.mode == "smartplug" else args.guest_ctl
        record["prerequisites"] = [
            prereq("delegate-exists",
                   (REPO / "scripts/powercut_smartplug_drill.sh").is_file(),
                   "scripts/powercut_smartplug_drill.sh"),
            check_tool("ssh"), check_tool("scp"), check_tool("bash"),
            prereq("dut-specified", bool(args.dut), args.dut or "<unset>"),
            prereq("ctl-executable", bool(ctl) and os.access(ctl or "", os.X_OK),
                   ctl or "<unset>"),
        ]
        record["details"]["dut"] = args.dut
        record["details"]["failure_injector"] = (
            "smart plug" if args.mode == "smartplug" else "hypervisor hard power cut")

    gate = live_gate_reasons(args, "BANYAN_POWERDRILL_OK")
    record["details"]["live_gate_reasons"] = gate
    dry_run = not args.i_know_this_writes

    if dry_run:
        record["details"]["plan"] = (
            "dm-flakey: create fresh backing file, loop+mkfs.ext4, flakey "
            "mapper passthrough, mount, banyan init, per round 2 acked puts + "
            "1 durable put in a drop-writes window, sync writeback into the "
            "dropping device, restore table, remount, require dropped writes "
            "to stay absent, then doctor+verify and "
            "acked-ledger replay; teardown in finally."
            if args.mode == "dm-flakey" else
            f"delegate: {' '.join(delegated_argv(args))} "
            "(live flags forwarded; delegate re-checks its own gates)")
        blocked = [p["name"] for p in record["prerequisites"] if not p["ok"]]
        if blocked:
            record["blocked_reasons"] = (
                [f"prerequisite unmet: {name}" for name in blocked])
        emit(finish(record, "dry-run"), args.evidence_out)
        return EXIT_OK

    if gate:
        record["blocked_reasons"] = gate
        emit(finish(record, "blocked"), args.evidence_out)
        return EXIT_BLOCKED
    unmet = [p for p in record["prerequisites"] if not p["ok"]]
    if unmet:
        record["blocked_reasons"] = [
            f"prerequisite unmet: {p['name']} ({p['detail']})" for p in unmet]
        emit(finish(record, "blocked"), args.evidence_out)
        return EXIT_BLOCKED

    # Live execution.
    if args.mode == "dm-flakey":
        _, version, _ = file_probe_version(args.banyan)
        record["details"]["banyan_version"] = version
        try:
            record["details"]["banyan_sha256"] = sha256_file(args.banyan)
        except OSError as exc:
            record["blocked_reasons"] = [
                f"cannot hash banyan artifact before live drill: {exc}"]
            emit(finish(record, "blocked"), args.evidence_out)
            return EXIT_BLOCKED
        try:
            details = run_dm_flakey_live(args, backing)
        except Exception as exc:
            record["details"]["error"] = str(exc)
            emit(finish(record, "fail"), args.evidence_out)
            return EXIT_FAIL
        record["details"].update(details)
        emit(finish(record, "pass" if details["verdict"] == "pass" else "fail"),
             args.evidence_out)
        return EXIT_OK if details["verdict"] == "pass" else EXIT_FAIL

    env = dict(os.environ)
    env["BANYAN_POWERDRILL_OK"] = "1"
    if args.mode == "process-kill" and args.banyan:
        env["BANYAN_BIN"] = args.banyan
    argv = delegated_argv(args) + ["--i-know-this-writes"]
    record["details"]["delegate_argv"] = argv
    code, out, err = run_cmd(argv)
    record["details"]["delegate_exit"] = code
    record["details"]["delegate_stdout_tail"] = tail(out)
    record["details"]["delegate_stderr_tail"] = tail(err)
    emit(finish(record, "pass" if code == 0 else "fail"), args.evidence_out)
    return EXIT_OK if code == 0 else EXIT_FAIL


if __name__ == "__main__":
    sys.exit(main())
