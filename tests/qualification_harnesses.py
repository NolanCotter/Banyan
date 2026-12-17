#!/usr/bin/env python3
"""Hermetic tests for scripts/qualification/* and wl_backup plan modes.

No root, devices, network, or Rust build required: privileged tools
(tc, dmsetup, losetup, ...) are stubbed, the banyan binary is a stub, and
live paths run against temporary directories with the explicit
operator gates set only inside the test environment.

    python3 tests/qualification_harnesses.py
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "scripts" / "qualification"))

import qualify_common  # noqa: E402
import powerloss_drill  # noqa: E402
import replication_fault_matrix as fault_matrix  # noqa: E402
import restore_drill  # noqa: E402
import reproducible_build_compare as repro  # noqa: E402
import wl_backup  # noqa: E402

PASS = []


def check(label, condition, detail=""):
    assert condition, f"{label}: {detail}"
    PASS.append(label)
    print(f"PASS {label}")


def run_cli(argv, env_extra=None):
    env = dict(os.environ)
    env.update(env_extra or {})
    proc = subprocess.run(argv, text=True, capture_output=True, env=env)
    record = None
    try:
        record = json.loads(proc.stdout)
    except ValueError:
        pass
    return proc.returncode, record, proc.stdout, proc.stderr


STUB_BANYAN = r'''
import json, sys
from pathlib import Path
argv = sys.argv[1:]
if argv[:1] == ["--version"]:
    print("0.1.0 (build=test; source=test; tree=unknown)"); raise SystemExit(0)
if argv[:1] == ["--key-file"]:
    argv = argv[2:]
cmd = argv[0] if argv else ""
if cmd == "init":
    Path(argv[1]).mkdir(parents=True, exist_ok=True)
elif cmd == "put":
    dest = Path(argv[1]) / argv[2]
    dest.parent.mkdir(parents=True, exist_ok=True)
    src = argv[argv.index("--file") + 1]
    dest.write_bytes(Path(src).read_bytes())
elif cmd == "get":
    target = Path(argv[1]) / argv[2]
    if not target.is_file():
        print("missing", file=sys.stderr); raise SystemExit(1)
    sys.stdout.write(target.read_text())
elif cmd == "inspect":
    print(json.dumps({"last_tx": 7, "state_digest": "d1", "volume_identity": "id1"}))
elif cmd in ("doctor", "verify"):
    print("ok")
else:
    print(f"stub banyan: unknown {cmd}", file=sys.stderr); raise SystemExit(2)
'''


def make_stub_banyan(directory):
    stub = Path(directory) / "banyan-stub"
    stub.write_text("#!/usr/bin/env python3\n" + STUB_BANYAN)
    stub.chmod(0o755)
    return stub


def test_common_and_repro():
    record = qualify_common.finish(
        qualify_common.base_record("kind-x", "tool-x"), "pass")
    for key in ("schema_version", "kind", "tool", "started_at", "ended_at",
                "result", "prerequisites", "blocked_reasons", "details"):
        check(f"evidence-schema-{key}", key in record)
    check("evidence-schema-version", record["schema_version"] == 1)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "a").write_bytes(b"0123456789abcdef-rest")
        (root / "b").write_bytes(b"0123456789abcdeX-rest")
        check("first-diff-offset",
              qualify_common.first_diff_offset(root / "a", root / "b") == 15)
        code, _, _, _ = run_cli(
            [sys.executable, str(ROOT / "scripts/qualification/"
                                 "reproducible_build_compare.py"),
             "--self-test"])
        check("repro-self-test-cli", code == 0)

        # Provenance is scanned statically from binary bytes; verification
        # never executes the artifact. Contradictory release manifests make
        # even byte-identical artifacts a mismatch rather than MATCH evidence.
        tree = "a" * 64
        marker = (f"0.1.0 (build=v1; source=rev1; tree={tree})").encode()
        left = root / "left-bin"
        right = root / "right-bin"
        payload = b"prefix\x00" + marker + b"\x00suffix"
        left.write_bytes(payload)
        right.write_bytes(payload)
        info = repro.describe_binary(left)
        check("repro-static-provenance-scan",
              info["version_parse"] == {"build_id": "v1",
                                        "source_revision": "rev1",
                                        "source_tree_sha256": tree}
              and info["provenance_scan"] == "static-bytes-no-execute")
        digest = qualify_common.sha256_file(left)
        man_a = root / "repro-a.json"
        man_b = root / "repro-b.json"
        man_a.write_text(json.dumps({"binary_sha256": digest,
                                     "source_revision": "rev1"}))
        man_b.write_text(json.dumps({"binary_sha256": digest,
                                     "source_revision": "rev2"}))
        record, code = repro.compare(str(left), str(right),
                                     str(man_a), str(man_b))
        check("repro-manifest-disagreement-mismatch",
              code == 1 and record["result"] == "mismatch"
              and record["details"]["sha256_match"] is True)
        man_b.write_text("{not json")
        record, code = repro.compare(str(left), str(right),
                                     str(man_a), str(man_b))
        check("repro-unreadable-supplied-manifest-blocked",
              code == 3 and record["result"] == "blocked")
        unreadable = root / "unreadable-bin"
        unreadable.write_bytes(b"binary")
        unreadable.chmod(0)
        try:
            record, code = repro.compare(str(left), str(unreadable))
            check("repro-unreadable-binary-blocked",
                  code == 3 and record["result"] == "blocked"
                  and any("unreadable" in reason
                          for reason in record["blocked_reasons"]))
        finally:
            unreadable.chmod(0o600)
        hash_code, hash_record, _, _ = run_cli(
            [sys.executable,
             str(ROOT / "scripts/qualification/reproducible_build_compare.py"),
             "hash", "--binary", str(left), "--manifest", str(man_b)])
        check("repro-hash-unreadable-supplied-manifest-blocked",
              hash_code == 3 and hash_record["result"] == "blocked")


def test_powerloss_pure_and_dm_stubbed():
    table = powerloss_drill.flakey_table("/dev/loop3", drop_writes=True)
    check("flakey-drop-table",
          table.endswith("flakey /dev/loop3 0 0 600 1 drop_writes"), table)
    table = powerloss_drill.flakey_table("/dev/loop3", drop_writes=False)
    check("flakey-passthrough-table",
          table.endswith("flakey /dev/loop3 0 1000000 0"), table)

    _, reasons = powerloss_drill.validate_work_root("/tmp/prod-drill")
    check("work-root-prod-refused", any("prod" in r for r in reasons))
    _, reasons = powerloss_drill.validate_work_root("relative/path")
    check("work-root-relative-refused", any("absolute" in r for r in reasons))
    _, reasons = powerloss_drill.validate_work_root("/etc/banyan")
    check("work-root-etc-refused", any("/tmp or /mnt/sde" in r for r in reasons))

    with tempfile.TemporaryDirectory() as tmp:
        stub = make_stub_banyan(tmp)
        items, backing = powerloss_drill.dm_preflight(
            str(stub), tmp, str(Path(tmp) / "wrong.img"),
            mapper_exists=lambda name: True,
            path_exists=lambda p: False)
        by_name = {p["name"]: p for p in items}
        check("dm-preflight-confirm-mismatch-unmet",
              by_name["confirm-loop-file-matches"]["ok"] is False)
        check("dm-preflight-mapper-busy-unmet",
              by_name["mapper-name-free"]["ok"] is False)
        check("dm-preflight-backing-name",
              backing.name == "banyan-dmflakey-backing.img")

        # Stubbed live sequencing: fake privileged tools on the run_cmd seam.
        calls = []
        real_run = powerloss_drill.run_cmd

        def fake_run(argv, timeout=None, input_text=None):
            argv = [str(a) for a in argv]
            calls.append(argv)
            if argv[0] == "losetup":
                return 0, "/dev/loop7\n", ""
            if argv[0] == "rm":
                return real_run(argv, timeout=timeout)
            if argv[0] in ("mkfs.ext4", "dmsetup", "mount", "umount"):
                return 0, "", ""
            if argv[0] == str(stub):
                # Model writes fsynced into the active drop window: the
                # device reports success but the object is absent after
                # the simulated remount. Sequences 3 and 6 are the
                # unledgered writes in the two-round fixture.
                if (len(argv) > 3 and argv[1] == "put"
                        and argv[3] in ("obj-3.bin", "obj-6.bin")):
                    return 0, "tx dropped\n", ""
                return real_run(argv, timeout=timeout)
            return 0, "", ""

        work = Path(tmp) / "banyan-dmflakey-work" / "banyan-dmflakey-backing.img"
        args = SimpleNamespace(banyan=str(stub), rounds=2)
        original = powerloss_drill.run_cmd
        powerloss_drill.run_cmd = fake_run
        try:
            details = powerloss_drill.run_dm_flakey_live(args, work)
        finally:
            powerloss_drill.run_cmd = original
        check("dm-stubbed-live-pass", details["verdict"] == "pass",
              str(details)[:400])
        check("dm-stubbed-acked-count", details["acked_checked"] == 4)
        check("dm-stubbed-drop-windows", details["drop_windows"] == [1, 2])
        check("dm-stubbed-fault-injection-observed",
              details["fault_injection_observed"] is True
              and details["dropped_still_present"] == []
              and details["dropped_put_failures"] == [])
        drops = [c for c in calls if "dmsetup" in c[0] and "load" in c
                 and any("drop_writes" in token for token in c)]
        resumes = [c for c in calls if "dmsetup" in c[0] and "resume" in c]
        suspends = [c for c in calls if "dmsetup" in c[0] and "suspend" in c]
        check("dm-stubbed-drop-loads-ran", len(drops) == 2)
        check("dm-stubbed-table-switches-resumed",
              len(suspends) == 4 and len(resumes) == 4,
              f"suspends={len(suspends)} resumes={len(resumes)}")
        drop_syncs = [c for c in calls if c[0] == "sync" and "-f" in c]
        check("dm-stubbed-drop-window-syncs-ran", len(drop_syncs) == 2)

        # Teardown is evidence-bearing too: a leaked mount/device must fail
        # even an otherwise passing drill, and setup failures must retain the
        # teardown rows instead of losing them with the exception.
        umount_calls = []

        def teardown_umount_fails(argv, timeout=None, input_text=None):
            argv = [str(a) for a in argv]
            if argv[0] == "umount":
                umount_calls.append(argv)
                if len(umount_calls) > 1:
                    return 1, "", "target is busy"
            return fake_run(argv, timeout=timeout, input_text=input_text)

        work2 = Path(tmp) / "teardown-case" / "banyan-dmflakey-work" / "banyan-dmflakey-backing.img"
        powerloss_drill.run_cmd = teardown_umount_fails
        try:
            teardown_details = powerloss_drill.run_dm_flakey_live(args, work2)
        finally:
            powerloss_drill.run_cmd = original
        check("dm-teardown-failure-fails-verdict",
              teardown_details["verdict"] == "fail"
              and teardown_details["teardown_ok"] is False)
        check("dm-teardown-workdir-preserved",
              any(row["step"] == "remove-script-created-work-dir"
                  and row["exit"] is None for row in teardown_details["teardown"]))

        def mkfs_fails(argv, timeout=None, input_text=None):
            argv = [str(a) for a in argv]
            if argv[0] == "mkfs.ext4":
                return 1, "", "synthetic mkfs failure"
            return fake_run(argv, timeout=timeout, input_text=input_text)

        work3 = Path(tmp) / "mkfs-case" / "banyan-dmflakey-work" / "banyan-dmflakey-backing.img"
        powerloss_drill.run_cmd = mkfs_fails
        try:
            failure_details = powerloss_drill.run_dm_flakey_live(args, work3)
        finally:
            powerloss_drill.run_cmd = original
        check("dm-setup-failure-keeps-teardown-evidence",
              failure_details["verdict"] == "fail"
              and "mkfs.ext4" in failure_details.get("error", "")
              and isinstance(failure_details.get("teardown"), list))

        # Unexpected non-OSError exceptions must also be converted into a
        # fail verdict with teardown evidence, not escape as a traceback.
        def unicode_fails(argv, timeout=None, input_text=None):
            argv = [str(a) for a in argv]
            if len(argv) > 1 and argv[1] == "get":
                raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "synthetic")
            return fake_run(argv, timeout=timeout, input_text=input_text)

        work4 = Path(tmp) / "unicode-case" / "banyan-dmflakey-work" / "banyan-dmflakey-backing.img"
        powerloss_drill.run_cmd = unicode_fails
        try:
            unicode_details = powerloss_drill.run_dm_flakey_live(args, work4)
        finally:
            powerloss_drill.run_cmd = original
        check("dm-unexpected-exception-keeps-evidence",
              unicode_details["verdict"] == "fail"
              and "synthetic" in unicode_details.get("error", "")
              and unicode_details.get("teardown_ok") is True)

        # If the fresh work dir cannot even be created (for example a race
        # or pre-existing path), teardown must not delete that directory.
        preexisting = Path(tmp) / "preexisting" / "banyan-dmflakey-work"
        preexisting.mkdir(parents=True)
        sentinel = preexisting / "sentinel"
        sentinel.write_text("keep")
        work5 = preexisting / "banyan-dmflakey-backing.img"
        powerloss_drill.run_cmd = fake_run
        try:
            mkdir_details = powerloss_drill.run_dm_flakey_live(args, work5)
        finally:
            powerloss_drill.run_cmd = original
        check("dm-workdir-creation-failure-preserves-directory",
              mkdir_details["verdict"] == "fail"
              and sentinel.read_text() == "keep")

    smartplug_text = (ROOT / "scripts/powercut_smartplug_drill.sh").read_text()
    check("smartplug-empty-ledger-fails-verify",
          "VERIFY_FAIL empty-ledger checked=0" in smartplug_text)
    check("smartplug-round-requires-new-ack",
          "acked_before_round" in smartplug_text
          and "no newly acknowledged commit" in smartplug_text)

    # Execute the embedded verifier heredoc against a stub banyan: an empty
    # ledger must be a verification failure even when doctor/verify pass.
    marker = "verify_script() {\n  cat <<'EOS'\n"
    start = smartplug_text.index(marker) + len(marker)
    end = smartplug_text.index("\nEOS\n", start)
    with tempfile.TemporaryDirectory() as smartplug_tmp:
        smartplug_root = Path(smartplug_tmp)
        verifier = smartplug_root / "smartplug-verify.sh"
        verifier.write_text(smartplug_text[start:end])
        verifier.chmod(0o755)
        fakebanyan = smartplug_root / "fake-banyan"
        fakebanyan.write_text(
            "#!/usr/bin/env bash\n"
            "case ${1:-} in doctor|verify) exit 0;; get) exit 1;; *) exit 1;; esac\n")
        fakebanyan.chmod(0o755)
        empty_ledger = smartplug_root / "empty-ledger.tsv"
        empty_ledger.write_text("")
        proc = subprocess.run([str(verifier), "vol", str(fakebanyan), str(empty_ledger)],
                              text=True, capture_output=True)
        check("smartplug-empty-ledger-verifier-fails",
              proc.returncode != 0
              and "empty-ledger checked=0" in proc.stdout + proc.stderr)

    code, record, _, _ = run_cli(
        [sys.executable, str(ROOT / "scripts/qualification/powerloss_drill.py"),
         "--mode", "dm-flakey", "--banyan", "/bin/true",
         "--work-root", "/tmp"])
    check("powerloss-dry-run-exit0", code == 0)
    check("powerloss-dry-run-result", record["result"] == "dry-run")
    check("powerloss-dry-run-blocks-on-confirm",
          any("confirm-loop-file" in r for r in record["blocked_reasons"]))


def test_restore_drill():
    script = str(ROOT / "scripts/qualification/restore_drill.py")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        stub = make_stub_banyan(root)
        backup = root / "backup"
        backup.mkdir()
        (backup / "VOLUME").write_text("stub")
        (backup / "fixture.txt").write_text("payload\n")
        dest = root / "restored"
        spec = {
            "banyan": str(stub),
            "source_mode": "local",
            "backup_path": str(backup),
            "destination": str(dest),
            "target_storage_label": "test storage (synthetic)",
            "key_custody": "internal",
            "expected_last_tx": 7,
            "expected_state_digest": "d1",
            "expected_volume_identity": "id1",
            "app_checks": [[sys.executable, "-c",
                            "import pathlib,sys; assert (pathlib.Path(sys.argv[1])/'fixture.txt').is_file()",
                            "{RESTORED}"]],
        }
        spec_path = root / "spec.json"
        spec_path.write_text(json.dumps(spec))
        evidence = root / "evidence.json"

        code, record, _, _ = run_cli(
            [sys.executable, script, "--spec", str(spec_path),
             "--evidence-out", str(evidence)])
        check("restore-dry-run", code == 0 and record["result"] == "dry-run")
        check("restore-dry-run-no-publish", not dest.exists())

        code, record, _, _ = run_cli(
            [sys.executable, script, "--spec", str(spec_path),
             "--i-know-this-writes", "--evidence-out", str(evidence)],
            {"BANYAN_RESTORE_DRILL_OK": "1"})
        check("restore-live-pass", code == 0 and record["result"] == "pass",
              json.dumps(record["details"])[:400])
        check("restore-live-published",
              (dest / "fixture.txt").read_text() == "payload\n")
        check("restore-live-rto-recorded",
              isinstance(record["details"]["restore_seconds"], (int, float)))
        check("restore-evidence-file", evidence.is_file())

        # Destination now exists -> live run must be blocked.
        code, record, _, _ = run_cli(
            [sys.executable, script, "--spec", str(spec_path),
             "--i-know-this-writes"], {"BANYAN_RESTORE_DRILL_OK": "1"})
        check("restore-existing-dest-blocked",
              code == 3 and record["result"] == "blocked")

        # Expected-field mismatch -> fail, nothing published, staging kept.
        bad_dest = root / "restored-bad"
        spec2 = {**spec, "destination": str(bad_dest), "expected_last_tx": 999}
        spec2_path = root / "spec2.json"
        spec2_path.write_text(json.dumps(spec2))
        code, record, _, _ = run_cli(
            [sys.executable, script, "--spec", str(spec2_path),
             "--i-know-this-writes"], {"BANYAN_RESTORE_DRILL_OK": "1"})
        check("restore-mismatch-fails", code == 1 and record["result"] == "fail")
        check("restore-mismatch-no-publish", not bad_dest.exists())
        check("restore-mismatch-staging-kept",
              Path(record["details"]["staging_path"]).is_dir())
        check("restore-rejects-relative-remote-path",
              not restore_drill.valid_remote_spec("host:relative/path")
              and restore_drill.valid_remote_spec("user@host:/srv/replica"))

        # A failed staging sync must fail before publish; a failed
        # post-publish parent sync must fail even though the rename happened.
        original_run_cmd = restore_drill.run_cmd
        try:
            def staging_sync_fails(argv, timeout=None, input_text=None):
                argv = [str(a) for a in argv]
                if argv[:1] == ["sync"] and len(argv) > 2 and ".staging." in argv[2]:
                    return 1, "", "sync failed"
                return original_run_cmd(argv, timeout=timeout)
            restore_drill.run_cmd = staging_sync_fails
            sync_dest = root / "restored-sync-fail"
            ok, details = restore_drill.execute_live(
                {**spec, "destination": str(sync_dest)})
            check("restore-staging-sync-failure-fails",
                  not ok and details["stage"] == "sync-staging"
                  and not sync_dest.exists())

            def publish_sync_fails(argv, timeout=None, input_text=None):
                argv = [str(a) for a in argv]
                if argv[:1] == ["sync"] and len(argv) > 2 and ".staging." not in argv[2]:
                    return 1, "", "parent sync failed"
                return original_run_cmd(argv, timeout=timeout)
            restore_drill.run_cmd = publish_sync_fails
            publish_dest = root / "restored-publish-sync-fail"
            ok, details = restore_drill.execute_live(
                {**spec, "destination": str(publish_dest)})
            check("restore-post-publish-sync-failure-fails",
                  not ok and details["stage"] == "post-publish-sync"
                  and publish_dest.exists())
        finally:
            restore_drill.run_cmd = original_run_cmd


def test_fault_matrix():
    check("netem-blackhole", fault_matrix.netem_args("blackhole")
          == ["netem", "loss", "100%"])
    check("netem-baseline-none", fault_matrix.netem_args("baseline") is None)
    check("netem-all-cases-known",
          all(fault_matrix.netem_args(c) is not None or c == "baseline"
              for c in fault_matrix.CASES))
    reasons = fault_matrix.iface_safety_reasons(
        "eth0", None, "default via 192.0.2.1 dev eth0 proto dhcp")
    check("netem-default-route-refused", len(reasons) == 2, str(reasons))
    reasons = fault_matrix.iface_safety_reasons(
        "eth0", "eth0", "default via 192.0.2.1 dev eth0 proto dhcp")
    check("netem-exact-confirm-does-not-override-route-refusal",
          len(reasons) == 1 and "default-route" in reasons[0])

    script = str(ROOT / "scripts/qualification/replication_fault_matrix.py")
    code, record, _, _ = run_cli(
        [sys.executable, script, "--iface", "banyan-q0",
         "--cmd", sys.executable, "-c", "pass"])
    check("netem-dry-run", code == 0 and record["result"] == "dry-run")

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        tc_log = root / "tc.log"
        tc_stub = root / "tc"
        tc_stub.write_text(
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> \"$TC_LOG\"\nexit 0\n")
        tc_stub.chmod(0o755)
        evidence = root / "evidence.json"
        code, record, _, err = run_cli(
            [sys.executable, script, "--iface", "banyan-q0",
             "--confirm-iface", "banyan-q0", "--cases", "baseline,blackhole",
             "--i-know-this-writes", "--assume-prereqs-met",
             "--evidence-out", str(evidence),
             "--cmd", sys.executable, "-c", "raise SystemExit(0)"],
            {"BANYAN_NETEM_OK": "1", "BANYAN_QUAL_TC": str(tc_stub),
             "TC_LOG": str(tc_log)})
        check("netem-stubbed-live-pass",
              code == 0 and record["result"] == "pass", err[:400])
        log = tc_log.read_text()
        check("netem-stubbed-apply-ran", "qdisc replace dev banyan-q0" in log)
        check("netem-stubbed-remove-ran", "qdisc del dev banyan-q0" in log)
        rows = {r["case"]: r["result"] for r in record["details"]["cases"]}
        check("netem-stubbed-rows", rows == {"baseline": "pass",
                                             "blackhole": "pass"})

    original_run_cmd = fault_matrix.run_cmd
    try:
        def removal_fails(argv, timeout=None):
            if "replace" in argv:
                return 0, "", ""
            if "del" in argv:
                return 1, "", "cannot delete qdisc"
            return 0, "workload ok\n", ""
        fault_matrix.run_cmd = removal_fails
        row = fault_matrix.run_case("tc", "banyan-q0", "loss-20", ["workload"], 10)
        check("netem-removal-failure-fails-case",
              row["result"] == "fail" and row["remove_exit"] == 1)

        def residual_netem(argv, timeout=None):
            if "replace" in argv:
                return 0, "", ""
            if "del" in argv:
                return 0, "", ""
            if "show" in argv:
                return 0, "qdisc netem 8001: root\n", ""
            return 0, "workload ok\n", ""
        fault_matrix.run_cmd = residual_netem
        row = fault_matrix.run_case("tc", "banyan-q0", "loss-20", ["workload"], 10)
        check("netem-residual-qdisc-fails-case",
              row["result"] == "fail" and row["remove_verify"] == "fail")

        delete_calls = []
        def apply_fails(argv, timeout=None):
            if "replace" in argv:
                return 1, "", "apply failed"
            if "del" in argv:
                delete_calls.append(argv)
            return 0, "workload ok\n", ""
        fault_matrix.run_cmd = apply_fails
        row = fault_matrix.run_case("tc", "banyan-q0", "loss-20", ["workload"], 10)
        check("netem-failed-apply-never-deletes",
              row["result"] == "fail" and delete_calls == [])

        # Residual netem must invalidate the supposedly clean baseline.
        def baseline_residual(argv, timeout=None):
            if argv[1:3] == ["qdisc", "show"]:
                return 0, "qdisc netem 8001: root\n", ""
            if argv[0] == "workload":
                return 0, "workload ok\n", ""
            return 0, "", ""
        fault_matrix.run_cmd = baseline_residual
        row = fault_matrix.run_case("tc", "banyan-q0", "baseline", ["workload"], 10)
        check("netem-baseline-residual-qdisc-fails-case",
              row["result"] == "fail" and row.get("baseline_clean") is False)
    finally:
        fault_matrix.run_cmd = original_run_cmd


def test_wl_backup_plans():
    healthy = {"healthy": True, "writer_locked": False, "bad_chunks": 0,
               "lag_transactions": 3, "source_last_tx": 10,
               "replica_last_tx": 7, "state_matches_source": False}
    check("promote-ready-when-fenced",
          wl_backup.assess_promotion(healthy, True, True) == [])
    blockers = wl_backup.assess_promotion(healthy, True, False)
    check("promote-blocks-unfenced", len(blockers) == 1
          and "fenced" in blockers[0])
    divergent = {**healthy, "same_height_state_divergent": True}
    check("promote-blocks-divergent",
          any("diverges" in b for b in
              wl_backup.assess_promotion(divergent, True, True)))
    locked = {**healthy, "writer_locked": True}
    check("promote-blocks-live-writer",
          any("live writer" in b for b in
              wl_backup.assess_promotion(locked, True, True)))

    service, timer = wl_backup.render_systemd_units(
        "dev", {"remote": "user@h:/srv/r", "banyan": "/bin/banyan",
                "state_dir": "/tmp/state percent%", "retry_delay": 2.5,
                "retry_max_delay": 20, "watch": 60,
                "adopt_unidentified_replica": True}, "hourly")
    check("timer-service-content", "ExecStart=" in service and "run dev" in service)
    check("timer-pins-resolved-settings",
          "--state-dir '/tmp/state percent%%'" in service
          and "--retry-delay 2.5" in service
          and "--retry-max-delay 20.0" in service
          and "--watch 0" in service
          and "--adopt-unidentified-replica" in service)
    check("timer-clears-fault-env",
          "Environment=BANYAN_VOLUME_FAULT=" in service
          and "Environment=BANYAN_ERASURE_FAULT=" in service
          and "Environment=BANYAN_ERASURE_SCAN_FAULT=" in service
          and "Environment=BANYAN_SSH_BINARY=ssh" in service)
    check("timer-timer-content", "OnCalendar=hourly" in timer
          and "banyan-backup-dev.service" in timer)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        home = root / "home"
        volume = home / "drives" / "dev" / "volume"
        volume.mkdir(parents=True)
        (volume / "VOLUME").write_text("stub")
        os.environ["WORLDLINE_HOME"] = str(home)
        remote = "user@backup-host:/srv/banyan/dev"
        original = wl_backup.run_banyan
        wl_backup.run_banyan = lambda banyan, args, timeout=0, key_file=None: (
            0, dict(healthy), "")
        try:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = wl_backup.main(
                    ["promote-plan", "dev", "--remote", remote,
                     "--old-primary-fenced"])
            payload = json.loads(out.getvalue())
            check("promote-plan-cli-ready", code == 0 and payload["ready"] is True)
            check("promote-plan-never-promotes", payload["promoted"] is False)
            check("promote-plan-recovery-point",
                  payload["recovery_point"]["lag_transactions"] == 3)

            out_dir = root / "units"
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = wl_backup.main(
                    ["timer-plan", "dev", "--remote", remote,
                     "--output-dir", str(out_dir)])
            payload = json.loads(out.getvalue())
            check("timer-plan-cli", code == 0 and len(payload["written"]) == 2)
            service_text = (out_dir / "banyan-backup-dev.service").read_text()
            check("timer-plan-cli-pins-volume-state-and-config-isolation",
                  f"--volume {volume}" in service_text
                  and "--no-config" in service_text
                  and "--state-dir" in service_text
                  and "Environment=BANYAN_SYNC_FAULT=" in service_text)
            out = io.StringIO()
            with contextlib.redirect_stdout(out), \
                    contextlib.redirect_stderr(io.StringIO()):
                code = wl_backup.main(
                    ["timer-plan", "dev", "--remote", remote,
                     "--output-dir", str(out_dir)])
            check("timer-plan-refuses-overwrite", code == 1)
        finally:
            wl_backup.run_banyan = original


def main():
    test_common_and_repro()
    test_powerloss_pure_and_dm_stubbed()
    test_restore_drill()
    test_fault_matrix()
    test_wl_backup_plans()
    print(f"QUALIFICATION PASS ({len(PASS)} checks)")


if __name__ == "__main__":
    main()
