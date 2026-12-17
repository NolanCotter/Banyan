# Qualification harnesses

Practical, safe-by-default runners for the evidence gaps named in
[CONTAINMENT.md](../../docs/CONTAINMENT.md) (N3/N4/N7) and
[PRODUCTION_READINESS.md](../../docs/PRODUCTION_READINESS.md).
**A harness existing is not evidence.** Each runner records exactly
what it executed; anything it could not execute because a device,
host, deployment, or privilege was unavailable is recorded as
`blocked` with reasons, and the corresponding readiness claim stays
open until an operator runs the drill in the real environment and
keeps the evidence record.

## Shared contract

All runners are stdlib-only Python 3, dry-run by default, and emit one
JSON evidence record (schema in `qualify_common.py`):
`schema_version`, `kind`, `tool`, timestamps, host info, `result`
(`pass`/`fail`/`blocked`/`dry-run`/`match`/`mismatch`/`recorded`),
`prerequisites` (`{name, ok, detail}`), `blocked_reasons`, and
harness-specific `details`. Live mode always requires an explicit
`--i-know-this-writes` flag **and** a per-tool environment gate; there
are no interactive prompts. Exit codes: `0` pass/dry-run, `1` fail or
mismatch, `2` usage/refusal, `3` blocked (nothing executed).

| Runner | Gap | Live gate |
| --- | --- | --- |
| `reproducible_build_compare.py compare/hash/--self-test` | independent release reproducibility | none (read-only) |
| `powerloss_drill.py --mode process-kill/dm-flakey/hypervisor/smartplug` | controlled power-loss drills (N4) | `BANYAN_POWERDRILL_OK=1` |
| `restore_drill.py --spec SPEC.json` | deployment-specific restore drills | `BANYAN_RESTORE_DRILL_OK=1` |
| `replication_fault_matrix.py` | tc/netem replication fault matrix (N3) | `BANYAN_NETEM_OK=1` |
| `wl_backup.py promote-plan / timer-plan` (in `../wl_backup.py`) | backup promotion/fencing + scheduling workflow | plan-only; never promotes |

Hermetic tests (no root, no devices, no network, no build):
`python3 tests/qualification_harnesses.py` (plus each runner's
`--dry-run`/`--help`/`--list-cases`/`--self-test` paths).

## Reproducible-build comparison

```sh
# Two clean builds of the same tag with identical BANYAN_BUILD_ID /
# BANYAN_SOURCE_REV / BANYAN_SOURCE_TREE_SHA256 inputs (build.rs
# embeds all three), then:
scripts/qualification/reproducible_build_compare.py compare \
  --binary-a /path/to/A/banyan --binary-b /path/to/B/banyan \
  --manifest-a /path/to/A/banyan-build-manifest.json \
  --manifest-b /path/to/B/banyan-build-manifest.json \
  --evidence-out /path/to/repro-evidence.json
```

`MATCH` requires identical SHA-256 and no contradictory provenance or
manifest evidence (manifest comparison ignores only the non-embedded
`built_at_utc`). Provenance is scanned statically from binary bytes; the
script never executes the artifacts being compared and never builds
anything.

## Power-loss drills

```sh
# Dry-run (default): prerequisites + plan as evidence, nothing touched.
scripts/qualification/powerloss_drill.py --mode dm-flakey \
  --banyan /path/to/banyan --confirm-loop-file /tmp/banyan-dmflakey-work/banyan-dmflakey-backing.img

# Live dm-flakey (root; fresh loop file under /tmp or /mnt/sde only):
BANYAN_POWERDRILL_OK=1 scripts/qualification/powerloss_drill.py \
  --mode dm-flakey --banyan /path/to/banyan \
  --confirm-loop-file /tmp/banyan-dmflakey-work/banyan-dmflakey-backing.img \
  --i-know-this-writes --rounds 3 --evidence-out /path/to/evidence.json

# Hypervisor hard cut: operator helper with on|off|state contract
# (e.g. virsh destroy wrapper), guest is a sacrificial ssh DUT:
BANYAN_POWERDRILL_OK=1 scripts/qualification/powerloss_drill.py \
  --mode hypervisor --dut user@guest --guest-ctl /path/to/vm-ctl \
  --i-know-this-writes --evidence-out /path/to/evidence.json
```

`smartplug` and `process-kill` modes delegate unchanged to
`powercut_smartplug_drill.sh` / `powercut_drill.sh`. dm-flakey mode
operates only on a loop file it creates itself in a fresh
`banyan-dmflakey-work` directory under `--work-root` (that absolute
backing-file path must be named back via `--confirm-loop-file`), and
always tears down (umount/dm-remove/loop-detach) in a `finally` before
removing only that script-created directory. A run passes only when writes
durable-acked before the window survive and a durable write made inside the
drop window is absent after remount, so a no-op fault-injection path cannot
silently produce a pass.

## Deployment restore drill

Copy `restore_drill_template.json`, fill in one deployment's real
values (source backup or SSH replica, fresh destination, target
storage label, key custody, expected fields, application checks),
then dry-run first. Live mode restores to a staging sibling, verifies
with `banyan`, runs the app checks against staging, and publishes by
rename only after everything passes; failures preserve staging.
External key files are existence-checked only — never read, copied,
or written into evidence.

## Replication fault matrix (tc/netem)

```sh
scripts/qualification/replication_fault_matrix.py --list-cases
# Live: root, dedicated test veth/interface, workload runs once per case.
BANYAN_NETEM_OK=1 scripts/qualification/replication_fault_matrix.py \
  --iface banyan-q0 --confirm-iface banyan-q0 --i-know-this-writes \
  --evidence-out /path/to/evidence.json \
  --cmd scripts/with_test_sshd.sh scripts/sync_ssh_e2e.sh /path/to/banyan
```

Cases: baseline, delay, delay+loss, loss, reorder, duplicate, rate,
blackhole (100% loss). Without privileges, `tc`, the interface, or the
exact `--confirm-iface` match, cases are `blocked` and nothing is
applied. Default-route interfaces are refused even with exact
confirmation; use a dedicated test interface/veth. Each case passes only
when the workload passes and the qdisc it applied is both deleted and
verified absent afterwards. This is kernel-level evidence the
ssh-delay-relay drill cannot provide; neither substitutes for the other.

## Backup scheduling / promotion / fencing

See [BACKUP_WORKFLOW.md](BACKUP_WORKFLOW.md). In short:
`wl_backup.py timer-plan` renders systemd units for scheduled
one-shot backups (print/write only, never installs), and
`wl_backup.py promote-plan --old-primary-fenced` prints a tested
promotion checklist with the accepted recovery point — it never
promotes, fences, or deletes anything itself (no automatic election,
CONTAINMENT N5).
