# Banyan backup, restore, upgrade, and recovery runbook

This runbook covers Banyan volume format v1 and its backup-based rollback
policy. Every future release must read v1 volumes; the immutable fixture test
is part of the release gate. Keep an independent verified backup. This
compatibility promise does not establish suitability for a particular
workload or storage failure domain. Do not use Banyan as the only copy of
valuable data.

## Before first use

Record the exact Banyan binary version and SHA-256, the volume path, whether
the volume uses an internal or external encryption key, the key's independent
recovery location, and the filesystem/device hosting each copy. Keep at least
one backup outside the failure domain of the primary volume. A second path on
the same disk is not an independent backup.

Use `DataAndJournal` durability for persistent data. `Relaxed` is for
disposable workspaces and benchmarks. Do not assume a successful command
protects against a controller that lies about flushes, media loss, filesystem
bugs, or a whole-host failure.

For a volume created before `volume.id` existed, reconcile its lineage first
and run `banyan adopt-volume-id VOLUME` before relying on lineage checks for
backups or replicas. Never adopt two ambiguous copies independently.

## Create and verify a local backup

Set paths explicitly and use a destination separate from the source:

```sh
BANYAN=/opt/banyan/releases/v0.1.139/banyan
VOLUME=/srv/banyan/work
BACKUP=/mnt/backup-disk/banyan/work
KEY=/secure-keys/banyan-work.key # omit for internal-key volumes

"$BANYAN" --version
"$BANYAN" doctor "$VOLUME"
"$BANYAN" verify "$VOLUME"
"$BANYAN" backup "$VOLUME" "$BACKUP"
"$BANYAN" doctor "$BACKUP"
"$BANYAN" verify "$BACKUP"
"$BANYAN" inspect "$VOLUME"
"$BANYAN" inspect "$BACKUP"
```

For external-key volumes, pass the same key to every command that opens the
volume, and store the key separately from the backup:

```sh
"$BANYAN" --key-file "$KEY" doctor "$VOLUME"
"$BANYAN" --key-file "$KEY" backup "$VOLUME" "$BACKUP"
"$BANYAN" --key-file "$KEY" doctor "$BACKUP"
"$BANYAN" --key-file "$KEY" verify "$BACKUP"
```

The backup command coordinates with Banyan writers. It refuses to back up
the source itself or a parent/child path that could overlap it. For an
unmounted volume, use the ordinary command above. For a mounted volume, use
`backup VOLUME DESTINATION --live`; this uses the snapshot lock so each
mutation is wholly before or after the captured snapshot. Do not use ordinary
file-by-file `cp` or `rsync` on a live volume.

Treat `doctor` or `verify` errors and nonzero bad-chunk counts as a failed
backup. Preserve the previous known-good backup and investigate; do not run
`repair` as a generic recovery step. `repair` is only for the rebuildable
derived-state findings it documents and does not reconstruct missing user
data.

## Restore a local backup

Restore into a new, empty path. Keep the source backup untouched until the
restored copy has passed verification and application-level checks:

```sh
set -euo pipefail
BANYAN=/opt/banyan/releases/v0.1.139/banyan
BACKUP=/mnt/backup-disk/banyan/work
RESTORE=/srv/banyan/recovered-work
if [[ -e "$RESTORE" || -L "$RESTORE" ]]; then
  echo "restore destination already exists: $RESTORE" >&2
  exit 1
fi
mkdir -p -- "$(dirname -- "$RESTORE")"
STAGING=$(mktemp -d "${RESTORE}.staging.XXXXXX")
trap 'rm -rf -- "$STAGING"' EXIT
cp -a -- "$BACKUP"/. "$STAGING"/
sync -f "$STAGING"
"$BANYAN" doctor "$STAGING"
"$BANYAN" verify "$STAGING"
"$BANYAN" inspect "$STAGING"
# Run application-level checks against STAGING before publication.
if [[ -e "$RESTORE" || -L "$RESTORE" ]]; then
  echo "restore destination appeared during recovery: $RESTORE" >&2
  exit 1
fi
mv -T -- "$STAGING" "$RESTORE"
sync -f "$(dirname -- "$RESTORE")"
```

For external-key volumes, use `--key-file "$KEY"` on all three Banyan
commands. The secret key is not copied into an external-key backup. Losing the
key makes its encrypted chunks unreadable. Internal-key backups include
`capability.key`; protect them with the same access controls as the source.

Compare `head_tx`, `state_digest`, and `volume_id` from `inspect` against the
backup's recorded pre-incident output when available. Then exercise
application-specific reads on the restored volume before directing writers
to it. Do not point a production writer at it until the failed primary is
fenced off; this project does not automatically elect a replacement writer.

## SSH disaster-recovery replica

Asynchronous `replicate-ssh` publishes verified immutable generations; it is
not synchronous write acknowledgement. Check the replica before an incident:

```sh
"$BANYAN" status-ssh "$VOLUME" user@backup-host:/srv/banyan/work
```

Restore the currently published generation to a fresh local path:

```sh
set -euo pipefail
BANYAN=/opt/banyan/releases/v0.1.139/banyan
RESTORE=/srv/banyan/recovered-work
if [[ -e "$RESTORE" || -L "$RESTORE" ]]; then
  echo "restore destination already exists: $RESTORE" >&2
  exit 1
fi
"$BANYAN" restore-ssh user@backup-host:/srv/banyan/work "$RESTORE"
"$BANYAN" doctor "$RESTORE"
"$BANYAN" verify "$RESTORE"
```

For external-key volumes, provide both the local and remote key paths:

```sh
"$BANYAN" --key-file "$KEY" restore-ssh \
  user@backup-host:/srv/banyan/work "$RESTORE" \
  --remote-key-file /secure-keys/banyan-work.key
```

Restore refuses an existing destination and
publishes only after transfer, lineage, state, and chunk verification.
Keep the old primary fenced off before promoting or writing to a restored
copy. An asynchronous replica can be behind; record and accept its reported
recovery point before promotion.

## Upgrade and rollback

All future releases must be able to read v1 volumes. Rollback to an older
binary is supported by restoring the verified pre-upgrade backup and opening
that restored copy with the old binary. The old binary is not promised to read
the newer binary's modified volume. Follow this sequence for every upgrade:

1. Record the old binary's version and SHA-256; retain that exact executable.
2. Quiesce writers, or use `backup --live` for the pre-upgrade backup. Run
   `doctor`, `verify`, and `inspect` on source and backup, and preserve their
   output with the change record.
3. Copy the backup to a separate test path. Run the candidate binary's
   `doctor`, `verify`, and representative workload against that copy. The
   candidate release must pass the frozen v1 compatibility fixture included
   in the full release gate. Never qualify an upgrade by opening the only
   production volume first.
4. Schedule a maintenance window, fence all writers, take a final backup,
   then switch the executable using your platform's atomic deployment method.
   Keep the old binary and pre-upgrade backup unchanged.
5. Start one writer, check `doctor`/`inspect`, then run application-level
   read/write checks. Monitor errors and backup health before returning to
   normal use.
6. To roll back, stop and fence every new-version writer. Restore the
   pre-upgrade backup into a *new* path and open that copy with the retained
   old binary. Never point the old binary at the volume modified by the newer
   release; compatibility is guaranteed in the forward direction (future
   readers read v1), not for a newer on-disk state read by an older binary.

Keep the failed upgraded volume for diagnosis. Never overwrite the only
pre-upgrade backup during rollback.

## Incident triage

1. Stop new writes and fence the affected volume from other writers.
2. Preserve a byte-for-byte incident copy before repair attempts. Keep logs,
   binary version/hash, key-custody state, and `inspect`/`doctor` output.
3. Run `doctor` and `verify` against a copy first. `doctor` can report damaged
   volumes without mutating them; `repair` writes derived state and should
   only be run after reviewing its report and on a preserved copy.
4. Restore a verified backup to a fresh path. Keep the damaged original and
   backup until the restored data is accepted.
5. If the key is missing/wrong, manifests disagree, the journal is damaged,
   or replica states diverge, stop and preserve evidence. Do not delete
   coordination files, rewrite journal/slab files, or force failover based
   only on a timeout.

### Synchronous-replication incidents

- **Zombie old primary.** After `failover-ssh`, the old primary directory
  carries `replication.fenced`; writable opens refuse while it exists.
  Do not delete the marker to "revive" the old copy in place: reseed it
  from the promoted primary (verified generation copy) and remove the
  marker only on the reseeded copy. Read-only `inspect`/`doctor` on the
  fenced copy still works for evidence.
- **Commit-failure fencing.** If a writer reports a replication commit
  failure, its handle is fenced and refuses further replicated writes.
  The locally journaled transaction is durable on that copy only; treat
  the copy as diverged, preserve it for evidence, and reseed — do not
  promote it over the quorum-acknowledged head.
- **Replica-set reconfiguration.** Run `replication-claim --joint-begin`
  (with the new `--member` set) on reachable old-set replicas first,
  then mount the new primary with the new set. Startup refuses until a
  majority of the old set is epoch-fenced; a refusal naming the previous
  set means the transition is not yet installed on a reachable majority
  — finish the begin (or heal the partition), do not work around it by
  pointing the writer at fresh disjoint replicas. Upgrade all peers before
  using `--adopt-sync-membership`. Adoption also enters joint state. Until
  finalization, restarts require both majorities and further membership
  changes are blocked. Plan a maintenance window.
  1. Confirm the new primary has fenced both majorities and acknowledged
     writes. Never finalize a failed startup.
  2. Quiesce writers, cleanly unmount the primary and verify lease release.
     Keep all writers stopped. If a lease remains, wait for expiry and
     investigate any ongoing renewal. Never break a lease to finalize.
  3. On each joint replica run `banyan replication-claim "$volume" --joint-finalize`
     with one `--member` per destination in the exact new set. Skip replicas
     already bound to the plain new set. If interrupted, inspect membership
     again and resume only on replicas still joint.
  4. Wait for the standalone claims to expire (60 seconds by default),
     verify membership and lease state, then remount with the new set.
     Check replication health before resuming traffic.
- **Pruning.** Journal pruning refuses while a synchronous coordinator
  is installed on the handle. Prune only from a plain writable open
  after lagging replicas have caught up or been reseeded; pruned
  history cannot be frame-exported to a lagging replica afterwards.

## Recovery drill record

Run the synthetic CLI backup/restore drill against the exact release binary
before approving an upgrade or release:

```sh
scripts/backup_restore_smoke.sh /absolute/path/to/banyan
```

It tests internal-key and external-key local backup, restore to a fresh path,
doctor/verify, payload equality, and that external backups omit the operator
key. It uses temporary synthetic data; it is not a substitute for restoring
an actual deployment backup on the deployment's storage and key-custody path.

The key-custody and rollback drill exercises both binaries under a scrubbed
environment (no inherited Banyan state):

```sh
scripts/key_rollback_drill.sh /path/to/new/banyan /path/to/retained-old/banyan
```

It checks that missing, wrong, and retired keys fail closed for internal-key
and external-key custody, that `rotate-key` and `migrate-key` preserve data,
and the full rollback sequence above: old-binary pre-upgrade backup, new
binary reads and writes the v1 volume, restored backup opens under the old
binary with payload equality.

**Service environments must not inherit fault-injection variables.**
`BANYAN_VOLUME_FAULT`, `BANYAN_ERASURE_FAULT`,
`BANYAN_ERASURE_SCAN_FAULT`, `BANYAN_SYNC_FAULT`, and `BANYAN_SSH_BINARY`
are test-only hooks. Unset them in any daemon or supervisor environment that
launches `banyan`: a stray export can kill writers mid-commit (exit
137) or redirect SSH replication to an unintended binary.

For each drill, record the date, Banyan version/hash, source and backup
storage failure domains, key-recovery result, backup head transaction and
state digest, restore duration, verification output, application-level checks,
and observed recovery point. A backup that has never been restored is not a
demonstrated recovery path.

## Release-readiness boundary

Run the repository's repeatable local release gate on the intended build host
with the pinned Forge installation. A signed release needs an explicit
build id/tag — a bare run defaults to an `unsigned-local`/`unreleased`
build:

```sh
BANYAN_BUILD_ID=banyan-v0.1.162 BANYAN_RELEASE_TAG=banyan-v0.1.162 BANYAN_RELEASE_MODE=signed-release scripts/release_gate.sh
```

Set `BANYAN_RELEASE_KEY`, `BANYAN_RELEASE_ALLOWED_SIGNERS` and
`BANYAN_RELEASE_IDENTITY` as well (all three are required in
`signed-release` mode); add `BANYAN_RELEASE_PUBLISH=github` when
publishing.

It runs format check, Clippy with warnings denied, the default full test suite,
and a release build in sequence; logs and the binary SHA-256 are kept under
`/tmp`. The long adversarial fault/fuzz soak is a separate extended gate and
is not implied by this script.

The v1 backward-readability and backup-based rollback policy is declared in
[FORMAT.md](FORMAT.md) and enforced by the immutable fixture test. A
workload-specific support-envelope targets are ratified in
[REFERENCE.md](../REFERENCE.md#verification), but qualification against them
remains open. Production approval also requires qualification of the intended
workload and recovery objectives, plus power-loss and deployment-specific
restore drills under the target storage and key-custody conditions.
