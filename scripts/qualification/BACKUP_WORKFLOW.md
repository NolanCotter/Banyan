# Backup scheduling, promotion, and fencing — operator workflow

This complements [BACKUP.md](../../docs/BACKUP.md) (engine contract for
`forkweave backup`) and the incident triage in
[OPERATIONS.md](../../docs/OPERATIONS.md). It covers the three
operational decisions `wl_backup.py` deliberately does not automate:
**when** backups run, **whether** a replica may be promoted, and
**how the old primary stays fenced**. There is no automatic election
anywhere (CONTAINMENT N5): every promotion below is an operator
decision recorded with its recovery point.

## 1. Scheduling backups

`wl_backup.py` is one-shot by design (`run`, optionally `--background`
or foreground `--watch`). Schedule the cadence outside the process:

```sh
# Render units (print-only; nothing is installed):
forkweave backup timer-plan dev --remote user@backup-host:/srv/agentfs/dev \
  --on-calendar hourly
# Or write the files (refuses to overwrite existing files):
forkweave backup timer-plan dev --remote user@backup-host:/srv/agentfs/dev \
  --on-calendar '*-*-* 02:00:00' --output-dir ~/.config/systemd/user
systemctl --user daemon-reload
systemctl --user enable --now forkweave-backup-dev.timer
systemctl --user list-timers forkweave-backup-dev.timer
```

Guidance:

- Prefer a timer (or cron) over a permanently resident `--watch`
  process: one-shot rounds leave clean state (`state.json` per drive)
  and survive reboots without supervising a daemon.
- Keep job state on the host that runs the timer; it is not replicated
  (BACKUP.md "Limitations"). Alert on `forkweave backup status <drive>`
  exiting non-zero, not on exit 0 with growing `lag_transactions` —
  `status` exits 0 for a healthy-but-lagging replica; read the lag.
- Rendered units pin the resolved backup settings into `ExecStart`
  (volume path, state directory, retry delays, timeout, remote/key/SSH
  options, adoption/quiesce flags, and `--watch 0` because the timer owns
  the cadence). They invoke `run --no-config`, so later edits to the
  operator's config file cannot silently change a rendered unit; regenerate
  the unit after changing backup intent. They also clear the test-only
  `AGENTFS_VOLUME_FAULT`, `AGENTFS_ERASURE_FAULT`,
  `AGENTFS_ERASURE_SCAN_FAULT`, and `AGENTFS_SYNC_FAULT`
  variables and pin `AGENTFS_SSH_BINARY=ssh` so a user-manager environment
  cannot inject a test shim into scheduled backups.
- For local (non-SSH) backups there is no scheduler in the engine:
  drive `afs backup` from the same timer pattern, and verify with a
  restore drill (below) on the cadence your recovery objective needs.

## 2. Promotion checklist (async replica → primary)

`promote-plan` checks the live replica and prints the verdict; it
never promotes, fences, or deletes anything:

```sh
# Before the old primary is fenced, this lists the fence as a blocker:
forkweave backup promote-plan dev --remote user@backup-host:/srv/agentfs/dev

# After you have stopped/fenced the old primary's writers:
forkweave backup promote-plan dev --remote user@backup-host:/srv/agentfs/dev \
  --old-primary-fenced
```

Exit 0 (`"ready": true`, `"promoted": false`) means: published replica
healthy, not mutated, not same-height-divergent, no bad chunks, lag
known, and you asserted `--old-primary-fenced`. Then, in order:

1. **Fence first.** Stop/unmount writers on the old primary; for
   sync-SSH sets, `failover-ssh` fencing (epoch claims + the
   `replication.fenced` marker) is the mechanism — see OPERATIONS.md.
   Never delete `replication.fenced` or coordination files to "revive"
   a diverged copy; reseed it from the promoted copy instead.
2. **Accept the recovery point.** An async replica may lag. Record
   `lag_transactions` and the replica `last_tx`/`state_digest` from the
   plan output as the accepted data-loss bound in the incident record.
3. **Restore to a fresh path** (never over the old primary):
   `forkweave backup restore dev <fresh> --remote ...`, or
   `scripts/qualification/restore_drill.py` for a spec-driven drill
   with application checks before publication.
4. **Verify, then check the application** against the restored copy.
5. **Point writers at the restored copy.** Keep the old primary fenced
   until it is reseeded from the promoted head and revalidated.

## 3. Fencing rules (all promotion paths)

- A timeout is not proof the old writer is dead. Fencing evidence is:
  writers stopped, writer lock free, and (sync-SSH) epoch fencing
  held by a majority plus the `replication.fenced` marker where
  applicable.
- Restores publish only into fresh paths; a failed verification leaves
  the restored directory untouched for inspection — do not promote it
  and do not delete it blindly (BACKUP.md "Safety model").
- External keys stay outside volumes and replicas. A promotion drill
  that cannot present the correct external key must stop at
  verification, not fall back to an internal key.

## 4. Evidence to keep per drill/promotion

Date, binary version + SHA-256, source/replica paths and failure
domains, key-custody mode (never key material), `last_tx` /
`state_digest` / `volume_identity`, lag accepted, restore duration,
`doctor`/`verify` results, application-check results, and the
`promote-plan` JSON. Feed these records to the readiness audit; a
synthetic smoke (`backup_restore_smoke.sh`, marked
`"evidence_class": "synthetic"` when `AGENTFS_SMOKE_EVIDENCE` is set)
does not substitute for any of the above.
