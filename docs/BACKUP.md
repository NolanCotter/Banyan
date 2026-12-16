# Forkweave offsite backup

`forkweave backup` replicates a Forkweave drive's volume to an offsite SSH
destination, incrementally, with retries, a recorded job status, and a
verified restore into a fresh path. Implementation: `scripts/wl_backup.py`
(dispatched as `wl_backup.main(argv)` with `argv` excluding `backup`; it
prints one JSON object to stdout and returns the exit code). All byte
movement and verification are done by the existing engine commands
`afs replicate-ssh`, `afs status-ssh` and `afs restore-ssh` (see
[OPERATIONS.md](OPERATIONS.md#ssh-disaster-recovery-replica)). This wrapper
adds drive resolution, configuration, retry/backoff, background execution
and job state; it never opens a volume writable and never copies volume
files itself.

## Safety model

- **Immutable generations.** Each successful round publishes a new remote
  generation and atomically switches the destination symlink, after remote
  `doctor` verification. Unchanged rounds verify and skip
  (`"skipped_unchanged": true`). Retention (`--keep-generations N`) prunes
  only after a verified publication and always keeps the new generation.
- **Writer lock is respected.** Rounds open the source read-only. While the
  drive daemon is running the engine coordinates through `snapshot.lock`,
  pausing writers only for the transfer; the attempt record stores
  `writer_locked` from `afs inspect`. `--require-quiesced` refuses (and
  retries) while the writer lock is held — use it when the drive must be
  stopped first (`forkweave stop <drive>`). This wrapper never takes,
  breaks or removes `writer.lock`.
- **Lineage.** The engine refuses a remote generation whose `volume.id`
  does not match the source, a mutated published generation, or a
  same-height divergence. `--adopt-unidentified-replica` relaxes this only
  for legacy replicas with no identity; verify ownership before using it.
- **Restore is fresh-only.** `restore` refuses any existing destination
  (checked before the first attempt and before every retry), runs the
  engine restore (which verifies lineage, state and every chunk before
  publishing), then re-checks the result locally with `doctor`, `verify`
  and `inspect`, comparing `last_tx`, `state_digest` and `volume_identity`
  with the restore report and, when the source drive is present, with the
  source volume. A failed post-check leaves the restored directory in
  place, untouched, and reports failure — never delete it blindly.

## Commands

```sh
# One-shot (or watched) replication of drive "dev"
forkweave backup run dev --remote user@backup-host:/srv/agentfs/dev
forkweave backup dev --remote user@backup-host:/srv/agentfs/dev   # bare = run

# Detached background job; returns immediately with pid + state/log paths
forkweave backup run dev --remote user@backup-host:/srv/agentfs/dev --background

# Repeat rounds forever (foreground or background)
forkweave backup run dev --remote user@backup-host:/srv/agentfs/dev --watch 3600

# Status: live replica health/lag plus the recorded local job
forkweave backup status dev --remote user@backup-host:/srv/agentfs/dev
forkweave backup status dev --no-live --remote user@backup-host:/srv/agentfs/dev

# Verified restore of the published generation to a fresh path
forkweave backup restore dev /srv/agentfs/recovered-dev \
  --remote user@backup-host:/srv/agentfs/dev
```

Exit codes: `0` success; `1` failure (job failed / replica unhealthy /
invalid configuration); `2` usage error. `status` exits `0` when the
replica is clean even if it lags the source (asynchronous replication);
read `lag_transactions` and `state_matches_source` in the JSON. It exits
`1` on a mutated published generation, same-height divergence, a
writer-locked published generation, bad chunks, or an `status-ssh` error.

Restore does **not** promote the copy or fence the old primary. Keep the
old primary fenced off before directing writers at `recovered-dev`; see
the incident section of [OPERATIONS.md](OPERATIONS.md#incident-triage).

## Options

Shared: `--remote`/`--to` `[user@]host:/absolute/path` (required unless
supplied by config), `--config PATH`, `--afs PATH` (default: sibling
`afs`, then `$WORLDLINE_AFS`, then `PATH`), `--volume PATH` (override the
resolved `drives/<drive>/volume`), `--remote-afs PATH` (engine default
`$HOME/.local/bin/afs`), `--key-file` / `--remote-key-file` (both or
neither, exactly as the engine requires), `--ssh-port`, `--identity-file`,
`--state-dir`, `--timeout SECONDS` per attempt (`0` = none),
`--retries N` (additional attempts, default 2), `--retry-delay SEC`
(default 5) and `--retry-max-delay SEC` (default 300) for exponential
backoff `delay, 2·delay, 4·delay, …` capped at the max.

`run` adds: `--background`/`-b`, `--watch SECONDS`, `--keep-generations N`,
`--require-quiesced`, `--adopt-unidentified-replica`.
`status` adds: `--no-live`. `restore` takes positional `drive` and
`fresh-path` plus the shared options (retries apply only while the fresh
path still does not exist).

### Configuration file

`--config PATH`, else `$WORLDLINE_BACKUP_CONFIG`, else
`$FORKWEAVE_HOME/backup-config.json` when present. JSON object; unknown
keys are rejected. Keys mirror the flags (`remote` or `to`, `remote_afs`,
`key_file`, `remote_key_file`, `ssh_port`, `identity_file`,
`keep_generations`, `retries`, `retry_delay`, `retry_max_delay`,
`timeout`, `watch`, `require_quiesced`, `adopt_unidentified_replica`,
`afs`, `state_dir`). Flags override the file. `volume` remains a
per-run/per-drive CLI option rather than a shared config key. `run --no-config`
ignores config files entirely; generated systemd units use it after pinning
the render-time settings explicitly.

```json
{
  "remote": "user@backup-host:/srv/agentfs/dev",
  "remote_afs": "$HOME/.local/bin/afs",
  "keep_generations": 7,
  "retries": 3,
  "retry_delay": 10,
  "retry_max_delay": 600,
  "timeout": 3600
}
```

Environment: `FORKWEAVE_HOME` (same meaning as the `forkweave` CLI),
`WORLDLINE_AFS`, `WORLDLINE_BACKUP_CONFIG`. The child `afs` inherits the
caller's environment — service units must **not** export the test-only
fault variables (`AGENTFS_VOLUME_FAULT`, `AGENTFS_ERASURE_FAULT`,
`AGENTFS_ERASURE_SCAN_FAULT`, `AGENTFS_SYNC_FAULT`, `AGENTFS_SSH_BINARY`)
except the deliberate loopback test harness, which sets `AGENTFS_SSH_BINARY`
itself.

## Background jobs and state

`--background` writes a job spec and spawns a detached worker
(`start_new_session`, stdio to the job log). Starting a second background
job for a drive while one is alive is refused. State lives in
`$FORKWEAVE_HOME/backup-state/<drive>/` (`--state-dir` overrides):

- `state.json` — updated atomically (tmp file + fsync + rename) on every
  transition: `status` (`running`/`retrying`/`succeeded`/`failed`), `pid`,
  `started_at`/`updated_at`, per-attempt records (times, `writer_locked`,
  healthy flag, engine report or error, stderr tail), `rounds`,
  `last_report`, `last_error`, and the resolved `config`.
- `job-spec.json` — the resolved settings the worker was launched with.
- `job.log` — worker stdout/stderr.

Foreground runs write the same state file. `status` merges the local
record with a live `status-ssh` report (or skips the network with
`--no-live`) and reports `job_alive` by pid (with a `/proc` cmdline check
against pid reuse). A worker killed by signal leaves its last state
behind; the next run overwrites it. There is no built-in scheduler:
drive the cadence with `--watch`, or a cron/systemd timer calling
`forkweave backup run <drive> --background`.

## Retry semantics

Only replication/restore attempts are retried, with the backoff above.
Preflight failures are not retried: unknown/invalid drive, missing
volume, malformed destination, unpaired key options,
`--keep-generations 0`, or an existing restore destination. A round whose
report is unhealthy, has bad chunks, or still lags the captured source
head counts as a failed attempt. `replicate-ssh` is safe to re-run after
any failure: it never overwrites a newer published generation and skips
unchanged rounds.

## Restore drill

```sh
forkweave backup restore dev /srv/agentfs/recovered-dev \
  --remote user@backup-host:/srv/agentfs/dev
afs doctor /srv/agentfs/recovered-dev
afs verify /srv/agentfs/recovered-dev
```

Record the restore JSON (`last_tx`, `state_digest`, `volume_identity`,
chunk counts) with the drill. Then run application-level checks against
the restored path before promoting it, per OPERATIONS.md.

Automated evidence:

```sh
python3 tests/worldline_backup.py                 # hermetic stub-engine mode
scripts/with_test_sshd.sh python3 tests/worldline_backup.py --real /path/to/afs
```

The stub mode covers retry exhaustion, backoff-recorded attempts,
background completion, config precedence, writer-lock refusal, and
restore refusal/identity mismatch. The real mode runs first/incremental/
unchanged rounds, a background round, status, and a verified fresh
restore with payload equality over a loopback sshd, against a synthetic
volume in a temporary `FORKWEAVE_HOME`.

## Limitations

- Asynchronous only: the replica can lag the source; there is no
  synchronous write acknowledgement here (that is `mount --sync-ssh` +
  `failover-ssh`, a separate operator decision).
- `--timeout` kills the local `afs` child on expiry. A transfer killed
  mid-round can leave an unpublished remote generation directory; the
  next round publishes a fresh generation and retention pruning applies
  after success. No published generation is ever modified.
- Background state and logs are on the local host, not replicated. Losing
  the host loses the job record (the remote generations remain).
- One background job per drive at a time (enforced at launch); foreground
  runs are not mutually excluded beyond the engine's own remote
  publication serialization and snapshot lock.
- Source and replica must both be reachable by the same `afs` build
  family; upgrade the remote `afs` ahead of relying on new flags. Key
  custody is unchanged: external keys stay outside the volume/replica,
  internal-key replicas carry `capability.key` and must be protected like
  the source.
- A drive created before `volume.id` existed needs lineage reconciliation
  (`afs adopt-volume-id`) before first replication; the wrapper does not
  adopt identities implicitly.
