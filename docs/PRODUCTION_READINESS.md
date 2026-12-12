# Production-readiness audit

Audit basis: repository state at v0.1.139 plus the operator documentation and
smoke tooling added in this pass. This is an engineering gate, not a claim
that any workload has been qualified.

## Qualification target selected for this pass

- Proxmox host: `192.0.2.2`; the tested guest is VM 100 at `192.0.2.9`.
- Guest: Ubuntu 24.04, Linux 6.8, x86_64, 8 vCPUs and 47 GiB RAM (observed live).
- Root filesystem: ext4 on LVM-backed Proxmox storage. The guest also has
  passed-through raw disks; they were not used or modified by qualification.
- Test and build commands ran inside that guest. Automated coverage includes
  the CLI and FUSE suites; this does not establish a service deployment shape,
  availability target, or protection against Proxmox-host failure.
- Compatibility policy confirmed by the maintainer: every future release
  reads v1 volumes; rollback restores a verified pre-upgrade backup and opens
  that copy with the old binary. The old binary is not promised to read a
  volume modified by a newer release. See [FORMAT.md](FORMAT.md) and
  [OPERATIONS.md](OPERATIONS.md).

Single-run relaxed-mode synthetic measurements on VM 100 using the final
release-code binary and 4 KiB files. The measurements were repeated after the
fixture-inclusive release gate; the later source-hash rebuild changes embedded
provenance only, not runtime code:

| Dataset | Ingest | Parallel reads | Query |
| --- | ---: | ---: | ---: |
| 10,000 files | 5,921 files/s (23.1 MiB/s) | 4,138 files/s (16.2 MiB/s) | 4,937 files/s |
| 100,000 files | 4,234 files/s (16.5 MiB/s) | 5,785 files/s (22.6 MiB/s) | 4,364 files/s |

These are aggregate throughput samples, not latency percentiles or durability
results. Each size was run once; no latency percentiles or repeated-run
variance were collected for these relaxed-mode runs. Availability, RPO/RTO, and
trust bounds remain unqualified.

Four high-entropy durable runs used a fresh local ext4 volume each
time: one writer committed 10,000 separate 4 KiB files with
`Durability::DataAndJournal`, while four reader threads fetched files as soon
as they were committed. Every run ended with 10,000 files and 40,960,000 bytes
verified, zero bad chunks, and a healthy `doctor` result. The reproducible
harness is [examples/qualify_durable_load.rs](../examples/qualify_durable_load.rs);
it refuses an existing volume path. Runs 1–3 used an out-of-tree copy against
the same AgentFS source and runtime dependency versions; only build-only `cc`
and `find-msvc-tools` lock entries differed. Run 4 used the checked-in harness
and the repository lockfile.

Run it on a fresh path with:

```sh
cargo run --release --example qualify_durable_load -- /tmp/agentfs-load --files 10000 --readers 4
```

| Run | Elapsed / durable writes | Write latency p50 / p95 / p99 / max | Concurrent-read latency p95 / p99 / max | Read samples |
| --- | ---: | ---: | ---: | ---: |
| 1 | 223.2 s / 44.8 writes/s | 4.56 / 90.67 / 97.62 / 383 ms | 0.123 / 3.04 / 189 ms | 1,564,478 |
| 2 | 237.4 s / 42.1 writes/s | 4.92 / 91.30 / 98.48 / 686 ms | 0.119 / 3.07 / 291 ms | 1,674,229 |
| 3 | 233.7 s / 42.8 writes/s | 4.69 / 91.32 / 99.00 / 391 ms | 0.121 / 3.15 / 293 ms | 1,617,663 |
| 4 | 225.1 s / 44.4 writes/s | 4.63 / 90.50 / 97.46 / 420 ms | 0.122 / 3.14 / 202 ms | 1,535,043 |

These four samples qualify only this one-writer/four-reader workload on the
selected VM. They do not cover sustained load, larger durable datasets,
concurrent writers, latency targets, or failure injection during active
durable writes. Treat the percentiles as observed results, not promised limits.

The harness now supports duration-based soaks with per-window metrics
(writes/s, write p99, RSS, slab bytes) and a threshold gate
(`--seconds`, `--window`, `--min-writes-per-s`, `--max-write-p99-ms`,
`--max-read-p99-ms`, `--max-rss-mib`, `--max-degradation`). A first 30-minute
windowed run committed 38,102 files (`/tmp/afs-soak1.log`, host
`user@192.0.2.9`) while the test suite ran concurrently: throughput opened at
34.9 writes/s and degraded to 14.7–23.4 writes/s (write p99 102→198 ms) as
host load rose, with RSS growing linearly to 82 MiB and zero corruption
(38,102/38,102 chunks verified, doctor healthy). A second 30-minute run under
light background load (39,013 files, `/tmp/afs-soak2.log`) reproduced the same
degradation curve (38.5→16.6 writes/s, p99 99→203 ms), which ruled out suite
contention and exposed a real defect: `apply_commit_parts` rescanned every
file in the worldline on each commit to count object references for hard-link
propagation, an O(files) cost per commit (O(files²) cumulative). `AFS_TIMING`
profiling confirmed only the apply bucket grew (0.26→6.2 ms at ~4.3k files).
The fix maintains a per-worldline `object_refs` index incrementally so commits
that touch unshared objects skip the namespace scan entirely; a follow-on
instrumented run shows apply flat at ~0.1–0.2 ms. Two post-fix soaks confirm
it end-to-end: a contended 30-minute run (`/tmp/afs-soak3.log`, 41,880 files)
whose window curve oscillated with host load instead of declining (final
window the fastest at 62.5 writes/s), and a light-load 30-minute run
(`/tmp/afs-soak4.log`, 85,066 files — 2.2× the pre-fix work in the same
interval) holding 42.9–51.5 writes/s across all windows with write p99 flat
at ~96–106 ms, passing every stated threshold (≥25 writes/s, p99 ≤250 ms,
read p99 ≤250 ms, RSS ≤512 MiB, degradation ≤1.5×). 85,066/85,066 chunks
verified, doctor healthy, zero corruption.
The broader-workload harness `examples/qualify_mixed_workload.rs` passed its
first run (4,000 small files at 252 ops/s, 3,000 metadata-churn ops at
158 ops/s, 1,000 commits across 4 concurrent worldlines at 88 ops/s,
256 MiB fill plus 800 occupancy churn cycles; verify clean, doctor healthy).

## Closed in this pass

- Added backup, restore, upgrade, rollback, and incident-triage procedures in
  [OPERATIONS.md](OPERATIONS.md).
- Added a synthetic internal-key and external-key CLI backup/restore drill in
  `scripts/backup_restore_smoke.sh`. It checks doctor, full chunk verification,
  restored payload equality, and external-key exclusion from backup.
- Added `scripts/release_gate.sh` to sequence format, Clippy, full default
  tests, release build, version, and SHA-256 recording on the designated build
  host. The test stage runs serially under `scripts/with_test_sshd.sh`, which
  starts a disposable loopback OpenSSH server with generated test keys and a
  high connection limit instead of sharing the build host's SSH daemon. The
  harness injects the SSH executable explicitly because Forge can replace
  `PATH`; its wrapper parses SSH options only before the destination so a
  remote command such as `mkdir -p` cannot be mistaken for an SSH port option.
- Fixed backup source/destination overlap detection to resolve existing
  symlink aliases and missing destination suffixes before comparing paths.
  Added `backup_rejects_symlink_aliases_of_source_volume`, which covers both
  source/destination alias directions and an aliased nested destination.
- Adopted the v1 backward-readability and backup-based rollback contract and
  added an immutable v1 volume fixture with a full-open/read/chunk-verification
  regression in `tests/core.rs`.
- The synthetic backup/restore drill passed against the current release binary
  for internal-key and external-key modes. It checks doctor, verification,
  restored payload equality, and external-key exclusion. It does not verify
  real deployment media or actual keys.
- A disposable writable FUSE mount on VM 100 passed create, write, fsync, read,
  rename, unlink, rmdir, unmount, and final volume verification. The test used
  a new temporary volume and mountpoint, then removed them; it did not use an
  existing mount or raw disk.
- Shell syntax, local documentation links, remote formatting, and Clippy pass.
- The focused symlink-alias regression passes on the remote build host.
- Remote formatting and Clippy (`-D warnings`) pass.
- Two earlier full-suite attempts exposed three failures. A later clean serial
  run established that the SSH-related failures came from test harness routing:
  the SSH wrapper mistook a remote `mkdir -p` argument for an explicit port,
  while the injected SSH client path was not being used by all child commands.
  The harness now exports and uses the client path explicitly and parses only
  SSH options preceding the destination. The focused remote alias and severed
  upload recovery tests pass with this correction.
- The fixture-inclusive release gate passed on `user@192.0.2.9` at
  `/tmp/agentfs-release-gate-v1-final-20261211`. Formatting, Clippy with
  `-D warnings`, focused backup-alias and provenance regressions, the full
  serialized test suites, release build, version output, and binary hash all
  passed. Results: library 29 passed; CLI 131 passed and 1 ignored; core 161
  passed and 1 ignored; FUSE 9 passed; doc tests 0. The long fault soak is
  intentionally ignored by default. The final-tree release binary and
  manifest are recorded under
  `/tmp/agentfs-release-gate-v1-final-20261211/final-artifact/` on the build
  VM; the manifest contains the source-tree and binary SHA-256 values.
- Added a 44-case crash/power-loss fault-injection matrix
  (`volume_crash_boundary_matrix` in `tests/core.rs`) that kills the writer
  process at ~24 env-gated durable boundaries and models power-cut aftermath
  (lost unflushed tails, mid-entry/frame tears, lost dentries and renames,
  resurfaced tmp files). Boundaries cover the shared commit path (slab,
  journal), segment rotation, checkpoint manifests, encryption-key rotation,
  recovery replay, journal prune, streaming ingest, replication
  prepare/commit/abort, and GC copy-forward. Every case asserts the stated
  invariants: acknowledged writes are never lost or corrupt; unacknowledged
  writes never resurrect, including no partial visibility; recovery is
  idempotent under mid-replay kills; and loss outside the crash model fails
  loud instead of silently rewinding state.
- The matrix exposed one real defect, now fixed at root: losing the newest
  journal segment with covering manifests previously rewound the head
  silently. A durable `journal.anchor` marker (newest segment id + CRC32,
  atomically renamed in the same directory-sync window as each rotation)
  makes that loss a loud `CorruptJournal` error on open. Pre-anchor volumes
  adopt a marker on writable open, preserving the v1 read promise and the
  frozen fixture. The format table in [FORMAT.md](FORMAT.md), the README
  layout, and the SSH replication include rules cover the new file.
- Mutation-tested the matrix: reordering the journal commit before slab
  append and disabling replay tx-contiguity were each caught by their
  designed cases. Verified correct-by-construction boundaries (volume-create
  entry sync, `volume.id` adoption, prune watermark-before-delete ordering)
  needed no hooks.
- Results on the remote build host: matrix 44/44; `forge fmt -- --check` and
  `forge clippy --all-targets -- -D warnings` clean; full serialized suite
  under `scripts/with_test_sshd.sh` green (lib 29; CLI 130+1 ignored with one
  load-flake erasure test re-verified in isolation; core 161+1 ignored;
  FUSE 9).
- Fixed a real commit-path defect the load qualification exposed: two
  identical-degradation soaks under different host load proved the slowdown
  was not contention; `AFS_TIMING` profiling isolated it to
  `apply_commit_parts` rescanning all files per commit to count object
  references for hard-link propagation. A per-worldline `object_refs` index
  now decides sharing per upsert so ordinary commits skip the namespace scan.
  Post-fix: apply instrumentation flat ~0.1–0.2 ms; a 30-minute threshold
  soak passed at 85,066 files / 47.3 writes/s with flat windows and p99
  (2.2× the pre-fix work in the same interval); 22 focused
  hard-link/exchange/merge/fork tests unchanged; full suite re-verified
  green (6 load-flake erasure failures re-verified green in isolation).
- Passed the first broadened-workload run of
  `examples/qualify_mixed_workload.rs` (24k files total: small-file ingest,
  rename/truncate/set-attr/delete churn, four concurrent writer worldlines,
  and a near-capacity fill with occupancy churn), with full verification and
  doctor checks clean.
- Added `scripts/key_rollback_drill.sh`, a clean-environment (`env -i`)
  key-custody and rollback drill run against the current release binary and a
  retained binary built from tag `agentfs-v0.1.138`. All 19 checks passed:
  missing, corrupt, and permissive-mode `capability.key` fail closed;
  missing `--key-file`, wrong, and retired external keys are rejected by the
  `key.meta` binding; `rotate-key` and `migrate-key` preserve data in both
  custody modes; and the documented rollback sequence completes end-to-end —
  pre-upgrade backup by the old binary, v1 read+write by the new binary, and
  the restored backup opening under the old binary with payload equality. The
  v0.1.138 binary also still reads the volume after the current binary added
  `journal.anchor`, beyond what the contract promises.

## Open release blockers

| Gap | Evidence | What closes it | Decision or evidence needed |
| --- | --- | --- | --- |
| New-format evolution | The v1 contract and rollback procedure are declared in [FORMAT.md](FORMAT.md) and [OPERATIONS.md](OPERATIONS.md); a frozen v1 fixture regression is implemented. | For each future on-disk version, add an explicit versioned encoding, immutable fixture, migration/reader tests, and preserve v1 reading. | This is a future release obligation, not a current qualification blocker. |
| Workload support envelope | Relaxed 10k/100k-file samples and three 10k-file durable single-writer/four-reader runs are recorded above, plus a 30-minute windowed soak that found and fixed a real commit-path O(files²) defect (`object_refs` index; apply now flat ~0.1 ms at ~4k files), and a mixed-workload pass (24k files: small-file, metadata-churn, four concurrent worldlines, near-capacity occupancy). | Define and publish an explicit support envelope; add crash/failure injection during load and larger durable datasets. | The measured profile still covers one writer and four readers at small-file sizes. Availability, RPO/RTO, trust model, latency limits, and service shape still need maintainer targets. |
| Real storage power-loss evidence | A 44-case matrix now injects process kills at every durable boundary and models power-cut aftermath (lost tails, tears, lost dentries/renames) on the selected VM's ext4; acknowledged-write durability, no uncommitted resurrection, idempotent replay, and loud out-of-model failure all verified. It still does not remove power from physical devices or validate controller flush behavior. | Repeat controlled power-cut testing on the supported storage stack and verify recovery/restore outcomes. | Requires the selected hardware/filesystem configuration and a safe test environment. |
| Deployment artifact provenance | This pass records build ID, source revision, source-tree hash, lockfile hash, compiler version, and binary hash in a manifest. Detached signing and verification now exist (`scripts/sign_release.sh`, `scripts/verify_release.sh`, OpenSSH `ssh-keygen -Y` in the `agentfs-release` namespace) and the release gate runs them when `AGENTFS_RELEASE_KEY`/`AGENTFS_RELEASE_ALLOWED_SIGNERS`/`AGENTFS_RELEASE_IDENTITY` are set; `scripts/signing_smoke.sh` passes 5/5 tamper-detection checks (manifest edit, wrong identity, untrusted key, binary mismatch all rejected). There is no CI/release workflow, reproducibility proof, or staged rollout, and no maintainer-held release key exists yet. Cargo package version remains `0.1.0` although the historical tag is `agentfs-v0.1.146`. | Automate reproducible signed artifacts and staged rollout/rollback. | A maintainer-held release signing key must be generated and kept: `ssh-keygen -t ed25519 -f agentfs-release-key -C agentfs-release`, with `releases@agentfs <pubkey>` distributed as the allowed_signers entry. Publishing credentials and the intended distribution/rollout target are not present in this repository and must be selected by the maintainer. |
| Deployment-specific recovery proof | The synthetic backup/restore drill and a 19-check clean-environment key/rollback drill (both custody modes, missing/wrong/retired keys, full rollback sequence with a real v0.1.138 binary) pass, but no drill against an actual deployment backup, key store, or target storage is evidenced here. | Restore a representative real backup into an isolated environment and validate the consuming application. | Requires a representative deployment and approval to use its backup/key path. |

### Persistent-format inventory

The compatibility contract must cover all persistent encodings, not just the
top-level marker. The detailed current inventory is in [FORMAT.md](FORMAT.md):

| Component | Current encoding evidence |
| --- | --- |
| Volume marker | Exact byte string `agentfs-volume-v1\n`. |
| Slabs | `AFSLAB01`, slab version 1; entry versions 1 (legacy raw bytes) and 2 (tagged compressed/encrypted payload). |
| Journal | Length/CRC-framed bincode `Event` values; variants and field order are tied to Rust/Serde declarations. |
| Journal head anchor | `journal.anchor` text file: decimal newest segment id plus a mandatory CRC32 line; rewritten by atomic rename inside each rotation's directory-sync window. Optional on read (absent or stale-low anchors are adopted/healed on the next successful writable open); a newest surviving segment below the anchored id, or any gap in segment ids, is a loud `CorruptJournal` error. |
| Checkpoint manifests | `AFSMFST` magic, manifest version 2, bincode payload with CRC trailer; derived state, with journal replay as source of truth. |
| Indexes/cache | Rebuildable derived encodings (`indexes/trigram.bin`, `indexes/compute.bin`) with CRC/version handling; not authoritative user data. |
| Prune watermark | `prune.watermark`: decimal pruned-through transaction plus CRC32 line. | Durable history-pruning bound; opens below it fail loudly. |
| Replication coordination | `replication.epoch`, `replication.lease`, `replication.membership`, `replication.prepare` on replica volumes. | Fencing/lease/membership/prepare state for synchronous replication. |
| Capability tokens and replication frames | Versioned payloads, separate from the volume marker, with bincode-based serialization. |

The v1 read guarantee is defined by [FORMAT.md](FORMAT.md) and the frozen
fixture. This table summarizes current implementation encodings covered by
that policy. Rollback remains backup-based; older binaries are not promised to
read volumes modified by newer releases.

## Current verdict

**Not production-ready for general use.** The v1 backward-readability and
backup-based rollback contract is now explicit and has a frozen regression
fixture. Workload bounds, hardware durability evidence, signed/reproducible
release artifacts, and deployment-specific restore proof remain open. The
workload and recovery objectives still need targets or measured qualification.

The next gates are to define the workload envelope and complete durable-mode
load, controlled storage-failure, and deployment-specific restore
qualification. The v1 compatibility and rollback policy is adopted; future
format changes must continue to pass the frozen fixture and add versioned
fixtures for new encodings.
