# Production-readiness work checkpoint

## Goal and current status

Goal: qualify Banyan for production use. **Not achieved.** The v1
backward-readability + restore-only-rollback policy is **adopted**
(maintainer-ratified, decision brief §1 option (a)) and its machinery is
implemented and tested: frozen v1 fixture in the core suite; rollback =
verified pre-upgrade backup opened with the old binary, or `restore-ssh`
into a fresh volume — never in-place. Supported scope is likewise
ratified: Linux + FUSE 3 + ext4-family backing store only.

The target is Proxmox VM 100 (`192.0.2.9`) on host `192.0.2.2`, running Ubuntu
24.04/Linux 6.8/x86_64 with ext4 on LVM-backed storage. Workload limits and
physical durability qualification remain open.

## Completed engineering work

- Added backup/restore, upgrade/rollback, and incident-response procedures in
  [OPERATIONS.md](OPERATIONS.md), plus a synthetic internal-key/external-key
  backup/restore drill.
- Fixed backup path-overlap checks to resolve symlink aliases and added a
  focused regression test.
- Added build ID, source revision, and source-tree hash to `banyan --version`;
  added a machine-readable release manifest, serialized the test harness, and
  isolated loopback SSH with a test-only ephemeral server in the release gate.
- Added the persistent-format inventory and v1 compatibility contract in
  [FORMAT.md](FORMAT.md), with a frozen v1 volume fixture and regression test
  that opens it, reads its file, and verifies its chunk.
- Fixed the isolated SSH test wrapper to use its explicit client path and only
  parse SSH options before the destination.
- Built a 44-case crash/power-loss fault-injection matrix
  (`volume_crash_boundary_matrix` in `tests/core.rs`). Env-gated hooks
  (`BANYAN_VOLUME_FAULT`/`_N`) kill the writer process at ~24 durable
  boundaries covering the shared commit path (slab write/tear, slab sync,
  journal frame write/tear/sync), journal rotation pre/post directory sync,
  checkpoint manifests (tmp/sync/rename/dentry loss), encryption-key stage and
  activation, mid-replay and pre-tail-truncate recovery points, journal prune
  (watermark rename, mid-delete), streaming ingest, replication
  prepare/commit/abort record handling, and GC copy-forward (new-slab dirsync,
  mid-delete). Each case kills at the boundary, applies a modeled power-cut
  transform (lost tail, mid-entry tear, lost dentry/rename, resurfaces tmp
  residue), reopens, and asserts the invariants: acknowledged writes are never
  lost or corrupt, unacknowledged writes never resurrect (no partial
  visibility), replay is idempotent, and out-of-model loss fails loud.
- The matrix found one real consistency bound, now closed: losing a volume's
  newest journal segment together with covering manifests previously rewound
  the head silently. A durable `journal.anchor` file (newest segment id +
  CRC32, rewritten inside the same unsynced-rename window at each rotation so
  one directory sync commits both entries) now makes that loss a loud
  `CorruptJournal` error on open. Absent anchor files are adopted on writable
  open, so v1 volumes and the frozen fixture remain readable; the file rides
  SSH-replication includes and flat-directory backups.
- Mutation-checked the matrix itself: inverting slab/journal write order was
  caught by `slab-written/page-cache` (uncommitted write resurrected);
  removing replay tx-contiguity enforcement was caught by
  `journal/middle-segment-gap-is-loud`. Both mutations reverted after
  confirmation.
- Added OpenSSH detached-signature release machinery:
  `scripts/sign_release.sh` signs the gate manifest (`ssh-keygen -Y`,
  `banyan-release` namespace), `scripts/verify_release.sh` checks the
  signature via allowed_signers plus the binary hash, and
  `scripts/signing_smoke.sh` proves tamper detection (5/5: manifest edit,
  wrong identity, untrusted key, and binary mismatch all rejected). The gate
  runs sign/verify when `BANYAN_RELEASE_KEY`,
  `BANYAN_RELEASE_ALLOWED_SIGNERS`, and `BANYAN_RELEASE_IDENTITY` are set.
  [v0.1.161](https://github.com/NolanCotter/banyan/releases/tag/banyan-v0.1.161)
  shipped with a signed manifest. The downloaded binary matched the manifest
  and both installations passed a write, read and health check. Keep an
  independently trusted copy of the signer list for verification.
- Added `scripts/key_rollback_drill.sh`: a clean-environment (env -i) key and
  rollback drill taking the current and retained previous-release binaries.
  It asserts fail-closed behavior for missing/corrupt/permissive-mode
  `capability.key`, missing `--key-file`, wrong and retired external keys;
  `rotate-key`/`migrate-key` data preservation in both custody modes; and the
  OPERATIONS.md rollback sequence end-to-end with a binary built from tag
  `banyan-v0.1.138`.

## Latest verification evidence

The key/rollback drill passed 19/19 checks on `user@192.0.2.9` against the
current release binary and a binary built from tag `banyan-v0.1.138`
(`git archive df01be4 banyan` → `forge build --release --bin banyan`,
`/tmp/banyan-{old,new}-build.log`). Notably: the v0.1.138 binary still opens and
reads a volume modified by the current binary — `journal.anchor` is invisible
to v1 readers — although only the forward direction is promised. The
restored pre-upgrade backup opens under the old binary with payload equality
and remains v1-writable under the new binary.

The 44-case crash-boundary matrix passes on `user@192.0.2.9`
(`forge test --test core volume_crash_boundary_matrix`: 44/44) alongside
`forge fmt -- --check` and `forge clippy --all-targets -- -D warnings`. The
full serialized `forge test` under `scripts/with_test_sshd.sh` passed on the
fault-matrix tree (lib 29; CLI 130 passed/1 ignored; core 161 passed/1
ignored; FUSE 9; one load-contention flake in
`erasure_fault_severed_ssh_upload_resume_converges` re-verified green in
isolation, 551 s; superseded by the v0.1.139 gate below). Durable-boundary crash coverage is process-kill +
file-layer modeling on the selected VM's ext4; it does not remove physical
device power, so the hardware power-cut row in
[PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) stays open.

Two consecutive 30-minute `qualify_durable_load` soaks — one contended by the
test suite, one under light background load — showed an identical throughput
degradation (about 38→17 writes/s, write p99 roughly doubling to ~200 ms),
ruling out contention and exposing a real defect: `apply_commit_parts`
rescanned every file in the worldline on each commit to count object
references for hard-link propagation, an O(files) cost per commit and
O(files²) cumulative. `BANYAN_TIMING` profiling isolated the growth to the apply
phase (0.26→6.2 ms at ~4.3k files; every other bucket flat). The fix adds a
per-worldline `object_refs` index maintained incrementally by
`apply_commit_parts`, so commits that touch only unshared objects skip the
namespace scan; fork and replayed forks copy the index and
`state_from_manifest` rebuilds it on open. Post-fix instrumentation shows
apply flat at ~0.1–0.2 ms, and all hard-link/exchange/merge/fork/attr
tests pass unchanged. Two post-fix 30-minute soaks verify it end-to-end on
`user@192.0.2.9`: a contended run (41,880 files, load-oscillating windows,
final window fastest at 62.5 writes/s) and a light-load threshold PASS
(`/tmp/banyan-soak4.log`: 85,066 files at 47.3 writes/s — 2.2× the pre-fix work
in the same interval — windows flat at 42.9–51.5 writes/s, write p99 flat at
~96–106 ms, read p99 2.0 ms, RSS 162 MiB; all stated thresholds passed with
85,066/85,066 chunks verified and doctor healthy). The full remote suite on
the fixed tree is green: lib 29, CLI 131 passed/1 ignored (6 load-flake
erasure failures re-verified green in isolation), core 161 passed/1 ignored,
FUSE 9.

The broader-workload harness `examples/qualify_mixed_workload.rs` passed its
first run: 4,000 small files at 252 ops/s, 3,000 metadata-churn operations
(rename/truncate/set-attr/delete-recreate) at 158 ops/s, 1,000 commits across
4 concurrent writer worldlines at 88 ops/s, and 256 MiB near-capacity fill
plus 800 occupancy-churn cycles — verify clean, doctor healthy.

A complete fixture-inclusive release gate passed on `user@192.0.2.9` at
`/tmp/banyan-release-gate-v1-final-20261211`. It passed formatting, Clippy
with `-D warnings`, the focused regressions, full serial suites, and optimized
release build. Results: library 29 passed; CLI 131 passed/1 ignored; core 161
passed/1 ignored; FUSE 9 passed; doc tests 0. The ignored fault soak remains
separate. The final-tree artifact and provenance manifest are recorded under
`/tmp/banyan-release-gate-v1-final-20261211/final-artifact/` on the build VM;
the manifest contains the exact tree and binary hashes.

An independent fresh-eyes review of the v0.1.139 diff found and this
release (`banyan-v0.1.140`) fixes: (1) a silent-rewind hole — losing the
second-newest journal segment while the newest is the empty
post-checkpoint segment passed the one-sided anchor check and replay
rewound head past acknowledged writes; segment-id contiguity is now
verified on every open (and in `state_at_tx`, with per-event tx
contiguity), anchor adoption/healing now runs only after successful
replay, and a regression test (`missing_middle_journal_segment_fails_open_loudly`)
locks it in; (2) `object_refs` desync on duplicate/conflicting paths in
one replayed batch — `apply_commit_parts` now looks up bindings in the
evolving files map (unit regression:
`apply_commit_parts_object_refs_survive_duplicate_paths`); (3) the
signing smoke's binary-tamper check was vacuous (its manifest was invalid
JSON, so verification failed before the hash comparison) — the smoke now
re-signs a pristine manifest before tampering the binary; (4) the v1
fixture test now also replays the frozen journal with manifests removed.
Fault-injection env hooks remain test-only; OPERATIONS.md now warns to
unset them in service environments. Local gate: fmt/clippy clean, 332
tests passed (lib 30, CLI 131/1 ignored, core 162/1 ignored, FUSE 9),
both soaks green.

The containment leg (`banyan-v0.1.141`, theorem in
[CONTAINMENT.md](CONTAINMENT.md)) closes the guarantee gaps found by
three fresh recon passes (erasure coordination, replication
takeover/zombie paths, guarantee-to-test inventory):

- **Joint-reconfiguration disjoint-quorum hole (fixed).** A
  joint-begin installed on a minority of the old set plus fresh
  replicas could acknowledge writes disjointly from an old-set zombie.
  Claims now report pre-claim recorded membership and mount startup
  enforces a reconfiguration barrier — a majority of every recorded
  old set must be epoch-fenced before writes ack
  (`reconfiguration_startup_barrier_requires_old_majority`).
- **Zombie fencing completed.** `failover-ssh` writes
  `replication.fenced` into the old primary after its epoch majority;
  writable opens refuse while it exists (read-only inspection stays)
  (`failover_fence_marker_refuses_writable_open`). A commit-stage
  failure after the local journal append now poisons the volume handle
  and sticks the SSH coordinator's fenced flag, so later writes refuse
  instead of building on a diverged head (extended
  `synchronous_commit_failure_keeps_local_handle_at_committed_head`).
  `inspect` reports the raw recorded membership (joint old+new never
  hidden behind the effective set).
- **Prune is replication-aware:** refused while a synchronous
  coordinator is installed (`prune_refused_while_replication_coordinator_installed`),
  mirroring the key-rotation guard.
- **Erasure fixes:** arbitration requires *consecutive* clean passes
  (blocked pass resets; `arbitration_clean_passes_must_be_consecutive`);
  oversized/non-regular planted objects read as absent so forged
  evidence cannot block a sealed generation's gather (planted-object
  test — a 40-seed scaling run caught this boundary getting inverted,
  and also exposed a fuzz-oracle false positive at seed 6: both
  writers refused typed, so no generation was sealed and the
  takeover was a legitimate first write; the oracle now encodes
  exactly that); prune
  unions the freeze-rescan manifest groups so a generation completed
  and released during the freeze window is kept
  (`erasure_prune_keeps_generation_completed_during_freeze`); Phase 2
  refuses when recomputed shard digests differ from the planned
  manifest, i.e. the input changed mid-spread
  (`erasure_coded_matches_plan_detects_input_mutation`).
- **Anchor coverage completed:** corrupt-anchor rejection and
  writable-only adoption (`corrupt_journal_anchor_is_rejected_loudly`,
  `journal_anchor_adopted_only_on_writable_open`); historical opens
  apply the same segment-contiguity rule (extended
  `missing_middle_journal_segment_fails_open_loudly`).
- The theorem doc states assumptions A1-A7, guarantees G-* with named
  tests, and honest non-guarantees N1-N7 — notably that sync-SSH
  transport is now exercised end-to-end over real loopback SSH by
  `scripts/sync_ssh_e2e.sh` (N3, bounded to single-host scope:
  multi-host partitions, >3 replicas, and long-horizon renewal remain
  unit-backed only), and that a disjoint fresh replica set is a
  separate deployment (A7).

Previously completed supplemental checks:

- Synthetic backup/restore passed for internal-key and external-key modes.
- Disposable writable FUSE smoke passed create, write, fsync, read, rename,
  unlink, rmdir, unmount, and final volume verification on a fresh temporary
  volume and mountpoint.
- The relaxed-mode 4 KiB benchmark ran once per size on the final release-code
  binary: 10k files ingested at 5,921 files/s, read at 4,138 files/s, queried
  at 4,937 files/s; 100k files ingested at 4,234 files/s, read at 5,785
  files/s, queried at 4,364 files/s. That relaxed benchmark had no latency
  percentiles or repeated-run variance.
- A separate four-run high-entropy durable load used 10,000 files, one writer,
  and four concurrent readers. All runs passed full verification and doctor;
  durable writes measured 42.1–44.8 transactions/s, with write p95 90.5–91.3
  ms and p99 97.5–99.0 ms. Full samples and limitations are in
  [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).
- The ignored `erasure_fault_soak` passed 16 injected crash/recovery rounds in
  115 seconds. Physical power-loss testing and deployment-specific restore
  validation remain unperformed.

## Next actions

1. Perform controlled storage power-loss qualification and restore a
   representative deployment backup/key path in isolation.
2. Generate the maintainer-held release signing key (exact step documented in
   PRODUCTION_READINESS.md) and pick a distribution/rollout target; the
   sign/verify machinery and tamper checks are implemented and gate-wired.
3. Extend soak coverage further if maintainers want a larger envelope: bigger
   durable datasets, crash injection during active load, and published
   latency/availability targets.

The v1 contract and rollback process are **adopted** (maintainer-ratified);
under the ratified scope, each future on-disk format still
needs an explicit version, immutable fixture and reader/migration tests while
retaining v1 reading. The workload support envelope is also **adopted**
(maintainer-ratified 2026-12-14 after the N7 optimization leg — adopted
table in [REFERENCE.md](../REFERENCE.md#verification)). Qualification on an
uncapped host remains open; `.9` numbers are treated as quota-bound floors
under the deliberate `user-1000.slice` one-core backstop, not envelope evidence.
Full qualification details are in
[PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).
