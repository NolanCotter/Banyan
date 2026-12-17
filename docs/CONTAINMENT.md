# Containment theorem

This document states exactly which silent-overwrite and silent-loss
failures Banyan contains, under which assumptions, and which named test
backs each guarantee. "Contains X" means: X cannot complete silently —
the operation either refuses with a typed error, or the divergent state
is never acknowledged by the quorum/generation that owns the truth and
is detected loudly at the next reconciliation point. Anything not
listed here is not claimed.

Scope of evidence: process-kill fault injection plus file-layer modeled
power cuts (lost tails, torn entries, lost dentries/renames) on ext4,
in-tree unit/integration tests, and the seeded interleaving fuzzers.
Hardware power-loss semantics are **not** validated (see N4).
Qualification harnesses under `scripts/qualification/` now exist to
produce hardware, deployment, network-fault, and reproducibility
evidence; their existence changes nothing above until executed runs
replace their `blocked` evidence records (see N3/N4/N7).

## Assumptions

- **A1 — Honest writers.** Writers run the shipped binary and do not
  forge other writers' coordination objects. A hostile writer with
  write access to a site/replica directory can plant evidence; quorum
  and digest checks bound what planted evidence can achieve (lone
  plants do not move corroborated floors), but a fully hostile writer
  is out of scope.
- **A2 — Clock rates.** Erasure coordination assumes peer clock *rate*
  within roughly 3× of local (offset is eliminated by the
  deadline+nonce ratchet). Beyond that bound the failure mode is
  liveness-only typed refusal, never two winners (G8/N2). Sync-SSH
  lease *expiry* uses each replica host's clock; skew widens or narrows
  the takeover window but fencing itself is epoch equality, not expiry.
- **A3 — Sites lie by omission only.** Storage honors atomic rename
  and fsync/dir-sync ordering as modeled; a site may hide or delay
  objects but does not fabricate validly-signed/digested ones.
- **A4 — Cooperating single writer per directory.** The `writer.lock`
  flock excludes cooperating writers. The failover fence marker,
  coordinator-poison, prune guard, and key-rotation guard are
  tripwires for cooperating software and operator error, not security
  boundaries against a hostile same-user process.
- **A5 — Operator protocol.** Joint reconfiguration begins by running
  `replication-claim --joint-begin` on reachable old-set replicas
  before mounting a writer with the new set. `failover-ssh` runs only
  after the old primary is confirmed quiesced. Removing
  `replication.fenced` is a deliberate return-to-service decision.
  Fault-injection env vars (`BANYAN_VOLUME_FAULT`,
  `BANYAN_ERASURE_FAULT`, `BANYAN_ERASURE_SCAN_FAULT`,
  `BANYAN_SYNC_FAULT`, `BANYAN_SSH_BINARY`) are unset in service
  environments (see OPERATIONS.md).
- **A6 — Member identity is the configured destination string.**
  Membership entries and startup-barrier intersection compare the exact
  `--sync-ssh`/`--member` strings; aliasing one replica under two
  names is operator error.
- **A7 — A disjoint fresh replica set is a separate deployment.** If a
  writer is pointed at replicas that hold no recorded membership of
  any previous set, no transition evidence exists to barrier against.
  The startup barrier (G-SYNC-3) governs transitions that left
  evidence on a reachable replica; configuring two primaries with
  disjoint fresh sets from scratch is two clusters, not a
  reconfiguration.

## Guarantees

### Crash core (single volume)

- **G-CRASH-1 — Acknowledged writes are durable and exact; unacknowledged
  writes never resurrect; replay is idempotent, including kills
  mid-replay.** Slab bytes are synced before the journal commit that
  references them. Tests: `volume_crash_boundary_matrix`,
  `sigkill_during_atomic_batches_always_reopens_consistent`,
  `sigkill_during_dag_execution_keeps_history_consistent`.
- **G-CRASH-2 — Batch/group commits are atomic (one tx, no partial
  visibility); conflicting paths are rejected before writing.**
  Tests: `mixed_commit_is_atomic_and_single_transaction`,
  `mixed_commit_rejects_conflicting_paths_before_writing`,
  `commit_group_is_atomic_across_worldlines_and_replays`.
- **G-CRASH-3 — Corruption never panics and never returns wrong bytes;
  `verify` detects committed corruption.** Tests:
  `random_corruption_never_panics_or_returns_wrong_bytes`,
  `verify_detects_committed_chunk_corruption`,
  `corrupt_journal_bytes_never_panic_replay`.
- **G-CRASH-4 — Every slab read path verifies the declared content hash
  before serving any range.** `read_chunk_part` checks the whole stored
  entry for legacy v1 (raw) chunks — previously the only path that never
  hashed — and verifies the decoded chunk even for partial v2 reads; the
  io_uring `read_chunks_batched` path backing `read_file_meta` checks
  every uncompressed entry the same way. Tests:
  `read_chunk_part_verifies_uncompressed_v1_payload` (forged v1 entry
  refused through ranged reads and the batched path),
  `read_chunk_part_verifies_partial_decoded_chunk` (corrupted tagged
  payload refused on a partial read).

### Journal head integrity

- **G-HEAD-1 — Losing the anchored newest segment fails open loudly.**
  Tests: `volume_crash_boundary_matrix` (case
  `journal/newest-segment-loss-is-loud`).
- **G-HEAD-2 — Any segment-id gap fails open loudly**, including the
  second-newest segment lost while the newest is the empty
  post-checkpoint segment, on both head opens and historical
  (`state_at_tx`) opens. Tests:
  `missing_middle_journal_segment_fails_open_loudly` (head + `--at`),
  case `journal/middle-segment-gap-is-loud`,
  `journal_transaction_gap_fails_closed_on_replay`.
- **G-HEAD-3 — A corrupt anchor (bad CRC/malformed) is rejected; an
  absent anchor is adopted only on a successful writable open, never
  by read-only opens.** Tests: `corrupt_journal_anchor_is_rejected_loudly`,
  `journal_anchor_adopted_only_on_writable_open`,
  `immutable_v1_volume_fixture_remains_readable` (pre-anchor volume).
- **G-HEAD-4 — Pruning never rewinds silently:** the CRC'd watermark is
  rewritten before covered segments are removed; opens below it fail
  loudly; prune beyond the newest checkpoint refuses; pruning while a
  synchronous coordinator is installed refuses so lagging replicas are
  not stranded by a live writer's own handle. Tests:
  `prune_journal_before_discards_covered_segments_safely`,
  `corrupt_prune_watermark_is_rejected_loudly`,
  `prune_refused_while_replication_coordinator_installed`, crash cases
  `prune/*` in `volume_crash_boundary_matrix`.

### GC, backup, lineage

- **G-GC-1 — Default GC never reclaims chunks retained history can
  still name** (journal history, merge bases); copy-forward syncs
  replacements before reclaiming victims. Tests:
  `gc_preserves_time_travel_history_by_default`,
  `gc_preserves_merge_base_chunks_for_structured_merge`,
  `garbage_collection_reclaims_dead_chunks_and_preserves_live_data`,
  GC cases in `volume_crash_boundary_matrix`.
- **G-BAK-1 — Backup/restore is exact and self-healing:** same-size
  slab/journal/manifest corruption is recopied and re-verified;
  overlapping or symlink-aliased source/destination refuses; live
  backup quiesces writers via `snapshot.lock`. Tests:
  `backup_is_incremental_and_restores_exact_worldline_state`,
  `backup_heals_same_size_slab_corruption`,
  `backup_heals_same_size_journal_and_manifest_corruption`,
  `backup_rejects_symlink_aliases_of_source_volume`,
  `live_backup_coordinates_with_open_writer_and_concurrent_commits`.
- **G-LIN-1 — Cross-lineage copies are never silently interchangeable:**
  `volume.id` mismatch refuses backup/promotion; same-height different
  digest is divergence, never a match. Tests:
  `backup_propagates_identity_and_refuses_cross_lineage_destination`,
  `promotion_refuses_cross_lineage_replica`,
  `state_digest_matches_exact_replica_and_detects_same_height_divergence`.

### Logical replication frames and the coordinator hook (in-process)

- **G-REPL-1 — Frames authenticate chunks before writing, require the
  exact base digest and contiguous order, and duplicate/conflicting
  retries are idempotent-or-refused.** Tests:
  `logical_replication_frames_reproduce_exact_state`,
  `logical_replication_requires_exact_base_digest`,
  `logical_replication_authenticates_chunks_before_writing`,
  `logical_replication_duplicate_is_idempotent_and_divergence_fails`.
- **G-REPL-2 — Two-phase prepare exposes nothing; commit verifies
  before clearing the prepare record; abort removes only the named
  prepared tx.** Tests:
  `prepared_replication_commits_exactly_once_after_recovery_retry`,
  `abort_prepared_replication_removes_uncommitted_transaction`,
  `conflicting_prepared_replication_fails_before_commit`, crash cases
  `repl-*` in `volume_crash_boundary_matrix`.
- **G-REPL-3 — Coordinator ordering: remote prepare precedes the local
  journal commit; prepare failure therefore precedes it too.** Tests:
  `synchronous_coordinator_replicates_commit_before_returning`,
  `synchronous_prepare_failure_precedes_local_journal_commit`.
- **G-REPL-4 — A commit failure after the local journal append fences
  the handle:** the tx is durable locally (the caller sees the error),
  and every later replicated write on that handle refuses locally
  instead of building on a head the quorum rejected. The SSH
  coordinator likewise sticks its `fenced` flag on commit-quorum
  failure. Tests:
  `synchronous_commit_failure_keeps_local_handle_at_committed_head`
  (extended with the poisoned-handle assertion).

### Synchronous SSH replication

- **G-SYNC-1 — Quorum is a strict majority; epoch claims are monotonic;
  a stale epoch validates nowhere.** Tests:
  `sync_quorum_must_be_majority`,
  `replication_epoch_claims_are_monotonic_and_strict`,
  `replication_lease_blocks_takeover_until_renewed_or_released`.
- **G-SYNC-2 — Membership changes are explicit:** a different set is
  refused unless adopted, adoption requires the new set to contain a
  majority of the old, and the joint transition is two-phase (begin
  records C_old,new; finalize commits C_new only from Joint). Tests:
  `replication_membership_requires_explicit_reconfiguration`,
  `joint_membership_transition_is_two_phase`.
- **G-SYNC-3 — Reconfiguration startup barrier.** Claims report the
  pre-claim recorded membership. Before acknowledging writes, a writer
  must have epoch-fenced a majority of every previous set recorded on
  its claimed replicas (plain-mismatch or joint-old). A joint-begin
  installed on a minority plus fresh replicas therefore cannot
  acknowledge on a quorum disjoint from an old-set zombie: startup
  refuses until a majority of the old set is claimed. Test:
  `reconfiguration_startup_barrier_requires_old_majority`.
- **G-SYNC-4 — Failover fences the zombie twice:** epoch claims on a
  majority fence its replicated writes (prepare/commit validate epoch
  under lock; renewal failure self-fences), and `failover-ssh` writes
  `replication.fenced` into the old primary directory after the
  fencing majority holds, so writable opens of the superseded copy
  refuse while read-only inspection remains. Tests:
  `failover_candidate_requires_majority_agreement`,
  `failover_fence_marker_refuses_writable_open`.
- **G-SYNC-5 — Rejoin never merges divergence:** exact head+digest
  validation and same-height divergence detection refuse a diverged
  zombie back into the set (operator reseeds from the promoted
  primary). Tests: `state_digest_matches_exact_replica_and_detects_same_height_divergence`;
  startup/rejoin validation logic is exercised at unit level only —
  see N3.


### Physical accounting and ceiling

- **G-PHYS-1 — Logical quotas never claim physical bytes; an installed
  physical ceiling refuses covered growth before publication.**
  `physical_usage` charges only unambiguous volume-owned files (slab
  files on disk including unindexed leftovers, journal segments and
  anchor, manifests, derived indexes, known root metadata);
  unrecognized entries and everything outside the volume root (native
  caches included) are not charged bytes. With a session ceiling
  installed via `set_physical_limit`, slab appends (including
  replication chunk ingest), local/replicated journal appends, durable
  replication prepare records, and new checkpoint manifests refuse
  with a typed `ENOSPC` error before the journal append/publication,
  so a refused commit is never published. Slab bytes already written
  for a refused commit remain counted unreferenced chunks, never
  namespace-visible. Tests:
  `physical_usage_accounts_volume_owned_disk_categories`,
  `physical_usage_charges_unindexed_slabs_but_not_unknown_files`,
  `physical_ceiling_refuses_growth_but_allows_pure_deletes`,
  `physical_ceiling_gates_streaming_ingest`,
  `physical_ceiling_gates_new_checkpoint_manifests`,
  `physical_ceiling_gates_replication_chunk_ingest_and_publication`,
  `physical_ceiling_gates_replication_prepare_record_and_journal_frame`,
  `physical_ceiling_serializes_concurrent_writers`,
  `physical_limit_installation_is_serialized_with_commits`,
  `physical_accounting_tracks_wal_pending_and_backfill`,
  `physical_limit_does_not_persist_across_reopen`,
  `physical_ceiling_batch_refusal_writes_no_slab_bytes`, and
  `physical_accounting_ignores_slab_symlinks_and_unknown_files`.

### Erasure spread/gather coordination

Notation follows README's G1–G10. The containment core, restated with
its current test anchors (all in `src/bin/banyan.rs` unless noted):

- **G1 — At most one divergent success per lineage** across races,
  skew, hiding, and seeded interleavings. Tests:
  `erasure_containment_battery_commit_paths`,
  `erasure_containment_battery_recovery_paths`,
  `erasure_containment_seeded_fuzz`,
  `erasure_seeded_interleaving_fuzz`,
  `erasure_three_writer_skew_and_hiding`,
  `erasure_clock_rate_boundary_keeps_single_winner`,
  `erasure_mid_phase_hiding_keeps_single_winner`.
- **G2 — Every refusal is typed** (Divergent/Fenced/LeaseContended/
  Visibility/ClockSkew/InsufficientSites/Transport), never a panic,
  bare exit, or silent merge. Tests: the containment batteries and
  fuzzers above.
- **G3 — Gather is deterministic:** byte-identical to the top committed
  generation, stable across repeats, never an under-quorum file, and
  never a torn tree. Completeness is judged per generation, not per
  file: a spread announces its intended file set with content keys in a
  pre-commit intent, and a generation with a visible intent is servable
  only when every planned file's content is replicated on at least
  `data` distinct sites (at any seniority — an adopted file's bytes
  legitimately live under an older generation's name). A writer that
  dies mid-commit leaves a residual intent whose generation fails this
  judgment, so its committed prefix cannot win arbitration — serving it
  would mix generations in one tree. The partial generation's copies
  still count as physical replication evidence for their content key,
  because complete generations adopting the same content rely on those
  bytes. Generations without visible intents completed (the intent is
  withdrawn post-confirm) or predate intents. Tests:
  `erasure_containment_battery_commit_paths`,
  `erasure_containment_battery_recovery_paths`,
  `erasure_fault_gather_pre_publish_no_partial_output`,
  `erasure_concurrent_reader_battery`,
  `erasure_quorum_boundary_battery`.
- **G4 — Sealed generations are write-once:** a later divergent spread
  refuses `Divergent`; same-content reruns converge. A junior manifest
  is *incomplete* (shadowable) only when a residual intent plans that
  manifest's own content key — the intent names (epoch, writer) and
  declares the exact body it intends to commit. A bare
  (epoch, writer) residue match is unsound: same-named incarnations
  racing into one epoch share it, so a dead sibling's intent or lease
  could "unseal" the winner's committed generation (a 40-seed fuzz
  run caught that silent overwrite). A lease declares no planned keys
  and cannot arbitrate. Tests:
  `erasure_containment_battery_commit_paths`, `erasure_multigen_battery`,
  `erasure_containment_seeded_fuzz`.
- **G5 — Forgery and zombies cannot move the floor:** lone planted
  epochs are ignored by corroboration; a forged `u64::MAX` epoch
  refuses `Fenced`; fabricated winners without shards do not count.
  Tests: `erasure_forge_battery`, `erasure_forged_metadata_battery`,
  `erasure_corroborated_epoch_floor_ignores_lone_plants`,
  `erasure_zombie_late_commit_is_inert`,
  `erasure_zombie_suspend_points_refused`,
  `erasure_skewed_zombie_resume_after_takeover`.
- **G6 — Prune never destroys unverifiable state:** live or ratcheting
  evidence refuses; under-replicated winners keep their shadowed
  generations; only a winner committed on ≥`data` sites is prunable;
  unreadable coordination evidence blocks as `Pending`, never as
  absent; a generation completed during prune's freeze window is
  unioned from the rescan and kept. Tests:
  `erasure_containment_battery_recovery_paths`,
  `erasure_prune_ratcheting_evidence_refuses`,
  `erasure_prune_refuses_on_unreadable_coordination_objects`,
  `erasure_prune_shadowed_generation`,
  `erasure_prune_keeps_generation_completed_during_freeze`.
- **G7 — Vacuous surprise is contained:** a first-contact-blind writer
  may return `Ok` while seeing nobody, but gather/prune still elect a
  single verifiable winner; no second lineage merges. Tests:
  `erasure_containment_battery_commit_paths`,
  `erasure_containment_battery_recovery_paths`,
  `erasure_containment_seeded_fuzz`.
- **G8 — Clock-rate boundary (~3×):** inside it, dead writers are
  proven within one freeze window and live writers are never fenced;
  beyond it, failures are liveness-only typed refusals. Tests:
  `erasure_clock_rate_boundary_keeps_single_winner`,
  `erasure_clock_slow_bound_battery`,
  `erasure_clock_skew_extreme_battery`, `erasure_step_clock_battery`.
- **G9 — Writer incarnations are nonce-scoped:** stale incarnations
  fence typed and cannot reclaim successor objects; legitimate
  restarts converge. Tests: `erasure_writer_incarnation_battery`,
  `erasure_release_never_removes_unverifiable_incarnation`.
- **G10 — Modeled power cuts recover to old-or-new, never a mix:**
  torn shards/manifests/leases, lost renames, kills mid-commit/prune,
  replay/rollback. Tests: `erasure_powercut_recovery_battery`,
  `erasure_multi_fault_battery`, `erasure_triple_fault_battery`,
  `erasure_quad_fault_battery`, `erasure_rollback_battery`.
- **G-ERASURE-11 — Planted oversized/non-regular objects cannot block
  sealed generations.** Honest coordination objects are bounded JSON
  far below the 16 MiB cap, and partial writes are prefixes of them
  (parse-failing, hence unreadable evidence). A body past the cap, or
  a non-regular object, is therefore planted evidence and reads as
  absent (A1/A3): it casts no seniority vote and gather still serves
  the sealed generation. Tests:
  `erasure_planted_nonregular_object_is_absent_not_a_hang`,
  `erasure_forged_metadata_seeded_fuzz` (a 40-seed scaling run caught
  the opposite rule blocking a sealed file behind an oversized forged
  manifest; the boundary above is the corrected one).
- **G-ERASURE-12 — Confirm requires consecutive clean passes:** a
  blocked arbitration pass resets the streak; clean passes separated
  by a flicker never sum to success. Test:
  `arbitration_clean_passes_must_be_consecutive`.
- **G-ERASURE-13 — Phase 2 commits only the planned content:** if the
  input changed after preflight, recomputed shard digests differ from
  the planned manifest and the spread refuses before any shard lands
  under a contradicting digest name. Test:
  `erasure_coded_matches_plan_detects_input_mutation`.

Caveats that are part of the guarantee: mixed-SSH erasure variants
skip-return when loopback SSH is unavailable (they run under the
release gate's hermetic sshd), and `erasure_fault_soak` is `#[ignore]`d
by default and run explicitly per release.

### Key custody and v1 readability

- **G-KEY-1 — Key errors fail closed:** missing/corrupt/permissive-mode
  keys, wrong external keys, and corrupt rotation sidecars refuse
  writable opens; rotation refuses while a sync coordinator is
  installed. Tests:
  `writable_open_refuses_to_regenerate_missing_key_for_encrypted_volume`,
  `writable_open_refuses_corrupt_capability_key`,
  `external_key_create_open_and_wrong_key_fail_closed`,
  `corrupt_external_rotation_sidecar_fails_writable_open`,
  `synchronous_replication_blocks_online_key_rotation`.
- **G-V1-1 — Every release reads v1 volumes:** the frozen fixture opens,
  reads, verifies, and replays its journal with manifests removed.
  Test: `immutable_v1_volume_fixture_remains_readable`. Rollback is
  the documented verified-backup procedure (OPERATIONS.md), exercised
  by `scripts/key_rollback_drill.sh`, not by an in-tree test.

## Non-guarantees and open qualification

- **N1 — First-contact hiding is contained, not detected.** A writer
  that sees no sites at all cannot distinguish "empty site set" from
  "total hiding" against a self-consistent liar (A3). The protocol
  guarantees the hiding does not produce a second lineage (G7), never
  that the writer notices.
- **N2 — Lease expiry alone fences nothing (sync-SSH).** An
  expired-but-epoch-current writer renews successfully; fencing
  begins at the next epoch bump. By design: renewal every ~20 s
  against a 60 s TTL tolerates missed rounds.
- **N3 — Sync-SSH transport behaviors verified end-to-end over real
  SSH, on loopback AND cross-host.** `sync_ssh_e2e.sh` ran **14/14
  PASS** on deployed v0.1.142 twice: (a) under an isolated loopback
  OpenSSH sshd (`scripts/with_test_sshd.sh
  scripts/sync_ssh_e2e.sh <banyan>`), and (b) cross-host with replicas
  living on a second machine over real LAN ssh+rsync
  (`BANYAN_E2E_DEST=user@host BANYAN_E2E_REMOTE_BANYAN=/path/to/banyan
  scripts/sync_ssh_e2e.sh <banyan>` — replica seeding, inspect, hide,
  and verify all ran through real ssh). The drill exercises the
  actual SSH+rsync paths and real FUSE mounts (no mocks):
  `replicate-ssh` publish + incremental generations + `status-ssh` +
  `restore-ssh` round trip + slab-tamper detection; `mount
  --sync-ssh` per-commit replication at full set and quorum;
  replica-set reconfiguration refusal without
  `--adopt-sync-membership`; degraded-minority startup; startup
  catch-up of a lagging replica from journal frames; a mid-run
  replica transport failure absorbed by quorum; SIGKILL-interrupted
  commits leaving prepared transactions that the next mount
  reconciles (abort-or-commit, no residue); `failover-ssh` fencing
  the old primary (`replication.fenced`) and promoting a verified
  replica; and a second failover over the fenced set being refused.
  The renewal thread is proven past one TTL (lease expiry held
  ~49–54 s out across a 90 s mount — three renewal cycles, epoch
  held), and the endpoint queue bound is pinned by
  `replication_endpoint_byte_budget_bounds_queue_memory`
  (64 MiB/256-op caps refuse without leaking a byte reservation).
  Set size is proven to five on deployed v0.1.146
  (`BANYAN_E2E_REPLICAS=5` → 14/14 loopback and cross-host:
  quorum-3 degraded startup with two members unreachable, two-member
  journal catch-up, minority mid-run loss, five-member failover).
  Transport faults are proven on the ssh_delay_relay drill
  (`sync_ssh_relay_e2e.sh`, 10/10 on v0.1.146): a 350 ms latency
  injection keeps commits correct, a total cut produces write EIO
  without data loss, and a blackholed replica is bounded by the 120 s
  stall timeout. The fencing semantics those drills pinned — write EIO
  without a fence on prepare-quorum loss vs. a permanent fence on
  commit/renewal-quorum loss, plus total-partition write outage until
  remount — are asserted branches in the script. A defect the drill
  exposed is fixed in v0.1.148: a replica holding a stale prepared
  transaction while lagging (committed 6, prepared 7, head 15+) can
  now reintegrate mid-mount — the residue is aborted as uncommitted
  staging and catch-up replays the real frames
  (`sync_replica_lagging_with_stale_prepare_reconciles`, plus a live
  per-member cut drill converging the replica to the source head).
  Adjacent cross-version pairs are proven by
  `sync_ssh_xversion_e2e.sh` (18/18 on deployed v0.1.148 vs the
  retained v0.1.146 binary): a v146 member carrying stale prepared
  residue rejoins a v148-primary quorum (residue aborted, catch-up
  converges); mixed five-member quorums (2×v146+3×v148 and the
  inverse) hold quorum-3 writes through a minority-group cut and
  refuse writes through a majority cut — no split-brain, single head
  after remount; and lease fencing is symmetric (each version honors
  and refuses claims against the other's live lease until it
  lapses). The upgrade-order constraint behind phase B is now
  *enforced* rather than only documented (v0.1.150): replicas expose
  their `banyan_build` in `inspect` (old binaries omit it and are
  treated as unversioned — serde ignores the field both directions,
  proven against v0.1.146 in the same drill), and adoption surfaces —
  startup validation, mid-mount reintegration, post-catch-up
  revalidation, and `failover-ssh` observation — refuse a member
  served by a strictly newer build fast, naming both builds, the
  member's last_tx/prepared state, and the upgrade order that
  resolves it (`sync_ssh_xversion_e2e.sh` phase E, stubbed v9.9.9
  member). A v0.1.146 mount still cannot adopt a lagging+residue
  member — that rule lives in the old binary and cannot change;
  the new gate turns the same class of stall into an immediate,
  operator-actionable refusal for every release from v0.1.150 on.
  Still unproven: kernel-level packet loss/reorder
  (tc/netem — the relay models delay/cut/blackhole at the ssh
  layer), cross-host transport faults, cross-OS pairs, and the
  renewal thread over hours-long mounts (a bounded 3 h hold with a
  mid-hold member cut is in flight — `renewal_hold_e2e.sh`) — those
  invariants continue to rest on the unit-tested
  claim/lease/membership logic and code review. A tc/netem matrix
  runner now exists (`scripts/qualification/replication_fault_matrix.py`:
  baseline/delay/loss/reorder/duplicate/rate/blackhole profiles on a
  dedicated test interface, dry-run and prerequisite-gated with
  graceful `blocked` evidence when unprivileged); it is unproven
  until executed under privileges against a real replication workload.
- **N4 — Hardware power loss is unvalidated.** All crash evidence is
  process-kill plus modeled transforms on the qualification VM's
  storage. Physical power-cut drills (dm-flakey in-guest, hypervisor
  power cut, PDU/smart-plug cut) remain open and operator-gated.
  Harnesses now exist — `scripts/qualification/powerloss_drill.py`
  (dm-flakey over a script-created loop file; hypervisor/smart-plug
  delegation to `powercut_smartplug_drill.sh`; process-kill delegation
  to `powercut_drill.sh`), each dry-run by default with prerequisite
  checks and a shared JSON evidence schema — but no executed
  hardware run is yet recorded in-tree: the dm-flakey tier needs root
  on the target storage stack, and the plug/hypervisor tiers need a
  sacrificial device or guest plus its power controller. Harness
  existence is not evidence; N4 closes only with kept evidence
  records from executed cuts (`doctor`/`verify` clean, acknowledged
  ledger intact) on the supported storage.
- **N5 — No automatic election anywhere.** Erasure takeover is a
  per-command operator rerun; sync-SSH failover is operator-initiated
  `failover-ssh`. Automation must not promote without external
  confirmation that the old writer is dead or fenced (A5, marker and
  epoch fencing included).
- **N6 — Copies made outside the protocol are outside the theorem.**
  A directory copied before failover (no marker), or a volume written
  through the raw library without a coordinator on an unmarked copy,
  can diverge locally. Containment for such copies is detection:
  digest/lineage validation refuses them at promotion/rejoin and
  `status-sync-ssh` reports same-height divergence — the quorum never
  acknowledges their extra transactions.
- **N7 — Workload envelope targets ratified; qualification open.**
  The support-envelope *targets* were adopted by the maintainer on
  2026-12-14 (table in [REFERENCE.md](../REFERENCE.md#verification):
  single-writer ≥1500 ops/s p99 ≤5 ms, 8 writers ≥4000 ops/s p99 ≤10 ms,
  bulk fill ≥2500 ops/s, durable load with 4 readers ≥800 writes/s,
  ≥100k files at RSS ≤1 GiB, verify/doctor clean under every drill).
  No in-tree run yet *qualifies* the envelope: the recorded numbers
  come from the `user-1000.slice`-capped qualification host and are
  treated as quota-bound floors, and larger durable datasets plus
  crash/failure injection during load remain open. Ratified targets
  are not met targets; nothing here promises the envelope is achieved.
- **N8 — The physical ceiling is a cooperating-writer session policy,
  not a host quota.** It is not persisted, counts apparent file bytes
  (not allocated blocks, directory entries, unrecognized files, or
  native caches outside the volume root), and is currently library-API
  enforcement only: shipped daemon/FUSE/CLI writers report physical
  accounting but do not install a ceiling automatically. Generation-copy
  backup/replication writes destination files directly and is likewise
  outside the session policy. Exempt paths (pure deletes, WAL backfill,
  GC copy-forward, key rotation, open/recovery writes) can transiently
  exceed the ceiling; derived-index saves are cap-bounded but can keep
  the total persistently over it until repair/reclamation. Only pure
  deletes are shrink-exempt: truncate, overwrite, attribute, and rename
  events still pay their journal-frame gate. The ceiling refuses growth
  at allocation boundaries; it does not reclaim space or bound
  processes that write the volume directory outside the writer lock.

## What "production-ready" still requires beyond this theorem

Containment is necessary, not sufficient: hardware power-loss
qualification (N4; harness landed, executed evidence blocked),
induced-partition/cross-version sync-SSH coverage beyond the verified
loopback+cross-host drills including the tc/netem matrix (N3; harness
landed, privileged runs blocked), workload-envelope qualification
against the ratified targets (N7; targets adopted 2026-12-14,
qualification on an uncapped host still open), a maintainer-held
release signing key with a distribution target, independent release
reproducibility (comparison harness landed, second clean rebuild
blocked), and deployment-specific restore drills on target storage
(runner landed, deployment evidence blocked) remain open per
[PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).
