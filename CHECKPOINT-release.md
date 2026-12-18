# v0.1.162 release checkpoint — 2026-12-18 ~17:15 UTC

## Goal
Ship banyan v0.1.162 (first Banyan release) TODAY: fix all remaining bugs, full release gate, signed publish.

## Worktree / branch
- `/home/nolan/agentfs-release` on branch `release/v0.1.162` (off origin/main 3687a0f)
- Remote mirror: `nolan@10.0.0.9:~/work/banyan` (rsync -a --delete, exclude target/.git)
- Logs: `/mnt/sdb/tmp/rel162/` on remote

## COMPLETED — rename-fallout compat fixes (uncommitted, in worktree)
Bug class: the AgentFS→Banyan rename changed persistent format strings, breaking
the v1 read guarantee. Fix pattern: dual-accept on read, write new format.
1. VOLUME magic — accept `agentfs-volume-v1\n` + `banyan-volume-v1\n` (volume_marker_matches)
2. volume.id prefix — dual-prefix parse (LEGACY_VOLUME_ID_PREFIX) + dual length in SSH scripts
3. key.meta header — parse accepts `agentfs-key-binding-v1` + `banyan-key-binding-v1`
4. key fingerprint domain — key_fingerprint_matches() dual-domain helper; converted open path,
   rotation state machine, doctor, sidecar acceptance
5. posix attrs — posix_attr_get() fallback helper in src/fuse.rs (agentfs.posix.* fallback),
   all read sites converted; export symlink detection in banyan.rs; SAME fallback in macOS
   Swift layer (posixProjectedValue in WorldlineBackend.swift, public, used in WorldlineItem.swift)
6. state digest domain — REVERTED to `agentfs-state-digest-v1\0` permanently (live-only
   comparisons; cross-version replication pairs must agree; mirrors chunk-encryption-key decision)
7. error grammar — "not a banyan volume"
- FORMAT.md documents all dual-format rules; CHANGELOG v0.1.162 entry merged (main's + compat paragraph)
- Verified: every remaining "agentfs" string literal is in a compat position or correct-permanent
  (chunk encryption derive key stays agentfs forever)
- Audit cleared no-action items: DAG provenance kinds (informational only), state digest
  persistence (none — all live)

## PENDING decision: cherry-pick 1f6e3ea (FOPEN_KEEP_CACHE, warm reads -57%)
- Sole commit on perf/wal-journal-fast-path beyond main, gates green, 16 lines in src/fuse.rs
- DECISION: include it (completes perf work changelog describes). Cherry-pick after committing fixes.

## IN FLIGHT (remote)
- forge check --release --all-targets → /mnt/sdb/tmp/rel162/check.log
- swift cross-typecheck (mac-typecheck.sh all) → /tmp/swift-typecheck.log (local)
  - fixed one access-control error: posixProjectedValue must be public

## NEXT STEPS (in order)
1. compile green → commit fixes on release/v0.1.162, cherry-pick 1f6e3ea
2. forge build --release on remote → run cross-version drill:
   `ssh nolan@10.0.0.9 /mnt/sdb/tmp/rel162/cross_version_drill.sh ~/work/banyan/target/release/banyan /mnt/sdb/tmp/rel162/agentfs-v0.1.161-afs`
   (drill script staged at /mnt/sdb/tmp/rel162/cross_version_drill.sh)
   Tests: internal+external key volumes created by REAL v0.1.161 binary, opened/read/written
   by new binary; posix symlink export; forward-direction refusal. Plus scripts/key_rollback_drill.sh.
3. Full serial test suite (forge test --test-threads=1 under scripts/with_test_sshd.sh) — THE LONG POLE
4. Push branch, PR, merge (coordinate: PRs #7/#8 open but out of scope — user decided ship main)
5. Tag banyan-v0.1.162, run scripts/release_gate.sh with signing env (BANYAN_RELEASE_MODE=signed-release
   BANYAN_RELEASE_KEY/ALLOWED_SIGNERS/IDENTITY + BANYAN_RELEASE_PUBLISH=github BANYAN_BUILD_ID=banyan-v0.1.162)
   — signing key location: check how previous releases were signed (git show v0.1.161 pipeline or ask Nolan)

## KEY FACTS
- Cargo.toml version stays 0.1.0; release version comes from BANYAN_BUILD_ID env
- Latest published release: agentfs-v0.1.161; v0.1.162 = FIRST banyan release, tag banyan-v0.1.162
- old binary --key-file is per-subcommand; new binary: global clap arg (works in both positions)
- old CLI: init/put/get/import/export same shapes (import VOLUME SOURCE, export VOLUME OUTPUT)
- PRs #7 (object-qualified-ops) + #8 (daemon-memory) OPEN, actively verified by other agents on
  remote (banyan-objectops-verify, banyan-memory-verify dirs — DO NOT disturb those processes)
- remote host load is fine (~2.3/8 cores)

## PARENT AGENT UPDATE — 2026-12-18 ~17:20 UTC (read before committing)
I made additional surgical compatibility fixes in this same dirty tree; they are intentional,
not accidental contamination:
- Restored exact v0.1.161 `volume.id` bytes in both fixtures (`agentfs-volume-id-v1:`), so the
  fixtures are now genuine pre-rename fixtures rather than hybrid marker-only fixtures.
- Added marker-preservation assertions and a legacy live backup/replication test in `tests/core.rs`.
- Added legacy key-binding/fingerprint unit coverage in `src/capability.rs`; removed the unused
  `staged_fp` compile warning in `src/volume.rs`.
- Fixed the two remaining unescaped `"$len"` Rust format-string fragments in `src/bin/banyan.rs`.
- Implemented legacy `agentfs.xattr.*` projection fallback in Linux FUSE and macOS FSKit, with
  current keys winning and deletion removing both forms; updated FORMAT.md/CHANGELOG.md.
- IMPORTANT: fixed SSH replication lineage comparisons beyond length acceptance. The scripts now
  validate either product prefix but normalize to the 64-char hex identity before comparing;
  callers/tests pass hex. The prior draft still hard-coded `banyan-volume-id-v1:` in Rust-side
  comparisons and would have rejected genuine legacy replicas.
- Updated tests/fixtures/README.md to describe the real AgentFS provenance/payloads.

A Muse Ember deep review (`rel162-compat-deep-review-20261218`) is reviewing this snapshot
read-only. Please do not commit over these changes blindly; either include them in the commit
after review or leave integration to the parent. The packaging lane is separately fixing the
extracted-bundle install collision, backup-engine resolution, license bundling, and exact release
invocation in its own worktree.

Signing material found: remote `~/.ssh/agentfs-release` matches the v0.1.161 signer. Dual-principal
allowed_signers prepared at `/mnt/sdb/tmp/rel162-signing/allowed_signers` with both
`agentfs-release` and `banyan-release`; use identity `banyan-release`. No private key contents copied.
