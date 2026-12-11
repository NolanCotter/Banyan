# Production-readiness work checkpoint

## Goal and current status

Goal: qualify AgentFS for production use. **Not achieved.** The maintainer has
adopted the v1 backward-readability promise: every future release must read v1
volumes. Rollback uses a verified pre-upgrade backup opened with the old binary;
old binaries are not promised to read volumes modified by newer releases.

The target is Proxmox VM 100 (`192.0.2.9`) on host `192.0.2.2`, running Ubuntu
24.04/Linux 6.8/x86_64 with ext4 on LVM-backed storage. Workload limits and
physical durability qualification remain open.

## Completed engineering work

- Added backup/restore, upgrade/rollback, and incident-response procedures in
  [OPERATIONS.md](OPERATIONS.md), plus a synthetic internal-key/external-key
  backup/restore drill.
- Fixed backup path-overlap checks to resolve symlink aliases and added a
  focused regression test.
- Added build ID, source revision, and source-tree hash to `afs --version`;
  added a machine-readable release manifest, serialized the test harness, and
  isolated loopback SSH with a test-only ephemeral server in the release gate.
- Added the persistent-format inventory and v1 compatibility contract in
  [FORMAT.md](FORMAT.md), with a frozen v1 volume fixture and regression test
  that opens it, reads its file, and verifies its chunk.
- Fixed the isolated SSH test wrapper to use its explicit client path and only
  parse SSH options before the destination.

## Latest verification evidence

A complete fixture-inclusive release gate passed on `user@192.0.2.9` at
`/tmp/agentfs-release-gate-v1-final-20261211`. It passed formatting, Clippy
with `-D warnings`, the focused regressions, full serial suites, and optimized
release build. Results: library 29 passed; CLI 131 passed/1 ignored; core 160
passed/1 ignored; FUSE 9 passed; doc tests 0. The ignored fault soak remains
separate. The final-tree artifact and provenance manifest are recorded under
`/tmp/agentfs-release-gate-v1-final-20261211/final-artifact/` on the build VM;
the manifest contains the exact tree and binary hashes.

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

1. Define and test durable-mode concurrency, latency-percentile, repeated-run,
   and sustained-soak bounds on the target.
3. Perform controlled storage power-loss qualification and restore a
   representative deployment backup/key path in isolation.
4. Add signed/reproducible release automation and staged rollout before making
   a general production claim.

The v1 contract and rollback process are adopted; each future on-disk format
needs an explicit version, immutable fixture and reader/migration tests while
retaining v1 reading. Full qualification details are in
[PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).
