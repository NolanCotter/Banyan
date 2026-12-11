# Production-readiness audit

Audit basis: repository state at v0.1.138 plus the operator documentation and
smoke tooling added in this pass. This is an engineering gate, not a claim
that any workload has been qualified.

## Qualification target selected for this pass

- Proxmox host: `192.0.2.2`; the tested guest is VM 100 at `192.0.2.9`.
- Guest: Ubuntu 24.04, Linux 6.8, x86_64, 4 vCPUs and 48 GiB RAM.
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
  passed. Results: library 29 passed; CLI 131 passed and 1 ignored; core 160
  passed and 1 ignored; FUSE 9 passed; doc tests 0. The long fault soak is
  intentionally ignored by default. The final-tree release binary and
  manifest are recorded under
  `/tmp/agentfs-release-gate-v1-final-20261211/final-artifact/` on the build
  VM; the manifest contains the source-tree and binary SHA-256 values.

## Open release blockers

| Gap | Evidence | What closes it | Decision or evidence needed |
| --- | --- | --- | --- |
| New-format evolution | The v1 contract and rollback procedure are declared in [FORMAT.md](FORMAT.md) and [OPERATIONS.md](OPERATIONS.md); a frozen v1 fixture regression is implemented. | For each future on-disk version, add an explicit versioned encoding, immutable fixture, migration/reader tests, and preserve v1 reading. | This is a future release obligation, not a current qualification blocker. |
| Workload support envelope | Relaxed 10k/100k-file samples and three 10k-file durable single-writer/four-reader runs are recorded above. | Add sustained durable soaks, larger durable datasets, and crash/failure injection during load; define and publish an explicit support envelope. | The measured profile covers only one writer and four readers at 10,000 4 KiB files. Availability, RPO/RTO, trust model, latency limits, and service shape still need maintainer targets. |
| Real storage power-loss evidence | Existing crash tests inject process kills and object-layer torn writes/lost renames. They do not remove power from physical devices or validate controller flush behavior. | Repeat controlled power-cut testing on the supported storage stack and verify recovery/restore outcomes. | Requires the selected hardware/filesystem configuration and a safe test environment. |
| Deployment artifact provenance | This pass records build ID, source revision, source-tree hash, lockfile hash, compiler version, and binary hash in a manifest. There is no CI/release workflow, signature, reproducibility proof, or staged rollout. Cargo package version remains `0.1.0` although the historical tag is `agentfs-v0.1.138`. | Automate reproducible signed artifacts and staged rollout/rollback. | Publishing credentials and the intended distribution/rollout target are not present in this repository and must be selected by the maintainer. |
| Deployment-specific recovery proof | The synthetic drill passes, but no drill against an actual deployment backup, key store, or target storage is evidenced here. | Restore a representative real backup into an isolated environment and validate the consuming application. | Requires a representative deployment and approval to use its backup/key path. |

### Persistent-format inventory

The compatibility contract must cover all persistent encodings, not just the
top-level marker. The detailed current inventory is in [FORMAT.md](FORMAT.md):

| Component | Current encoding evidence |
| --- | --- |
| Volume marker | Exact byte string `agentfs-volume-v1\n`. |
| Slabs | `AFSLAB01`, slab version 1; entry versions 1 (legacy raw bytes) and 2 (tagged compressed/encrypted payload). |
| Journal | Length/CRC-framed bincode `Event` values; variants and field order are tied to Rust/Serde declarations. |
| Checkpoint manifests | `AFSMFST` magic, manifest version 2, bincode payload with CRC trailer; derived state, with journal replay as source of truth. |
| Indexes/cache | Rebuildable derived encodings with CRC/version handling; not authoritative user data. |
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
