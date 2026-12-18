# Banyan version history

[Signed downloads](https://github.com/NolanCotter/banyan/releases) · [All source tags](https://github.com/NolanCotter/banyan/tags)

Git tags and asset names use `banyan-vX.Y.Z`. Release titles use the shorter
version number. Each download includes a build manifest, its SSH signature
and a signer list. Verify the signer against an independently trusted key.

## v0.1.162 — First complete Banyan release

Banyan is the new name for the developer platform formerly known as Worldline
and Forkweave. This is the first release line whose pipeline produces a
complete signed bundle containing the storage engine, daemon, CLI, MCP server,
remote helpers, project modules and dashboard rather than an engine-only
binary.

The rename preserves every persistent format guarantee: volumes created by
any AgentFS v0.1.x release open read-write under the v1 contract. The legacy
`agentfs-volume-v1` marker, `agentfs-volume-id-v1:` identity prefix,
`agentfs-key-binding-v1` binding header, agentfs-derived key fingerprints,
`agentfs.posix.*` projection metadata and `agentfs.xattr.*` user extended
attributes are all accepted on read exactly as written in the field. Volume
markers and lineage identities are never rewritten merely because they use
the pre-rename product name. Cross-version replication keeps the frozen
state-digest domain and existing `.agentfs-generations` layouts; AgentFS
capability tokens and WebAssembly host-import modules remain accepted.
Command names, install paths and the daemon/socket layout move to `banyan`; see
[the upgrade notes](docs/INSTALL.md#upgrading-from-worldline) before
scripting against old paths.

Highlights:

- Parallel copy-on-write workspaces with writable Linux FUSE mounts, strict
  branch review, snapshots, expiration, quotas and protected paths.
- `banyan race` for evaluating multiple coding agents from the same snapshot,
  reviewing frozen results and exporting the accepted branch to Git.
- Network and IPC isolation controls for races, including network-namespace
  modes and an allowlisted CONNECT egress proxy that fails closed when the
  requested isolation cannot be enforced.
- Much faster offline Git import and workspace session operations, plus
  write-pipeline, lazy-materialization, metadata, commit and slab-storage
  performance improvements. Slab-group writes overlap encode production,
  verified plaintext survives reopen in memory, and slab files preallocate
  extents.
- Replication and erasure hardening: multiplexed SSH transports, lease
  renewal anchored to the published deadline, bounded claim retries.
- Concurrent-writer correctness: backend mutations are qualified by object
  identity end-to-end, including pinned reads and copy source/target pairs.
  This closes the validate-then-mutate race where a mutation validated
  against one object generation could commit onto another; stale generations
  reject with ESTALE instead of corrupting replacements, and byte copies
  report POSIX-style partial progress whenever a prefix was transferred.
- Daemon memory maintenance: graded garbage collection, malloc_trim heap
  return and explicit history-retention pruning on the minute maintenance
  loop, ending the unbounded RSS growth that failed endurance-soak criteria.
  Prune watermarks anchor only to replayable checkpoints, and journal or
  manifest cleanup both force the collector to rescan newly unpinned chunks.
- Release packaging and verification hardening: bundle contents are hashed,
  the build manifest is signed, and publishing an engine-only artifact is
  refused unless explicitly overridden for legacy compatibility.
- Qualification harnesses, explicit containment documentation, physical
  storage accounting, session ceilings and additional crash/fault-injection
  evidence.
- Expanded macOS FSKit companion prototype, with a Linux cross-typecheck
  harness keeping the module honest. It is still a development prototype,
  not a shippable Finder drive.
- Legacy Worldline command aliases and upgrade documentation remain
  available while the new `banyan` commands are the primary interface.

> [!WARNING]
> Banyan remains experimental. Keep an independent backup of valuable data.
> Opening a v1 volume for writing upgrades its journal to `.journal2`;
> binaries from v0.1.160 and earlier refuse upgraded volumes. Before
> upgrading, verify a backup and keep the old binary needed for rollback.

[Compare with v0.1.161](https://github.com/NolanCotter/banyan/compare/agentfs-v0.1.161...banyan-v0.1.162)

## v0.1.161 — Write-ahead logging for small commits

Small writes can now store their payload directly in the transaction journal.
This removes a separate wait for slab data to reach disk on eligible commits.
Larger writes continue to use the slab storage path.

> [!WARNING]
> **Back up before upgrading.** The first writable open upgrades the volume
> to `.journal2`. Banyan v0.1.160 and earlier refuse upgraded volumes.
> To roll back, restore a verified pre-upgrade backup to a fresh path and
> open that copy with the old binary. The new reader still supports v1 volumes.

[Compare with v0.1.160](https://github.com/NolanCotter/banyan/compare/banyan-v0.1.160...banyan-v0.1.161)

## v0.1.160 — Group commits and read snapshots

Concurrent writers can share a disk flush. Readers use snapshots so sustained
read traffic no longer holds the writer lock. Chunk encryption also avoids
opening a random device for each nonce.

This is the last release before the journal upgrade. Keep this binary with
your pre-upgrade backup if you plan to roll back to v0.1.160.

[Compare with v0.1.159](https://github.com/NolanCotter/banyan/compare/banyan-v0.1.159...banyan-v0.1.160)

## v0.1.159 — Safer replica reconfiguration

Banyan checks the proposed replica set before claiming individual members.
Previously, a rejected reconfiguration could leave membership or lease records
on new replicas and block a later mount.

[Compare with v0.1.158](https://github.com/NolanCotter/banyan/compare/banyan-v0.1.158...banyan-v0.1.159)

## Earlier source tags

| Version | Changes |
| --- | --- |
| [v0.1.158](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.158) | Stabilized the erasure pruning race test under load. |
| [v0.1.157](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.157) | Applied identifier filters to queries in operation graphs. |
| [v0.1.156](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.156) | Verified chunk hashes on slab reads and guarded file overwrites. |
| [v0.1.155](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.155) | Rejected unsupported historical reads and surfaced failed writes at unmount. |
| [v0.1.154](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.154) | Required a target for joint membership changes and rejected zero lease windows. |
| [v0.1.153](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.153) | Protected retained manifests during garbage collection and hardened journal error handling. |
| [v0.1.152](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.152) | Rechecked pruning decisions and fixed FUSE inode rollback. |
| [v0.1.151](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.151) | Improved io_uring error handling and WebAssembly write permissions. |
| [v0.1.150](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.150) | Rejected incompatible replica adoption earlier. |
| [v0.1.149](https://github.com/NolanCotter/banyan/tree/banyan-v0.1.149) | Added cross-version replication and lease renewal drills. |
