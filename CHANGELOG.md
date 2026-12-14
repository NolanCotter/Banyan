# AgentFS version history

[Signed downloads](https://github.com/NolanCotter/agentfs/releases) · [All source tags](https://github.com/NolanCotter/agentfs/tags)

Git tags and asset names use `agentfs-vX.Y.Z`. Release titles use the shorter
version number. Each download includes a build manifest, its SSH signature
and a signer list. Verify the signer against an independently trusted key.

## v0.1.161 — Write-ahead logging for small commits

Small writes can now store their payload directly in the transaction journal.
This removes a separate wait for slab data to reach disk on eligible commits.
Larger writes continue to use the slab storage path.

> [!WARNING]
> **Back up before upgrading.** The first writable open upgrades the volume
> to `.journal2`. AgentFS v0.1.160 and earlier refuse upgraded volumes.
> To roll back, restore a verified pre-upgrade backup to a fresh path and
> open that copy with the old binary. The new reader still supports v1 volumes.

[Compare with v0.1.160](https://github.com/NolanCotter/agentfs/compare/agentfs-v0.1.160...agentfs-v0.1.161)

## v0.1.160 — Group commits and read snapshots

Concurrent writers can share a disk flush. Readers use snapshots so sustained
read traffic no longer holds the writer lock. Chunk encryption also avoids
opening a random device for each nonce.

This is the last release before the journal upgrade. Keep this binary with
your pre-upgrade backup if you plan to roll back to v0.1.160.

[Compare with v0.1.159](https://github.com/NolanCotter/agentfs/compare/agentfs-v0.1.159...agentfs-v0.1.160)

## v0.1.159 — Safer replica reconfiguration

AgentFS checks the proposed replica set before claiming individual members.
Previously, a rejected reconfiguration could leave membership or lease records
on new replicas and block a later mount.

[Compare with v0.1.158](https://github.com/NolanCotter/agentfs/compare/agentfs-v0.1.158...agentfs-v0.1.159)

## Earlier source tags

| Version | Changes |
| --- | --- |
| [v0.1.158](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.158) | Stabilized the erasure pruning race test under load. |
| [v0.1.157](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.157) | Applied identifier filters to queries in operation graphs. |
| [v0.1.156](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.156) | Verified chunk hashes on slab reads and guarded file overwrites. |
| [v0.1.155](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.155) | Rejected unsupported historical reads and surfaced failed writes at unmount. |
| [v0.1.154](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.154) | Required a target for joint membership changes and rejected zero lease windows. |
| [v0.1.153](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.153) | Protected retained manifests during garbage collection and hardened journal error handling. |
| [v0.1.152](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.152) | Rechecked pruning decisions and fixed FUSE inode rollback. |
| [v0.1.151](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.151) | Improved io_uring error handling and WebAssembly write permissions. |
| [v0.1.150](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.150) | Rejected incompatible replica adoption earlier. |
| [v0.1.149](https://github.com/NolanCotter/agentfs/tree/agentfs-v0.1.149) | Added cross-version replication and lease renewal drills. |
