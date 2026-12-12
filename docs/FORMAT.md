# Persistent format v1 contract

**Status: v1 is a supported persistent format.** Every future AgentFS release
must be able to open and read volumes marked `agentfs-volume-v1`. This promise
covers committed file contents, namespace/history needed by the API, and the
key-custody metadata needed to read those contents. A frozen v1 volume fixture
under `tests/fixtures/volume-v1` is the compatibility gate; every release must
pass its read and verification test. Operators must not edit volume files
directly.

The rollback policy is backup-based: take and verify a backup before upgrading.
If rollback is needed, restore that pre-upgrade backup to a fresh path and run
it with the old binary. Do not point an old binary at a volume that a newer
binary has modified. The old binary is not promised to understand changes
written by newer releases, nor is rollback an in-place downgrade.

New encodings must use explicit versioning and retain a reader for v1. A
release may not change a v1 encoding in a way that makes an existing v1 volume
unreadable. If implementation types or serializers change, the release must
keep a v1 decoder or perform a verified migration that preserves the original
v1 read path. The fixture is immutable: update it only by adding a separately
versioned fixture, never by replacing the v1 bytes.

## Volume layout

The volume root contains the `VOLUME` marker and the `journal/`, `slabs/`,
`manifests/`, and `indexes/` directories. Depending on key custody and
lineage, it can also contain `capability.key`, `key.meta`, and `volume.id`.
Journal and slab segments use 16-character, zero-padded lowercase hexadecimal
transaction or segment IDs followed by `.journal` or `.slab`.

| Object | Current bytes / role | Authority |
| --- | --- | --- |
| `VOLUME` | Exact UTF-8 bytes `agentfs-volume-v1\n`. | Format marker. |
| `volume.id` | `agentfs-volume-id-v1:` + 64 lowercase hex characters + newline. Generated once from 32 random bytes; legacy volumes may lack it until adopted. | Persistent lineage identity. |
| `capability.key` | 32 random key bytes followed by little-endian CRC32 of those bytes (36 bytes total). Readers also accept the legacy bare 32-byte form. | Secret key custody; never regenerate after loss. |
| `key.meta` | UTF-8 text with `agentfs-key-binding-v1`, custody mode, current key fingerprint, optional previous fingerprint, and CRC32 line. | Key-binding and rotation state. |
| `writer.lock`, `snapshot.lock` | Advisory lock files. | Coordination only; not committed data. |
| `indexes/trigram.bin` | Rebuildable trigram index, magic `AFSTRI\0\0`, version 3, bincode value, CRC32 trailer. A legacy plain-bincode form is also read. | Derived; journal replay is authoritative. |
| `prune.watermark` | Decimal pruned-through transaction plus a CRC32 line; rewritten atomically before covered journal segments are removed. | Durable history-pruning watermark; historical opens below it fail loudly instead of mis-replaying. |
| `indexes/compute.bin` | Rebuildable deterministic-compute memo cache, magic/versioned bincode value with CRC32 trailer. | Derived; journal replay is authoritative. |
| `replication.epoch`, `replication.lease`, `replication.membership`, `replication.prepare` | Replication fencing epoch, lease (epoch + expiry), static replica-set membership (plain or joint C_old,new), and the two-phase prepare record, each written atomically. | Synchronous-replication coordination state on replica volumes; not part of the v1 namespace format. Claims report the pre-claim recorded membership; mount startup barriers reconfiguration on a claimed majority of every recorded old set (see CONTAINMENT.md G-SYNC-3). |
| `replication.fenced` | Text marker written by `failover-ssh` into the superseded primary's directory after a fencing epoch majority holds. | Writable opens refuse while present; read-only opens unaffected. Removing it is a deliberate return-to-service decision. |
| `journal/journal.anchor` | Decimal highest-created segment id plus a mandatory CRC32 line, rewritten atomically (tmp + `sync_data` + rename) at every segment rotation inside the same dir-sync window as the new segment's dentry. | Durable journal anchor: a recorded-but-missing segment, or any gap in segment ids, fails open loudly. Absent on pre-anchor volumes (adopted on the next writable open); older readers ignore the file. |

## Slabs

A slab begins with a 16-byte header: the eight bytes `AFSLAB01`, then the
little-endian `u64` slab version (currently 1). Each chunk entry begins with a
48-byte header:

| Offset | Width | Meaning |
| ---: | ---: | --- |
| 0 | 4 | Entry magic `AFC1`. |
| 4 | 4 | Entry version, little-endian `u32`: 1 (legacy raw) or 2 (tagged). |
| 8 | 8 | Stored payload length, little-endian `u64`. |
| 16 | 32 | BLAKE3 hash of the logical chunk bytes. |

Version 1 payloads contain raw logical bytes. Version 2 payloads begin with a
codec tag and four-byte little-endian logical length: tag 0 is raw bytes, tag
1 is an LZ4 block, and tag 2 is XChaCha20-Poly1305 ciphertext containing a
tag-0 or tag-1 payload. The encrypted wrapper stores a 24-byte nonce before
the ciphertext and authentication tag. New writes use version 2; legacy
version 1 entries remain readable and are rewritten by garbage collection.

## Journal

Each journal segment is a concatenation of frames:

```text
payload_length: u32 little-endian
payload_crc32:  u32 little-endian
payload:        bincode 1.3.3 serialization of one `Event`
```

The current maximum accepted event payload is 512 MiB. The event enum and its
struct field order are defined in `src/types.rs`; transaction IDs currently
follow the four-byte bincode enum discriminant. Frames with impossible
lengths, incomplete payloads, CRC mismatch, or deserialization errors stop
replay at the last valid frame. The journal is the source of truth for
namespace and transaction replay.

The enum discriminants, field order, bincode configuration, and Rust type
representations are implementation-coupled. They are not stable schema
identifiers. Adding or reordering an event or field can affect readability of
existing journals.

`journal/journal.anchor` records the highest segment id the volume has
created and synced. It is rewritten at every segment rotation inside the
same un-synced directory window as the new segment's dentry, so a power
cut can only lose the segment and its anchor together. On open, a newest
segment id below the anchored id means a synced directory entry vanished
— outside the power-cut model — so open fails loudly instead of silently
rewinding head and dropping acknowledged transactions. Present segment
ids must also form a contiguous suffix — pruning only ever removes a
prefix, so a hole means a synced segment vanished and open fails loudly
for the same reason. Volumes created before the anchor existed adopt it
on the next writable open; readers
that predate the anchor ignore the file, and its absence is never
treated as an error.

## Checkpoint manifests

Checkpoint files use the same 16-digit transaction naming convention. Their
serialized bincode payload contains magic `AFSMFST\0`, manifest version 2,
the last transaction, next object ID, worldline snapshots, and revoked token
IDs. A little-endian CRC32 of the payload is appended. The manifest is an
accelerator; invalid or stale checkpoints fall back to journal replay.

The manifest is a bincode/Serde structure, not an independently specified
schema. It must remain rebuildable and must never be treated as the only copy
of committed namespace state.

## v1 compatibility requirements

- The root marker is stable and remains exactly `agentfs-volume-v1\n` for
  volumes using this format.
- Journal frame layout, event variant order, field order, bincode 1.3.3
  encoding, integer byte order, CRC behavior, and accepted length bounds are
  part of v1. The current `Event` variant order is `CommitBatch`,
  `CommitGroup`, `Fork`, `DagExecution`, `RevokeCapability`, `MergeCommit`.
  `FileMeta`, `CommitBatchData`, and nested structs retain their serialized
  field order. A future implementation may change internal Rust types only
  while preserving v1 decoding.
- Existing slab header and entry encodings remain readable: `AFSLAB01`, slab
  version 1, and entry versions 1 and 2. New v1 writes may use the existing
  version-2 tagged payloads but must not remove the version-1 reader.
- Checkpoints and indexes are derived. A future release may discard/rebuild
  invalid derived state, but must recover committed namespace state from the
  journal and slabs.
- Readers continue to accept the documented legacy key, identity, and index
  representations. A migration may add metadata, but may not silently change
  key material or make v1 user data unreadable.
- Release qualification must run the immutable v1 fixture test. Format
  changes also require fixtures and tests for each newly introduced format
  version. The release gate's full suite includes the v1 fixture test.

These rules are the v1 backward-readability contract. They do not promise that
an older binary can read data written by a newer release; rollback uses a
verified pre-upgrade backup and the old binary as described above.

Relevant implementation: `src/journal.rs`, `src/slab.rs`, `src/volume.rs`,
`src/index.rs`, and `src/capability.rs`.
