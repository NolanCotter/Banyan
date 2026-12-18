# Persistent format v1 contract

**Status: v1 is a supported persistent format.** Every future Banyan release
must be able to open and read volumes marked `banyan-volume-v1` or the
legacy pre-rename marker `agentfs-volume-v1` (identical v1 format; the bytes
are the product identifier only). This promise covers committed file
contents, namespace/history needed by the API, and the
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
transaction or segment IDs followed by `.journal`, `.journal2`, or `.slab`.
Both journal suffixes share one segment id space.

| Object | Current bytes / role | Authority |
| --- | --- | --- |
| `VOLUME` | Exact UTF-8 bytes `banyan-volume-v1\n` on volumes created by Banyan releases; `agentfs-volume-v1\n` on volumes created by AgentFS v0.1.x releases. Both denote the identical v1 format and readers accept either; existing markers are never rewritten. | Format marker. |
| `volume.id` | `banyan-volume-id-v1:` + 64 lowercase hex characters + newline; volumes written by AgentFS v0.1.x carry the identical content under the pre-rename prefix `agentfs-volume-id-v1:` and readers accept either. Generated once from 32 random bytes; legacy volumes may lack it until adopted. | Persistent lineage identity. |
| `capability.key` | 32 random key bytes followed by little-endian CRC32 of those bytes (36 bytes total). Readers also accept the legacy bare 32-byte form. | Secret key custody; never regenerate after loss. |
| `key.meta` | UTF-8 text with `banyan-key-binding-v1` (pre-rename volumes carry the identical layout under the `agentfs-key-binding-v1` header; readers accept either), custody mode, current key fingerprint, optional previous fingerprint, and CRC32 line. Fingerprints are BLAKE3 derivations under the domain `banyan external key fingerprint v1`; bindings written by AgentFS v0.1.x store derivations under the pre-rename domain `agentfs external key fingerprint v1`, and verification of a presented key against a stored fingerprint accepts either domain (a wrong key matches neither). | Key-binding and rotation state. |
| `writer.lock`, `snapshot.lock` | Advisory lock files. | Coordination only; not committed data. |
| `indexes/trigram.bin` | Rebuildable trigram index, magic `AFSTRI\0\0`, version 3, bincode value, CRC32 trailer. A legacy plain-bincode form is also read. | Derived; journal replay is authoritative. |
| `prune.watermark` | Decimal pruned-through transaction plus a CRC32 line; rewritten atomically before covered journal segments are removed. | Durable history-pruning watermark; historical opens below it fail loudly instead of mis-replaying. |
| `indexes/compute.bin` | Rebuildable deterministic-compute memo cache, magic/versioned bincode value with CRC32 trailer. | Derived; journal replay is authoritative. |
| `replication.epoch`, `replication.lease`, `replication.membership`, `replication.prepare` | Replication fencing epoch, lease (epoch + expiry), static replica-set membership (plain or joint C_old,new), and the two-phase prepare record, each written atomically. | Synchronous-replication coordination state on replica volumes; not part of the v1 namespace format. Claims report the pre-claim recorded membership; mount startup barriers reconfiguration on a claimed majority of every recorded old set (see CONTAINMENT.md G-SYNC-3). |
| `replication.fenced` | Text marker written by `failover-ssh` into the superseded primary's directory after a fencing epoch majority holds. | Writable opens refuse while present; read-only opens unaffected. Removing it is a deliberate return-to-service decision. |
| `journal/journal.anchor` | Decimal highest-created segment id across the combined `.journal` + `.journal2` streams, plus a mandatory CRC32 line, rewritten atomically (tmp + `sync_data` + rename) at every segment rotation inside the same dir-sync window as the new segment's dentry. | Durable journal anchor: a recorded-but-missing segment, or any gap in segment ids, fails open loudly. Absent on pre-anchor volumes (adopted on the next writable open); older readers ignore the file, and a v1 reader whose `.journal` scan cannot see anchored `.journal2` ids refuses loudly instead of replaying a truncated head. |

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

### In-memory verified plaintext cache

Reads are served through a process-wide cache of verified plaintext chunks
(64 MiB). Entries are keyed by content hash, immutable, and inserted only
after the whole chunk has satisfied its BLAKE3 content hash (or, for newly
written chunks, the hash was computed directly from those bytes). The cache
deliberately persists across close and reopen of any volume in the process:
because content addressing makes verified entries valid forever, discarding
them at close only forced the next open to re-read, re-decrypt and re-verify
identical bytes. The confidentiality consequence is bounded and explicit:
plaintext of recently accessed chunks remains in process memory after the
volume handle is dropped, until eviction or process exit. It never extends
beyond process exit, and it grants no new access — insertion requires the
volume's own key material to have produced a valid decryption or hash match,
so a reader cannot obtain plaintext from the cache that it could not have
decrypted itself. Operators with strict post-unmount plaintext-erasure
requirements should treat process exit as the erasure boundary.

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

### Journal streams and the N8 WAL

Two segment streams share one id space in `journal/`: the original
`.journal` stream and the N8 write-ahead-log stream `.journal2`. A writable
open by an N8 binary freezes the current `.journal` segment and allocates the
next id as the first `.journal2`; every later rotation (size-based or
checkpoint) stays in `.journal2`. Replay merges both streams in id order, so
the transaction sequence is continuous across the split. Frames are identical
in both streams.

`.journal2` frames can carry two `Event` variants appended at the end of the
enum (all earlier bincode discriminants are unchanged):

- `CommitGroupV2 { tx, batches, payloads }` — a namespace group commit whose
  `payloads` carries stored-entry bytes (the same version-2 tagged,
  optionally encrypted payload a slab entry holds) for chunks that are
  journal-resident instead of slab-resident. Chunks absent from `payloads`
  are slab-resident or journal-resident from an earlier commit. A commit
  whose stored entries are all at most `WAL_MAX_INLINE` (128 KiB) needs only
  one journal fdatasync for payloads plus namespace; larger chunks keep the
  slab-first ordering.
- `Backfill { tx, through_tx }` — a maintenance marker (it consumes no
  namespace transaction; `tx` mirrors `through_tx`) recording that every
  journal-resident payload from commits at or below `through_tx` has been
  written to slabs and fdatasynced. `.journal2` segments are prunable only
  when the durable frontier covers their transactions and no pending payload
  references them.

Crash ordering is preserved in both directions: slab-first commits sync slab
bytes before the journal frame that references them, while WAL payloads are
durable in the same journal frame as the namespace commit. Slab writes are
idempotent re-writes keyed by content hash, so replay re-materializes any
committed-but-not-backfilled payload. A payload frame without its commit is a
torn tail (dropped by the existing replay rules); a commit referencing a
missing payload is corruption and is refused loudly.

`journal/journal.anchor` records the highest segment id the volume has
created and synced across both streams. It is rewritten at every segment
rotation inside the same un-synced directory window as the new segment's
dentry, so a power cut can only lose the segment and its anchor together. On
open, a newest segment id below the anchored id means a synced directory
entry vanished — outside the power-cut model — so open fails loudly instead
of silently rewinding head and dropping acknowledged transactions. Present
segment ids must also form a contiguous suffix — pruning only ever removes a
prefix, so a hole means a synced segment vanished and open fails loudly for
the same reason. Because `.journal2` names are invisible to the v1
`journal_segments` scan, a v1 binary sees a newest `.journal` id below the
anchor and refuses loudly; that refusal is the compatibility tripwire that
prevents an old binary from silently truncating acknowledged WAL commits at
the first undecodable frame. Volumes created before the anchor existed adopt
it on the next writable open; readers that predate the anchor ignore the
file, and its absence is never treated as an error.

## Checkpoint manifests

Checkpoint files use the same 16-digit transaction naming convention. Their
serialized bincode payload contains magic `AFSMFST\0`, manifest version 2,
the last transaction, next object ID, worldline snapshots, and revoked token
IDs. A little-endian CRC32 of the payload is appended. The manifest is an
accelerator; invalid or stale checkpoints fall back to journal replay.

The manifest is a bincode/Serde structure, not an independently specified
schema. It must remain rebuildable and must never be treated as the only copy
of committed namespace state.

## POSIX projection attribute namespace

POSIX projection metadata lives in per-file attribute keys under the
`banyan.posix.*` namespace (`type`, `mode`, `uid`, `gid`, `atime`, `mtime`,
`ctime`, `btime`, `rdev`, `backup`, `added`). Files written by AgentFS v0.1.x
releases carry the same attributes under the pre-rename `agentfs.posix.*`
namespace. Namespace entries are never rewritten in place, so projections
(FUSE, FSKit, export) read either namespace — falling back to the legacy key
when the current key is absent — and writes always use the current
`banyan.posix.*` keys.

User extended attributes are stored in the same committed attribute map as
lowercase-hex values under `banyan.xattr.user.*` (Linux) or the equivalent
portable projection (macOS). User xattrs written by AgentFS v0.1.x releases
use `agentfs.xattr.user.*`; they are committed user data, so readers project
either namespace and a current key wins if both exist. Writes use the current
namespace, and deletion removes both forms so a legacy value cannot
unexpectedly reappear.

## Cross-rename compatibility details

The v1 promise also covers persistent or externally visible namespaces that
were renamed with the product:

- Provenance kinds already present in committed metadata, including
  `agentfs.operation`, `agentfs.derived_from`, `agentfs.merge` and
  `agentfs.wasm_write`, remain valid forever. They are historical data and
  are never normalized inside journals, manifests or state digests.
- Open-unlinked internal objects written by AgentFS v0.1.x mounts live under
  the internal prefix `\x01agentfs/orphan`; Banyan uses
  `\x01banyan/orphan`. Both are hidden from projections and cleaned as crash
  orphans, while new writable mounts allocate only the Banyan prefix.
- State-digest derivation intentionally continues to use the frozen domain
  `agentfs-state-digest-v1`. This is not a branding accident: mixed-version
  replication and doctor output must compare the same digest for the same
  logical volume state.
- SSH replication generations published by AgentFS v0.1.x live beside the
  replica in `<destination>.agentfs-generations`; new replica sets use
  `<destination>.banyan-generations`. Banyan preserves an existing legacy
  generation namespace when its managed symlink points there instead of
  forcing operators to copy or rename old generations. Upgrade the remote
  binary before sending new replication generations to that remote.
- Capability bearer tokens issued as `afs1:<payload>:<mac>` by AgentFS
  v0.1.x remain acceptable. New tokens are issued as
  `banyan1:<payload>:<mac>`; in both cases the MAC authenticates the payload.
- WebAssembly guest host effects remain available under the legacy
  `agentfs` import module as well as the current `banyan` module. The ABI,
  path allowlists and resource accounting are identical.
- Inspection JSON written by pre-rename binaries may carry
  `agentfs_build`; readers accept it as the build-negotiation field and
  version parsing accepts both `agentfs-vX.Y.Z` and `banyan-vX.Y.Z` release
  identifiers.

## v1 compatibility requirements

- New volumes are created with the `banyan-volume-v1\n` root marker.
  Volumes carrying the legacy `agentfs-volume-v1\n` marker remain exactly as
  written and stay readable under the v1 promise for volumes using this format.
- Journal frame layout, event variant order, field order, bincode 1.3.3
  encoding, integer byte order, CRC behavior, and accepted length bounds are
  part of v1. The v1 `Event` variant order is `CommitBatch`, `CommitGroup`,
  `Fork`, `DagExecution`, `RevokeCapability`, `MergeCommit`; N8 appends
  `CommitGroupV2` and `Backfill` after them, so every v1 discriminant is
  unchanged, and a v1 reader stops at the first appended variant exactly as it
  stops at any unknown frame (which is why the anchor tripwire above is
  mandatory before an old binary may open the volume).
  `FileMeta`, `CommitBatchData`, and nested structs retain their serialized
  field order. A future implementation may change internal Rust types only
  while preserving v1 decoding. `.journal2` segments are outside the v1
  contract: a v1 reader does not see them.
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
