# AgentFS

AgentFS is a from-scratch, Linux-first implementation of an **agent-native filesystem core**. It is not a POSIX clone; its kernel-compatibility path is a writable Linux FUSE projection over the atomic object core. At its center is a working storage engine plus CLI built around a different claim:

> The truth should not be a mutable tree of files. The truth should be immutable content, an append-only transaction log, and cheap temporal namespaces projected over that content.

That matters for agents because agent workloads are not editor workloads. Agents ingest thousands of small files, fork workspaces for speculative attempts, rewrite generated artifacts, scan large corpora in parallel, need provenance, and often abandon or merge branches of work. POSIX makes those operations look like slow, fragile sequences of mutable path operations.

## What is implemented

- **Immutable content cells**: file data is split into chunks, hashed with BLAKE3, deduplicated, and appended to slabs.
- **Content-defined chunking**: files over 1 MiB use rolling content-defined boundaries, so inserting bytes near the front of a large file does not invalidate every later chunk. BLAKE3 remains the identity layer; the rolling hash only chooses boundaries.
- **Vectored slab appends with an io_uring data-plane prototype**: one batch commit writes many chunks with vectored I/O instead of one syscall per file. On Linux kernels supporting `WRITEV`, appends go through a synchronous io_uring submission path with automatic fallback to portable `writev`; set `AGENTFS_DISABLE_IO_URING=1` to force the fallback.
- **Worldlines**: namespaces are persistent copy-on-write maps. `fork` creates an isolated branch without copying file data or cloning the whole namespace tree.
- **Atomic mixed batch commits**: many file upserts and deletes become one journal transaction rather than thousands of independent half-visible operations.
- **Operation-DAG execution**: an agent can submit a dependency-aware graph of reads, deterministic byte computations, overlay-aware queries, writes, deletes, forks, and merges. Pure operations in each topological level run in parallel; mutations are staged through a logical overlay and flushed through atomic cross-worldline commit groups.
- **Object capabilities and bearer tokens**: library users can hand an agent a `ScopedVolume` restricted to one worldline and explicit read/write/query/fork/merge authority. Signed bearer tokens make those capabilities portable across processes; they support expiration and journaled per-token revocation.
- **Incremental copy-forward garbage collection**: `gc` copies live immutable chunks out of slabs that actually contain dead chunks, synchronizes replacement slabs, then reclaims victim slab files. Clean slabs are not rewritten; a crash can leave duplicates but not dangling content.
- **Bounded persistent derived indexes**: exact byte-substring queries use a rebuildable trigram index keyed by immutable content identity. Source-oriented exact ASCII identifier lookup uses the same derived-index plane. Index memory/disk growth is capped; high-entropy binary or over-budget content is marked as skipped and falls back to exact verification scans. Candidates are always verified against real file bytes, so indexes can be discarded without affecting correctness.
- **Streaming ingestion and reads**: `put_reader` and streaming mixed batches ingest arbitrarily large input through incremental content-defined chunking with memory bounded by one maximum-size chunk. `VolumeReader`, CLI `get`, CLI `put --file`, stdin import, and bulk import/export stream file contents rather than materializing whole artifacts. Import preserves host symlinks as AgentFS symlink objects (never followed, so links cannot leak host files from outside the source tree) and export recreates them; other non-regular files are skipped and counted.
- **Time travel**: the journal is replayable. `--at TX` opens a read-only historical view at or before a transaction (a transaction beyond the head is rejected rather than silently opening the head).
- **Three-way merge**: branches remember their fork base and can merge non-conflicting changes, with strict/source/target file-level behavior plus line-oriented text merging for non-overlapping edits.
- **First-class metadata**: arbitrary string attributes and provenance records live in file metadata rather than sidecar files.
- **Parallel reads and content query**: reconstruction and search fan out across cores.
- **Crash-conscious write ordering**: chunk slabs are written before namespace commits. `DataAndJournal` is the default durability mode; `Relaxed` exists for disposable agent workspaces and benchmarks. Volume creation syncs the marker file, capability key, subdirectories, and first journal segment (including the root's own entry in its parent) before returning, so the scaffold itself survives the same power-loss window later commits are protected against.
- **Verification and checkpointing**: `verify` rehashes every unique chunk; `checkpoint` writes a namespace manifest and rotates the journal. `afs doctor` goes further without erroring on damaged volumes: it rehashes every chunk (counting missing/unreadable/decode-failing chunks as bad), cross-checks that every namespace chunk reference resolves and sums to the recorded file size, detects missing or unreferenced slab files, journal segment gaps, corrupt/future manifests, capability-key shape, custody, permission, and binding problems, and derived-index corruption (reported separately, since indexes are rebuildable). It also reports retained-history chunk references that no longer resolve — nonzero after an intentional `--reclaim-history` GC, alarming otherwise. `afs repair` acts on the derived-state findings only: it deletes corrupt index files (they rebuild lazily), writes a fresh checkpoint and removes corrupt or future-dated manifests, and with `--reclaim-slabs` removes slab files the chunk index no longer references. It never deletes namespace data to silence a report.
- **Sandboxed computation**: DAG `wasm` operations execute importless WebAssembly modules with fuel and memory limits. Modules live in the volume, and successful deterministic transforms are memoized in a persistent derived content-addressed cache.
- **Intent-bearing journal**: successful DAG executions are journaled as `DagExecution` records containing the canonical graph JSON, graph hash, and resulting transaction IDs; `dag-history` exposes that audit trail.
- **Cross-process writer exclusion and live snapshot coordination**: writable opens take an advisory exclusive `flock` on `writer.lock`, preventing cooperating processes from corrupting the single-writer journal. Mutation critical sections also hold `snapshot.lock` shared; live backup/replication holds it exclusively, so backups can coordinate with a mounted writer without closing it. Lock-free read-only opens expose the newest consistently replayed journal prefix without truncating recovery tails, and perform no writes at all (no directory/slab/journal scaffold creation, O_RDONLY handles), so snapshots stored on read-only media open cleanly.
- **Reed-Solomon erasure coding over local and SSH shard sites**: `erasure_encode`/`erasure_decode` split a byte string into `k` systematic data shards plus `m` parity shards over GF(256); any `k` shards reconstruct the original bytes exactly. The codec provides no integrity by itself: callers must checksum shards and treat a corrupt shard as lost (`ErasureCoded::decode_with` ties decoding to the encoded layout). `erasure-spread`/`erasure-gather` place and reassemble whole directory trees across heterogeneous sites — local directories or SSH destinations (`[user@]host:/absolute/path`, with `--ssh-port`/`--ssh-identity`) — one shard index per site. Spread uploads each object through a staging temp (local `.<name>.tmp-<pid>` or remote `.upload-<pid>`), fsync, atomic rename, and a post-rename `syncfs` covering the parent directory entry — verified at the syscall level (`fsync` → `renameat2` → `syncfs`). It writes digest-named shards and a per-site manifest committed last, and is resumable: committed objects are detected by digest match and skipped, stale staging temps are cleaned by the resuming writer, while a manifest that disagrees with a previous spread is refused rather than overwritten. Gather lists the per-site manifest set, verifies each shard against its manifest BLAKE3 before decode (a corrupt shard is warned about and treated as lost), tolerates unreachable sites as shard loss, fails explicitly when fewer than `k` shards survive, and only publishes reconstructed files whose whole-file BLAKE3 matches the manifest — atomically, so a crash mid-gather never leaves a partial file at the destination. Every site object path is validated against traversal (`..`, absolute, control characters) before use on either end. Crash consistency is fault-injection tested (`AGENTFS_ERASURE_FAULT`, off by default): kill -9 mid-upload (local and severed-SSH), crash after shard rename but before manifest commit, after manifest commit but before `.site-index` markers, and mid-gather before publish — each proven to leave no partial committed object and to resume to a byte-identical, verified no-op-re-run state. Boundaries: exactly one spread writer per site set at a time (a second writer of different content hits the divergent-manifest refusal; concurrent same-content writers race staging temps — unsupported); a gather running during an active spread sees only committed manifests and fails loudly on an under-replicated in-flight file rather than publishing a guess; remote sites require GNU coreutils (`dd conv=fsync`, `sync -f`, `mv -T`) — a remote without them fails loudly rather than silently skipping durability.
- **Writable POSIX/FUSE projection**: `afs mount` projects one worldline into a hierarchical writable filesystem, optionally synchronously replicating writable commits over SSH. Slash-separated object keys become directories. File data uses bounded writeback caching (64 MiB) and flush/fsync/release commits through copy-on-write atomic journal transactions. Namespace mutations commit synchronously. Recursive directory rewrites are one prefix transaction; open-unlinked files and replaced open rename targets preserve correct handle semantics through hidden orphan objects. Stable inodes, sparse range writes, truncation, chmod/chown metadata, binary `user.*` xattrs, hard links, symbolic links, mmap writeback, `copy_file_range` (explicit-offset form; file-position form falls back to the kernel's generic copy), regular-file `mknod` and real FIFO rendezvous nodes (device/socket nodes are refused rather than faked), and `statfs` (reporting the capacity of the host filesystem holding the volume) are supported. Impossible POSIX file/directory path collisions are deterministically omitted instead of silently aliased.

## Storage layout

```text
volume/
  VOLUME                    format marker
  volume.id                 non-secret persistent 256-bit lineage identity
  slabs/0000000000000001.slab
    slab header
    repeated entries: entry header + content bytes
  journal/0000000000000001.journal
    repeated frames: length + crc32c + bincode event
  manifests/00000000000000xx.manifest
    optional namespace checkpoints
  indexes/trigram.bin, indexes/compute.bin
    derived indexes and deterministic-compute memo cache
  capability.key
    local key for signed bearer capability tokens and chunk encryption (mode 0600);
    absent when the volume is bound to an external key
  key.meta
    optional non-secret CRC-protected external-key binding and key fingerprint
  writer.lock
    advisory writable-process lock
  snapshot.lock
    shared/exclusive mutation-vs-backup coordination lock
```

Slab chunks are immutable. Journal events are immutable. Manifests are derived state, not the source of truth. Deleting or rewriting a file changes namespace metadata; it never edits bytes in place.

## CLI quick start

```sh
# Build. On Nolan's machines prefer Forge.
forge build --release
# or: cargo build --release

VOL=/tmp/agentfs-demo
./target/release/afs init "$VOL"

printf 'hello agents\n' | ./target/release/afs put "$VOL" notes/hello.txt
./target/release/afs get "$VOL" notes/hello.txt
./target/release/afs tag "$VOL" notes/hello.txt kind note
./target/release/afs query "$VOL" --contains hello --tag kind=note

# Submit a whole dependency-aware workspace transformation as one graph.
cat >/tmp/agentfs-dag.json <<'JSON'
[
  {"op":"const","id":"hello","text":"hello "},
  {"op":"const","id":"world","text":"world"},
  {"op":"write","id":"write-a","path":"scratch/a.txt","input":"hello"},
  {"op":"write","id":"write-b","path":"scratch/b.txt","input":"world"},
  {"op":"read","id":"read-a","path":"scratch/a.txt","depends_on":["write-a"]},
  {"op":"read","id":"read-b","path":"scratch/b.txt","depends_on":["write-b"]},
  {"op":"concat","id":"combined","inputs":["read-a","read-b"]},
  {"op":"write","id":"write-output","path":"out.txt","input":"combined"},
  {"op":"delete","id":"delete-b","path":"scratch/b.txt","depends_on":["read-b"]}
]
JSON
./target/release/afs dag "$VOL" --file /tmp/agentfs-dag.json

# Cheap speculative branch.
./target/release/afs fork "$VOL" main experiment
printf 'experimental\n' | ./target/release/afs put "$VOL" notes/hello.txt --worldline experiment
./target/release/afs diff "$VOL" main experiment
./target/release/afs worldlines "$VOL"

# Merge strict, choose a side, or use line-oriented text merging.
./target/release/afs merge "$VOL" experiment main --prefer text

# Issue, use, and revoke portable worldline capabilities. Tokens are secrets.
TOKEN=$(./target/release/afs issue-token "$VOL" experiment --read-only --expires-in-seconds 3600)
./target/release/afs revoke-token "$VOL" "$TOKEN"

# Read-only historical view at transaction 1.
./target/release/afs --at 1 get "$VOL" notes/hello.txt

# Erasure-code one host file into k data + m parity shards (any k reconstruct),
# with a BLAKE3 integrity manifest verified on decode.
./target/release/afs erasure-encode ./big.bin /mnt/site-shards --data 4 --parity 2
./target/release/afs erasure-decode /mnt/site-shards ./big.restored
# Or spread a whole tree across one shard site per shard, then gather it back
# from any k surviving sites (each file is digest-verified on reconstruction).
# The base may be local or remote (`[user@]host:/absolute/path`); site-NN
# children are expanded/discovered under it.
./target/release/afs erasure-spread ./worktree /mnt/sites --data 4 --parity 2
./target/release/afs erasure-gather /mnt/sites ./worktree.restored
# Sites may also be mixed local + SSH explicitly; --site order is free because
# each site records its real shard index in a `.site-index` marker. Re-running
# a spread skips already-committed objects (resumable), and an unreachable
# site is a typed warning during gather, not a fatal error.
./target/release/afs erasure-spread ./worktree \
    --site /mnt/fast/site --site ops@dr.example:/vol/erasure --data 4 --parity 2
./target/release/afs erasure-gather \
    --site /mnt/fast/site --site ops@dr.example:/vol/erasure ./worktree.restored

# Bulk operations. Export refuses to overwrite existing host files unless --force is given.
./target/release/afs import "$VOL" ./some-directory --prefix corpus --batch 512
./target/release/afs export "$VOL" ./restored --prefix corpus

# Blocking read-only POSIX snapshot; unmount with fusermount -u /tmp/agentfs-mnt.
mkdir -p /tmp/agentfs-mnt
./target/release/afs mount "$VOL" /tmp/agentfs-mnt

./target/release/afs inspect "$VOL"
./target/release/afs stats "$VOL"
./target/release/afs verify "$VOL"
./target/release/afs doctor "$VOL"
./target/release/afs repair "$VOL"
./target/release/afs checkpoint "$VOL"
./target/release/afs backup "$VOL" /mnt/backups/agentfs-volume
# Or coordinate with a live mounted writer without closing it:
./target/release/afs backup "$VOL" /mnt/backups/agentfs-volume --live

# Asynchronous network DR over SSH. The remote destination is a symlink that
# is switched only after the new generation verifies remotely. IPv6 scp-style
# destination syntax is not currently supported.
./target/release/afs replicate-ssh "$VOL" user@backup-host:/srv/agentfs/replica
# Legacy pre-identity sources first get an explicit operator-approved identity:
# ./target/release/afs adopt-volume-id "$VOL"
# A remote generation created before volume.id existed must be reconciled once
# after verifying it really belongs to this source:
# ./target/release/afs replicate-ssh "$VOL" user@backup-host:/srv/agentfs/replica \
#   --adopt-unidentified-replica
# Inspect replication health and transaction lag without mutating either side:
# ./target/release/afs status-ssh "$VOL" user@backup-host:/srv/agentfs/replica
# Restore the currently published remote generation into a fresh local volume:
# ./target/release/afs restore-ssh user@backup-host:/srv/agentfs/replica \
#   /tmp/agentfs-restored
# Continuous low-lag asynchronous replication can run in watch mode; pair it
# with bounded retention because every source transaction produces a generation:
# ./target/release/afs replicate-ssh "$VOL" user@backup-host:/srv/agentfs/replica \
#   --watch 30 --keep-generations 4
# Optional bounded rollback retention after a successful publication (default:
# retain every generation). This keeps the newest four valid generations:
# ./target/release/afs replicate-ssh "$VOL" user@backup-host:/srv/agentfs/replica \
#   --keep-generations 4
# External-key volumes also need a prepositioned key path on the remote host:
# ./target/release/afs --key-file "$KEY" replicate-ssh "$VOL_EXT" \
#   user@backup-host:/srv/agentfs/replica --remote-key-file /secure-keys/agentfs-demo.key

# Experimental synchronous SSH replication is available for a writable FUSE
# mount. The destination must be a dedicated direct replica volume initialized
# as an exact copy of the source, not a managed asynchronous generation symlink.
# Every writable commit then prepares and commits its transaction remotely
# before the write is acknowledged locally:
# ./target/release/afs mount "$VOL" /mnt/agentfs \
#   --sync-ssh user@backup-host:/srv/agentfs/sync-replica \
#   --sync-remote-afs /home/user/.local/bin/afs
# Repeat --sync-ssh for static multi-replica redundancy. The current mode is
# all-of-N: every configured replica must prepare and commit before the write
# is acknowledged, so one unavailable replica stops synchronous writes rather
# than reducing durability silently:
#   --sync-ssh user@backup-a:/srv/agentfs/sync-replica \
#   --sync-ssh user@backup-b:/srv/agentfs/sync-replica

# Optional external key custody: the operator-owned key is not stored in or
# copied with the volume. Keep it separately; losing it makes chunks unreadable.
KEY=/secure-keys/agentfs-demo.key
VOL_EXT=/tmp/agentfs-demo-external
./target/release/afs --key-file "$KEY" init "$VOL_EXT"
printf 'secret\n' | ./target/release/afs --key-file "$KEY" put "$VOL_EXT" secret.txt
./target/release/afs --key-file "$KEY" backup "$VOL_EXT" /tmp/agentfs-external-backup

# Move an existing volume's key out without changing key bytes or token validity.
./target/release/afs --key-file "$KEY" migrate-key "$VOL"
# Move it back later with the same global --key-file argument:
./target/release/afs --key-file "$KEY" migrate-key "$VOL" --in-volume

# Rotate an external key in place. The operator key path stays stable; AgentFS
# uses <key>.next and <key>.prev sidecars for crash-safe activation/cleanup.
./target/release/afs --key-file "$KEY" rotate-key "$VOL_EXT"
```

Run `./target/release/afs --help` or a subcommand with `--help` for exact flags.


## Operation DAGs

The DAG plane is the first implementation of the core AgentFS thesis: agents should submit workspace transformations, not emulate thousands of tiny filesystem syscalls. A graph is a JSON list of operations. Every operation has a unique `id`; `input`, `inputs`, and `depends_on` define data and ordering dependencies.

Implemented operations:

- `const`: literal bytes from UTF-8 `text` or `hex`
- `read`: read a file, including writes staged by earlier dependency levels
- `slice`: byte-slice an operation output
- `concat`: concatenate operation outputs
- `replace`: replace every occurrence of a byte string
- `hash`: produce a raw BLAKE3 digest
- `hex_encode` / `hex_decode`: transform bytes to and from hexadecimal text
- `reverse`: reverse byte order
- `wasm`: execute an importless, fuel- and memory-metered WebAssembly transform stored as volume content
- `query`: parallel logical overlay-aware query; outputs newline-separated paths when consumed as bytes
- `write`: stage a file write, with optional attrs/provenance
- `delete`: stage a file delete
- `fork`: flush pending writes, then fork a worldline
- `merge`: flush pending writes, then merge a worldline

Execution semantics:

1. The graph is validated for duplicate ids, missing dependencies, cycles, unordered reads/writes/deletes to the same `(worldline, path)`, and unordered mutations affecting worldlines used by fork/merge barriers. Submissions are also bounded before execution (100,000 operations and 64 MiB of canonical graph JSON), so oversized graphs are rejected without partial commits and the journaled `DagExecution` record always fits comfortably under the journal frame cap.
2. Pure operations (`const`, `read`, `slice`, `concat`, `replace`, `hash`, `hex_encode`, `hex_decode`, `reverse`, `wasm`, `query`) in the same topological level execute in parallel.
3. Writes and deletes do not commit immediately. They enter a logical overlay, so dependent reads see the graph's intended future state.
4. `fork` and `merge` are barriers: pending overlay state is flushed first, so branches are created from the graph-visible state.
5. Each flush is one atomic mixed upsert/delete journal transaction across every affected worldline. Writes then deletes of a newly-created uncommitted file collapse to a no-op; overwrite-then-delete of a committed file remains a delete.
6. Writes produced by a DAG automatically carry `agentfs.operation` and `agentfs.derived_from` provenance records in addition to caller-supplied provenance.

The CLI accepts the same operation enum as JSON:

```sh
./target/release/afs dag /tmp/agentfs-demo --file plan.json
# or stdin
cat plan.json | ./target/release/afs dag /tmp/agentfs-demo
```

The output report lists executed operations and the worldline transactions created by overlay flushes, forks, and merges. A successful execution also writes a journaled `DagExecution` intent record; inspect it with `afs dag-history VOLUME`.

### WebAssembly transform ABI v0

`wasm` modules are data in the volume, not host paths. A module must export linear memory as `memory`, `alloc(len: i32) -> i32`, and `transform(ptr: i32, len: i32) -> i64`. The host writes input at the allocated pointer. The transform result packs the output pointer into the high 32 bits and output length into the low 32 bits. No imports are supplied: guest code cannot perform I/O, read clocks, or access host randomness. Fuel, memory, module size, and output size are bounded. Successful `(module hash, input hash, resource parameters)` executions are memoized in the derived persistent compute cache; deleting `indexes/compute.bin` only loses reuse, never correctness.

## Benchmark evidence

Benchmarks were run on `user@192.0.2.9` (8 QEMU vCPUs, ext4, shared host with variable load) using the release binary. Workload: 10,000 unique synthetic files of 4 KiB each, 39.06 MiB total. AgentFS ingest used `Durability::Relaxed`; the host baseline wrote the same files sequentially with normal host filesystem calls on the same disk. Reads were warm-cache parallel reads. The synthetic payload is deliberately high-entropy, so the content query exercises the bounded-index exact-scan fallback. These are microbenchmarks, not a universal throughput guarantee.

| operation | AgentFS observed | host-file baseline | approximate result |
|---|---:|---:|---:|
| batch ingest | 67,295 files/s, 262.9 MiB/s | 5,844 files/s, 22.8 MiB/s | ~11.5x files/s |
| parallel readback | 273,413 files/s, 1.04 GiB/s | 41,240 files/s, 161 MiB/s | ~6.6x files/s |
| exact content query | 103,393 files/s, 39 MiB in 96.7 ms | not measured | parallel exact verification |

The important part is not the exact number. It is the shape of the design: bulk ingestion avoids per-file namespace commits and per-file write syscalls, while reads and search are naturally parallel because chunks are immutable.

## Library sketch

```rust
use agentfs::{Volume, WriteFile};

let volume = Volume::create("/tmp/agentfs-vol")?;
volume.put_batch("main", vec![
    WriteFile::new("notes/a.txt", b"hello".to_vec()),
    WriteFile::new("notes/b.txt", b"world".to_vec()),
])?;
volume.fork("main", "experiment")?;
let bytes = volume.get("experiment", "notes/a.txt")?;
# assert_eq!(bytes, b"hello");
```

## Volume lineage identity

Newly created volumes contain `volume.id`, a non-secret 256-bit lowercase-hex lineage identity in the strict form `agentfs-volume-id-v1:<64 hex>`. It is not encryption key material and may be replicated with ciphertext. Its purpose is operator-error prevention: backups and SSH replicas can prove they are continuing the same volume lineage instead of silently overwriting an unrelated volume. It is not a malicious-host security boundary; anyone who can write the volume metadata can rewrite it.

Volumes created before this format did not have the file. A read-only open preserves that legacy state; `afs adopt-volume-id` explicitly binds a legacy volume to a fresh random identity through a synced temporary file, atomic rename, and directory sync. Adoption is idempotent, but deliberately not implicit: two pre-identity copies cannot prove whether they share lineage, so operators must adopt the source first and let backup/replication propagate that identity. Backup/replication operators should therefore adopt legacy sources explicitly before relying on lineage enforcement. A malformed, symlinked, or non-regular identity file fails closed. Backup destinations and replica promotion with a different identity are refused. SSH replication also refuses conflicting remote generations and requires the explicit `--adopt-unidentified-replica` migration flag when the current remote generation is legacy-unidentified.

## Canonical state digest

`afs inspect VOLUME` reports the head transaction, lineage identity, writer-lock observation, pending two-phase replication preparation (when present), and a canonical BLAKE3 state digest without deep chunk verification or writable-open recovery. The digest is derived, never stored, and uses an explicit `agentfs-state-digest-v1` length-delimited encoding of the logical namespace: worldlines, file metadata and chunk hashes, object allocation state, fork/merge snapshots, and revoked capability tokens. Two exact replicas of the same logical state therefore agree even after independent close/reopen or checkpoint/replay paths. Equal transaction heights with different digests are divergent or corrupt states, not interchangeable replicas. The digest is a consistency oracle, not a fencing proof: because it describes only the current state, a lagging replica also differs; SSH replication combines it with the immutable publication transaction embedded in each managed generation name before deciding whether a remote copy is safe to replace.

## Logical transaction replication frames and synchronous SSH writes

`Volume::replication_frames_since` exports contiguous committed journal transactions as self-contained frames containing the exact event plus content-addressed chunk payloads in their stored compressed/encrypted representation. Each frame carries canonical before/after state digests. `Volume::apply_replication_frame` authenticates chunk payloads before writing them, writes and syncs slabs before the journal event, requires exact contiguous transaction order and a matching base digest, treats an identical repeated transaction as an idempotent retry, and refuses a different event at the same height as divergence. The two-phase `prepare_replication_frame` / `commit_prepared_replication_frame` pair adds a synced atomic `replication.prepare` recovery record: prepare exposes nothing in the namespace, commit removes the record only after journal commit and digest verification, and retrying after a crash is idempotent. Hidden `afs replication-prepare` / `afs replication-commit` endpoints expose those operations for a remote transport.

The library also exposes a transport-independent `ReplicationCoordinator` hook. When a coordinator is installed, the primary write path constructs the frame from the exact pre-commit state, sends remote prepare before its local journal commit, performs the local journal commit, and waits for remote commit before acknowledging the write. `afs mount --sync-ssh [user@]host:/absolute/replica` installs an SSH implementation of that hook for a writable FUSE mount. The option is repeatable; by default the multi-replica mode is all-of-N: every configured replica must prepare and commit, one failed prepare best-effort aborts the prepares already staged because the primary has not journaled the transaction, and a commit-stage failure leaves replica states visible for deterministic startup reconciliation. `--sync-ssh-quorum Q` (a strict majority of the destinations is required) instead acknowledges a write once Q replicas have prepared and committed; lagging minority replicas catch up from exported journal frames during the next mount startup, failing closed if that history was pruned. In quorum mode, mount startup itself tolerates a transport-unreachable minority: each destination is probed first, replicas that cannot be reached at all are skipped as a degraded minority (with a loud stderr warning), and startup proceeds as long as at least Q replicas connect and claim — preserving the quorum intersection guarantee, because every writer must still prepare and commit on Q of the configured set. A replica that answers the probe but is inconsistent (digest mismatch, lineage conflict, ambiguous prepared transaction, or a conflicting lease) is a split-brain signal and always fails startup closed rather than being silently degraded; divergence cannot self-heal and requires operator reconciliation regardless. Startup aborts (validation failure or below-quorum) best-effort release the speculatively claimed leases, since the FUSE session never started and no write could exist under them, so the operator retry or failover is not lease-blocked. The destination must be a dedicated direct replica volume directory initialized as an exact head/state/lineage copy of the source; it is deliberately different from the immutable generation symlinks used by asynchronous `replicate-ssh` and must not be concurrently reused as a rollback generation. Replica probe, epoch claim, validation, reconciliation, and agent spawn run in parallel across the replica set, so startup latency is the slowest replica rather than the sum of all of them. Startup validation requires a healthy replica, matching `volume.id`, equal head transaction and canonical state digest, and a free writer lock. If a prepared transaction is present, startup claims the newer epoch and reconciles it deterministically before accepting writes: commit retry when the primary already contains the exact transaction/digest, abort when the primary never journaled that next transaction, and fail closed otherwise. SSH prepare/commit/abort during the write phase run through a persistent per-replica replication agent: a hidden `afs replication-agent` process spawned over the private per-mount OpenSSH control connection, speaking length-prefixed bincode frames on stdin/stdout. The agent opens the replica once and holds it (including the writer lock) for the whole mount, so a replicated transaction costs one round trip instead of a process spawn plus a full volume open and journal scan — write latency stays flat as history grows instead of scaling linearly with journal size. Startup validation and reconciliation deliberately still use transient one-shot commands so the replica writer lock is observably free before the mount takes ownership, and on clean unmount the mount joins its renewal thread so endpoint destructors kill the agents deterministically rather than leaking writer locks. The agent also strengthens commit scoping: it refuses to commit or abort a prepared transaction other than the exact one named by the writer. Multi-replica prepare/commit calls fan out to per-endpoint worker threads, each owning its agent connection behind a bounded FIFO queue. A write is acknowledged as soon as the quorum outcome is decided — never delayed by stragglers — while queue ordering guarantees a slow replica still receives every operation in issue order. Endpoint queues are bounded twice: 256 operations (meaningful lag tolerance for transient slowness) and 64 MiB of frame payload bytes per endpoint (the real memory bound, since worst-case frames carry up to the 16 MiB transaction write cap). A replica that outruns both bounds misses whole transactions and, because frame contiguity then rejects later prepares, is degraded until the reintegration loop re-covers it; replicas persistently slower than the write rate degrade regardless of depth, which is what reintegration is for. A background reintegration loop runs for the whole mount: every few seconds it retries replicas that were unreachable at startup or whose agent transport died mid-mount, re-claiming and validating them exactly the way startup does, reconciling any prepared transaction, then streaming catch-up frames through the reinstalled endpoint's ordered queue until the replica reaches the current source head — no remount required. Ordering safety comes from the endpoint FIFO rather than write-path locking: catch-up operations and live writes travel in one ordered queue, the replica enforces frame contiguity, and every round re-exports from the replica's committed height, so holes left by live writes that arrived before their base are refilled by later rounds and none can survive past the moment the replica reaches the head. A replica that answers but is divergent at equal height is never reintegrated — same-height digest mismatch is a split-brain signal and still requires operator reconciliation. Reclaiming a replica whose previous agent lease has not expired can delay reintegration until the lease lapses, because an online writer must never break a lease it cannot prove is its own. A replica that hangs rather than fails can therefore no longer wedge acknowledged writes for the ssh timeout in quorum mode. Waiting only ever continues while the quorum outcome is genuinely undecided, because correctness forbids guessing. It remains expensive for write-heavy workloads compared with ordinary local replication. Startup atomically claims the next durable `replication.epoch` under a replica-local flock, which also records a 60-second `replication.lease` owned by that epoch; a claim is refused while another writer's lease is valid unless an explicit `--break-lease` takeover is requested. The mount renews its leases every 20 seconds through the same ordered endpoint queues as writes, completing at quorum without waiting for stragglers — waiting for every replica would let one hung replica stall renewal rounds past the lease TTL and fence a healthy writer. It fences itself (refusing all later writes) if renewal cannot reach a quorum, so a writer that loses the replica set stops writing instead of continuing unfenced. On clean unmount the writer stops renewing and releases its leases on every replica, so a restart or failover can claim the next epoch immediately; a crash or kill skips the release, which is exactly what the lease expiry protects against. Each claim also binds the replica to the static replica set through a canonicalized, order-insensitive `replication.membership` file: claiming with a different set is refused unless the operator explicitly passes `--adopt-sync-membership` (mount) or `--adopt-membership` (failover). Reconfiguration can be a two-phase joint transition: `replication-claim --joint-begin` records the intermediate C_old,new state, during which any claim must be able to fence a majority of *both* sets, and `--joint-finalize` then commits C_new. A one-shot adoption is still accepted only when the new set contains a majority of the old one. This is a joint-consensus-style membership guard on a static replica set, not a replicated log with elected leaders. Prepare and commit endpoints validate that epoch while holding the epoch lock shared, so a later failover/claim immediately fences stale writers: their subsequent prepares fail before they can write a local journal commit, and their prepared transactions cannot commit under the old epoch. This is single-replica stale-writer fencing, not quorum consensus.

This remains an experimental synchronous-write mechanism with quorum commit, epoch fencing, leases, and joint membership transitions — but **not automatic failover**. Static replica sets increase redundancy; without `--sync-ssh-quorum` writes stop when any replica is unavailable, and even with a quorum a majority must be reachable and prepared. The epoch files plus time-based leases fence writers already known to be stale on each replica, and failover is operator-initiated through `afs failover-ssh`: there is still no lease election or safe automatic election, so automation must not promote a new primary without operator confirmation that the old one is dead (or an external fencing layer), and permanently failed replicas must be restored or reconfigured explicitly. Lease expiry uses each replica host's clock, so cross-host clock skew widens (never silently removes) the takeover window. Failure after remote prepare but before remote commit, or an SSH commit reply lost after a successful remote commit, creates an ambiguous outcome. AgentFS handles local in-memory state conservatively after a durable local journal write, but mount startup reconciles a replica `replication.prepare` only when the primary state makes the commit/abort outcome unambiguous and otherwise refuses to start. Frames are memory-resident and conservatively include every chunk referenced by their event. Pruned journal history, history-reclaiming GC, or missing chunks make historical frame export/apply fail closed; operators must use full generation replication in those cases. Encryption-key rotation rewrites chunk custody outside the journal, so `rotate_encryption_key` is deliberately refused while a synchronous coordinator is installed; rotate the primary and every replica together offline instead.

## SSH failover

**Replica reseed procedure.** When a synchronous replica diverges beyond journal catch-up (for example after its missing history was pruned on the primary), the replica must be reseeded rather than reconciled in place. The simple procedure is offline: unmount the writer, replace the replica directory with a byte copy of the stopped source volume (`cp -a` or rsync of the canonical volume files), verify it with `afs doctor` and a matching `afs inspect` state digest, then remount — validated end-to-end against the production binary. Copying a running volume file-by-file is not crash-consistent, so a zero-downtime reseed must copy from a filesystem-level snapshot (LVM, ZFS, or btrfs) of the source or of a healthy replica instead; the snapshot is crash-consistent by construction and journal replay completes it on first open. Never seed a replica from `replicate-ssh` generation symlinks or from a live directory copied without a snapshot.

`afs failover-ssh VOLUME TARGET --replica host:/path [--replica ...]` is the operator-initiated failover step for a synchronous replica set. It refuses while the old primary's writer lock is held or unprobeable, requires the target to be a fresh directory, validates each replica's identity against the old primary, and only accepts replicas that are healthy and self-consistent (doctor and inspect agree, writer lock free, no ambiguous prepared transaction). It then requires a majority of the static replica set to agree on one exact `(transaction, state digest)`; a higher transaction known to only a minority is never promoted, and same-height divergent replicas fail closed. Before copying, it claims a newer durable `replication.epoch` on every healthy replica, which fences the old primary's stale writers on a majority; the claim also requires the old writer's 60-second lease to have expired unless `--break-lease` is passed after confirming the old primary is dead. The chosen replica's canonical files are transferred to a staging directory, rehashed, digest-checked, and lineage-checked locally, then atomically published with `renameat2(RENAME_NOREPLACE)` and promoted with a writable open plus checkpoint. This is a safe manual failover primitive, not automatic election: the operator must ensure the old primary cannot be restarted as a writer, since whoever claims the next epoch wins and there is no lease or membership service to arbitrate that race.

## Synchronous replica-set status

`afs status-sync-ssh VOLUME --replica host:/path [--replica ...]` is the non-mutating health view for a synchronous replica set. For each direct replica it reports the head transaction, canonical state digest, prepared transaction, writer-lock observation, lease epoch/expiry, recorded replica-set membership (and whether it matches the requested set), verification count, and its relation to the local source (match, lag, ahead, same-height divergence). It also reports the majority-agreed state and whether that agrees exactly with the source. It exits nonzero unless a majority agrees with the source and no replica is ahead, same-height divergent, prepared, writer-locked/unknown, or bound to a different replica-set membership than requested (recorded membership drift is unsafe even though it never blocks the read-only probe itself). It never claims an epoch, prepares anything, or writes to a replica, so it is a probe rather than a fencing primitive.

## SSH replication status

`afs status-ssh VOLUME [user@]host:/absolute/replica` is the non-mutating operational inspection path for asynchronous DR. It resolves the managed remote symlink, requires clean remote doctor output, validates the reported lineage identity against the local source, and reports source/replica transaction heads, canonical state digests, same-height divergence, post-publication mutation, writer-lock state, replication lag, replica-ahead transactions, verification counts, and the exact generation path. It prints that machine-readable report before exiting nonzero when the replica is divergent, post-publication-mutated, or writer-locked/unknown. It does not transfer bytes, pause writers, publish anything, or prove that a concurrent write cannot arrive immediately after the report; writer-lock inspection is a fail-closed observation with a race after it is taken, not fencing. Automation must treat status as a health/lag probe rather than a fencing primitive. External-key volumes require the usual local `--key-file` plus remote `--remote-key-file` pair.

## SSH disaster restore

`afs restore-ssh [user@]host:/absolute/replica /local/fresh-destination` restores the generation currently referenced by a managed SSH replica symlink. The destination must be a fresh local directory path; the command is deliberately not an overwrite or in-place rollback primitive. It resolves the remote symlink inside the managed generation base, requires a clean remote `afs doctor` report (including the strict lineage field), transfers only the canonical managed volume files with rsync checksum comparison while refusing symlinks, syncs the staged copy, reopens it locally, verifies that its transaction head matches the verified remote generation, rehashes every chunk, compares the restored `volume.id` with the remote doctor identity, and only then publishes the directory with a `renameat2(RENAME_NOREPLACE)` atomic rename followed by a parent-directory sync.

A failed transfer or verification leaves the destination absent and removes the hidden staging directory where possible. A crash can leave a hidden `.name.agentfs-restore-tmp-*` directory beside the destination; inspect or remove it manually. Restoration is generation-consistent, but it is not a distributed locking protocol: do not concurrently open the remote generation itself writable for failover while restoring it. If a newer replica is published concurrently, the restore report still names the exact verified generation that was copied rather than pretending to be that newer generation.

For external-key volumes, supply the operator key locally with `--key-file` and its prepositioned remote copy with `--remote-key-file`; restore copies ciphertext plus `key.meta`/`volume.id`, never external key material. Internal-key volumes necessarily restore `capability.key`, so the restored directory requires the same confidentiality controls as the source.

## SSH generation retention

`afs replicate-ssh` retains every generation by default. Passing `--keep-generations N` (a positive integer) enables bounded rollback retention. Retention runs only after the new generation has verified remotely and the destination symlink has been successfully switched; failed transfers, failed verification, and failed publication never prune older rollback generations.

The retention scan is confined to the destination's managed `<replica>.agentfs-generations` base. Valid generation leaves must exactly match fixed-width lowercase hexadecimal `<tx>-<sequence>` names and must be real directories, not symlinks or other file types. The scan keeps the newest `N` valid generations in that fixed-width lexical/transaction order. The newly published generation is always protected as an additional invariant; if stray newer unpublished generations would otherwise push it outside the newest `N`, retention can temporarily keep `N+1` generations rather than deleting the live publication.

This cleanup is deliberately fail-closed. Any unexpected direct entry in the managed base (including hidden entries), malformed generation name, symlinked base or generation, non-directory generation, or unexpected `replicate.lock`/`replicate.seq` shape aborts pruning before deletion and makes the replicate command fail even though publication has already succeeded. Pruning also refuses if the destination symlink no longer points at the generation whose publication just succeeded (for example because a concurrent publisher or operator changed it). Removal is performed leaf-by-leaf with exact validated relative paths inside the managed base, never with a broad wildcard recursive delete; nested symlinks are removed as links rather than followed. Successfully removed generation leaf names are reported in the JSON `pruned_generations` array.

## Explicit production boundary

The storage-core invariant set is implemented and tested, but AgentFS should still be treated as a young storage system. Do not deploy it as the only copy of irreplaceable data without independent backup, disaster-recovery testing, and a threat-model review.

- **POSIX support is real but not exhaustive**: writable mounts support lookup, directory listing, attributes, open/create, bounded reads, sparse copy-on-write writes, truncation, mkdir/rmdir, unlink, recursive rename, stable inodes, open-unlinked-file semantics, mmap writeback, fallocate (extend/punch-hole/zero-range), `copy_file_range` with an immutable chunk-reference fast path for whole-file copies, readdirplus directory listing, chmod/chown metadata, binary `user.*` xattrs, hard links, symbolic links, real FIFO rendezvous nodes, `RENAME_NOREPLACE`, and `RENAME_EXCHANGE` including whole directory subtrees. Hard-linked paths share one object identity: copy-on-write writes, truncation, and metadata updates through any link propagate atomically to every link in the same worldline, so `nlink` and shared-inode behavior hold without mutable chunks. FIFO bytes remain kernel pipe-buffer state rather than stored file content; device and socket nodes are refused rather than faked. Exchange keeps object identity at the exchanged paths (inodes and open handles follow their objects); exchanging a directory with a non-directory is `EINVAL`, as in `renameat2`. POSIX byte-range locks are handled by the kernel locally for the single mount (the FUSE server does not implement `getlk`/`setlk` itself), so locks do not constrain writers that bypass the mount such as direct volume/DAG writes. Creation ownership now comes from the kernel-supplied caller uid/gid, with setgid-directory group inheritance and setgid propagation to child directories; live invalidation from a second writer remains unsupported (the volume is single-writer), and ownership policy for every exotic deployment is not exhaustively validated. Implicit directories created by flat object keys are not independently chmod-able. Flat object keys that cannot form a legal POSIX tree are omitted rather than aliased.
- **Single writer, no distributed consensus**: writable opens use advisory `flock` exclusion, but this is not a multi-writer protocol, distributed lease, or consensus system. Network partitions and non-cooperating writers are outside the model.
- **Backup/DR path exists; synchronous replication does not**: `afs backup SOURCE DEST` creates or incrementally updates a directly openable raw backup volume while cooperating writers are quiesced. `--live` uses the `snapshot.lock` shared/exclusive protocol to pause mutation critical sections in an open writer or FUSE mount, so routine backup no longer requires closing the source; commits block for the duration of the copy. Changed append-only journal/slab files are copied through synced temporary files and atomic renames. Copying orders slab bytes before journal/manifest metadata and root key/binding files last, so an interruption before the final metadata generation cannot rebind the destination to chunks it does not yet have; resumed sync prunes stray newer-generation files after verification. After a fully verified sync, obsolete destination files (generations the source no longer contains) are pruned, reported as `files_pruned`. `afs replicate SOURCE DEST` (optionally `--live` and/or `--watch SECONDS`) layers chunk-level verification on top of the same sync: it fails unless the destination's replayed transaction head actually matches the source head and every chunk rehashes cleanly. `afs promote REPLICA --source SOURCE` automates failover: it refuses unless the replica verifies cleanly, the replica head matches the quiesced source head, and the source writer lock is free; it holds that lock across the promotion checkpoint, and leaves the replica live and writable. (Sync's unchanged-file detection is size-based, so same-size replica corruption is invisible to the copy step; `backup` and `replicate` therefore verify by rehashing every chunk and self-heal by recopying slab files containing bad chunks (plus root metadata files) from the source, up to two rounds, reporting `healed_files`.) New volumes carry a non-secret 256-bit `volume.id` lineage identity. Legacy volumes remain unidentified until an operator explicitly runs `afs adopt-volume-id`; read-only and ordinary writable opens do not invent one as a side effect. Backup, replication, and promotion use that identity and fail closed when both sides already have different identities, so a dedicated replica cannot silently be overwritten by an unrelated volume. A missing identity on either side is a legacy migration state rather than proof of lineage. For legacy internal-key volumes the backup copies `capability.key`, so backup/replica media must receive the same confidentiality controls as the source. For external-key volumes the backup copies only ciphertext plus non-secret `key.meta` binding metadata and deliberately prunes stale embedded key files; the same operator-supplied `--key-file` is required to verify, open, heal, or promote that replica. This path is asynchronous rather than synchronous commit acknowledgement, erasure coding, or automated multi-site failover.
- **Asynchronous SSH disaster-recovery generations and experimental synchronous SSH mount replication are implemented; consensus/fenced failover is not**: `afs replicate-ssh SOURCE [user@]host:/absolute/replica` holds the source `snapshot.lock` only while a stable remote generation is staged, so writers block for sequence allocation, network transfer, and appendable-file hardlink separation but not for remote verification or publication. Writable-open crash recovery also holds that lock shared while truncating torn tails or recreating scaffold files, so recovery cannot rewrite the source underneath a live snapshot copy. Before taking the source lock, the remote side probes the required GNU/file-system behaviors (`flock -w`, `cp --reflink=auto -p`, `mv -T`, `readlink --`, lexicographic test comparisons, `rm -r --one-file-system`, and file/syncfs forms of `sync`) on scratch files. The exact storage files (canonical fixed-width slabs, journals, manifests, format marker, lineage identity, key/binding files, and prune watermark) are copied with rsync checksum comparison into a fresh unpublished generation `<replica>.agentfs-generations/<tx>-<sequence>`; transient locks, rebuildable indexes, noncanonical stray files, and symlinks are excluded rather than followed. The remote sequence is allocated under the replication lock while the source snapshot is quiesced, so generation order matches quiesced source-generation order. Because every changed run stages into a new directory, replacement same-transaction reruns never mutate bytes behind the currently published symlink; verified unchanged rounds are no-ops rather than extra copies. Before transfer, the current managed generation is opened read-only through `afs inspect`; if its replayed head no longer equals the immutable transaction embedded in its publication name, or if its writer lock is or may be held, replication refuses to overwrite it because it may be a failover writer. Before transfer, and again under the remote publication lock, the current managed generation's `volume.id` is compared with the source; a conflicting, malformed, or unexpectedly present identity fails closed. Remote doctor output must also carry the same identity and, at equal height, the same canonical state digest, which prevents an older remote `afs` binary from silently bypassing the check and makes same-height split-brain divergence fail closed before publication. First publication to an empty destination binds the destination naturally. A pre-identity remote generation requires one explicit `--adopt-unidentified-replica` run after the operator verifies that it really is a replica of the same source; subsequent runs enforce the newly copied identity without that flag. Unchanged sealed files are hard-linked from the previous managed generation where possible. The newest journal segment and slab are appendable rather than immutable, so those files are copy/reflink-separated before verification; a later writable failover cannot mutate earlier rollback generations through shared inodes. Opening a generation itself writable makes that generation a live volume and changes its head; subsequent source replication detects that post-publication mutation and refuses to overwrite the possible failover writer until an operator reconciles it. rsync fsyncs file payloads, the command uses syncfs on the generation before verification, and publication fsyncs the destination parent directory after the atomic symlink rename, so a remote crash cannot expose a merely cached generation as the durable replica. The remote `afs doctor` must report a healthy volume at the quiesced source transaction before publication; only then does a remote `flock`-serialized atomic symlink rename switch `<replica>` to the new generation. An interrupted transfer or failed verification leaves the previously published generation unchanged. Concurrent publishers cannot regress the symlink to an older quiesced generation. Existing non-symlink destination directories are refused rather than overwritten. `--watch SECONDS` repeats replication continuously; when the published generation is already at the committed source head, a round is reported as `skipped_unchanged` only after remote doctor verification and a second source-head read, without pausing writers for that verification. Corruption or head mismatch falls through to a normal quiesced replacement transfer. Watch mode lowers asynchronous replication lag but is not synchronous commit acknowledgement, consensus, or fencing. `afs restore-ssh` copies a verified published generation back into a fresh local directory with end-to-end chunk verification, canonical state-digest comparison, lineage comparison, and no-overwrite atomic publication, but it is not an in-place rollback or automatic failover primitive. Generation replication is asynchronous and intentionally has no automatic multi-site promotion or distributed writer fencing; the separate `--sync-ssh` mount mode synchronously acknowledges writes and can use a majority quorum with durable replica epochs, time-based leases, joint membership transitions, and operator-initiated `failover-ssh` promotion, but still lacks automatic election. Each destination must still be dedicated to one source volume lineage; the identity check detects incompatible lineages but cannot prove intent when legacy identity files are absent. Legacy internal-key volumes replicate `capability.key` and therefore require confidential replica storage; migrating a volume to external custody does not purge keys already present in previously published internal-key generations. External-key volumes replicate ciphertext and `key.meta` only, and require the operator key to be prepositioned independently and supplied with `--remote-key-file`. Interrupted external-key rotations can fail remote verification until rotation recovery is completed because the operator key sidecars are custody data outside the volume. Generations are retained for rollback/storage reuse by default; operators can opt into bounded post-publication retention with `--keep-generations N` as described in “SSH generation retention”.
- **Garbage collection is incremental by slab and fragmentation-aware**: slabs are graded by live-byte ratio (default victim threshold 75% live, configurable via `GcOptions`, overridable with `afs gc --force`). Mostly-live slabs defer reclamation instead of being rewritten to reclaim a few dead bytes; deferred dead chunks stay indexed and are reported in `GcReport`. By default GC pins chunks reachable from retained history — fork/merge-base snapshots, the newest checkpoint manifest, and upserts in retained journal segments — so `--at` time-travel reads and structured merges survive collection; history becomes reclaimable after `prune_journal_before` drops its segments, or immediately with `afs gc --reclaim-history` / `GcOptions { reclaim_history: true, .. }` (reads into reclaimed versions then fail loudly). Victim-slab live chunks are copied in deterministic logical locality order — worldline, file path, and chunk offset for current/base/merge snapshots, then journal order for retained historical chunks — so replacement slabs keep adjacent logical data physically adjacent instead of scattering it by hash. Observed access-frequency recency/frequency repacking is not implemented yet.
- **Memory-resident paths remain narrow**: `WriteFile` and `read_file_meta` still materialize file bytes, and the WASM DAG operator materializes its input (bounded by its `max_memory` guest limit). Streaming ingestion/export/read paths exist; query verification (content and identifier matching, including snippet capture), lazy trigram-index construction, DAG read/slice/concat/hash/replace/hex/reverse pipelines, and DAG overlay flushes (spool-backed blobs through streaming group commits) are streaming with block-bounded memory.
- **Derived indexing is deliberately bounded**: text-like content is indexed lazily; high-entropy binary and over-budget content correctly fall back to exact scans. Short needles scan, identifiers are lexical rather than semantic symbols, and there is no structural or embedding index.
- **Journal replay cost**: opens base off the newest checkpoint manifest (historical opens use the newest manifest at or before the target transaction; a manifest whose embedded transaction disagrees with its filename is ignored and reported by doctor/repair) and skip whole journal segments already covered by that base via a frame-header tx-range walk; segments after a historical target are not scanned at all. Replay still scans the segments between the base manifest and the target. Disk growth is linear in retained history by design (time travel); `prune_journal_before(tx)` / `afs prune-journal --before TX` discards checkpoint-covered segments behind a durable watermark — opens below the watermark then fail loudly instead of mis-replaying.
- **Operational reads use read-only snapshots**: `get`, `read-range`, `ls`, `stat`, `query`, `export`, `worldlines`, `diff`, `stats`, `verify`, and `inspect` do not take the volume writer lock or perform writable crash recovery. They can inspect a volume while a writer is active, observe a consistent committed prefix, and avoid mutating replicated generations; lazy derived-index work remains in memory for those read-only handles instead of being persisted.
- **Linux-first**: slab reads use Unix positioned I/O, vectored writes, `flock`, optional io_uring, and Linux FUSE.
- **Merge ancestry uses the journal parent graph; structured merge is narrow**: merges compute the best common ancestor from fork/merge parent edges derived from the journal (no extra format; the parent graph is cached per volume keyed by head transaction and snapshot replay skips manifest-covered segments), so interleaved multi-target merge histories merge against the correct base. Pairs without shared history fall back to per-pair merge snapshots, then fork bases. `Text` merge is line-oriented and `Json` merge is structural for objects (scalar/array both-changed conflicts remain conflicts); lockfile and language-aware merges are not implemented.
- **Compute sandbox is deliberately narrow**: WASM guests are importless and metered by default. A DAG `wasm` op may declare `effects` (exact logical read paths) plus `max_file_bytes`, enabling `agentfs.read_file`, and `write_effects` plus `max_write_bytes`, enabling `agentfs.write_file` (allowlisted, size/count-bounded, staged into the overlay with provenance and serialized as a mutation). Effectful executions bypass the memo cache. Setting `tx: true` on a `wasm` op additionally supplies `agentfs.tx`, returning the volume's journal transaction id captured at execution (also uncached). There is no general WASI API or clock/randomness access; compiled WASM modules are cached in-process by content hash (bounded, insertion-order eviction). The memo cache is bounded at 256 MiB with least-recently-used eviction.
- **Compression and encryption are implemented**: new slab entries are version 2 tagged payloads (codec byte + logical length + raw or LZ4-block bytes), compressed only when smaller, then wrapped in XChaCha20-Poly1305 under a fresh random nonce (tag 2). The chunk key is derived (BLAKE3 KDF, domain-separated) from the volume master key. In the default internal mode that key is `capability.key`, so backups must protect it exactly like the volume — losing it makes encrypted chunks unrecoverable; writable opens refuse to silently regenerate a missing key when encrypted chunks exist, and reject corrupt key files instead of degrading new writes to plaintext. `--key-file` selects external custody: creation generates a new operator key outside the volume (mode 0600) and refuses to silently adopt an existing key file, non-secret `key.meta` binds the volume to that key's BLAKE3 fingerprint, and opens fail closed on a missing, corrupt, or wrong key before any write can mix encryption domains. External backups/replicas omit the secret key file but remain openable and verifiable when the same key file is supplied. `afs migrate-key` moves the identical key bytes in either direction, so data and existing bearer tokens remain valid; it refuses to adopt an existing file containing different material or to migrate while a rotation sidecar/transition fingerprint still needs the other custody location. External-key rotation uses the operator key file plus `<key>.next` and `<key>.prev` sidecars: the next key is staged through a synced private temporary file and atomic rename, published as an additional non-secret fingerprint in `key.meta`, every indexed chunk is copy-forward re-encrypted, the canonical key file is atomically replaced only after the old key is preserved in `.prev`, and the previous key/fingerprint are retired only after old slabs are durably removed. Interrupted pre-activation and post-activation states reopen through the dual-key window and a repeated `afs rotate-key` resumes the generation instead of generating incompatible keys; duplicate activation sidecars left by crash/restore interleavings are normalized, corrupt sidecars fail writable opens (read-only opens remain available for inspection/repair), and supplying `.next` itself as the canonical operator key is rejected before it can become the primary encryption domain. Rotation changes the master key, so previously issued bearer tokens stop validating. Because external backups are ciphertext-only, a pre-rotation backup remains bound to the old key fingerprint: archive the retired key securely for as long as those backups must remain readable, then destroy it according to the rotation threat model. `afs rotate-key` re-encrypts every indexed chunk (current and retained-history content) under a fresh key via copy-forward rewrite with a dual-key decode window, so a suspected compromise can be rotated without downtime for readers. Internal rotation uses the same sidecar discipline: pre-activation `.next` state resumes the staged replacement, while post-activation `.prev` state first completes a canonical-key cleanup rewrite instead of overwriting a load-bearing previous key. Legacy version 1 raw entries remain readable and GC rewrites them forward opportunistically, so existing volumes keep working. Chunk hashes always cover logical bytes, preserving dedup across codecs. Bearer capability tokens are signed with the same master key bytes for compatibility with existing volumes; this is why migration intentionally preserves the raw key material rather than rekeying. The capability key, checkpoint manifests, derived-index files, and prune watermark are CRC32-checksummed (legacy unchecksummed formats still readable), so torn writes degrade to journal replay or index rebuild instead of silent misreads.
- **io_uring is partial**: slab appends use synchronous vectored-write submission, and chunk reconstruction (`verify`, whole-file reads via `read_file_meta`) uses batched multi-request reads in 64 MiB waves when the `Read` opcode is available (portable fallback otherwise, including mid-operation degradation). The shared per-thread ring is always quiesced before buffers are freed (read-batch error paths wait for every in-flight request and drain its completion), and vectored writes accept only their own tagged completion, so a stale completion can never be mistaken for a write's. Registered files, linked fsync chains, and parallel slab stripes remain future work.

## Delusional roadmap

The useful kind of delusion is the one with an implementation path.

1. **Deeper io_uring data plane**: batched reads on reconstruction paths, registered slab files, linked write/fsync chains, and parallel slab stripes (batched verify reads and vectored write submission are implemented).
2. **POSIX completion**: cross-mount lock coordination (single-mount byte-range locks stay kernel-local, which is correct there — the single-threaded FUSE session cannot block in `setlk` without deadlocking unlock traffic; locks still do not constrain writers that bypass the mount), broader multi-user ownership validation, collision-safe projection controls, and a decision on whether device/socket nodes can ever be represented honestly.
3. **Locality-aware GC**: fragmentation grading and deterministic logical-locality repacking are implemented (worldline/path/offset order rather than hash order); remaining work is recency/frequency repacking from observed agent access patterns.
4. **Richer derived indexes**: structural syntax, true symbol definitions/references, and embeddings as replayable derived state. If an index is corrupt or obsolete, discard and rebuild it; the journal remains truth.
5. **Streaming everywhere**: move the remaining `read_file_meta` consumers onto streaming readers without losing atomicity or small-file throughput.
6. **Merge-aware structured types**: language-aware source merge plus lockfile and generated-artifact merge operators (line-oriented text and structural JSON merges are implemented).
7. **Capability-mediated WASI effects**: allowlisted read and write effects (`agentfs.read_file`/`agentfs.write_file`) are implemented; remaining work is broader deterministic host capabilities and compiled-module caching.
8. **Replicated worldlines**: synchronous content-addressed replication with erasure coding, selective materialization, automatic fenced failover, and multi-site writer coordination beyond the implemented local and asynchronous SSH generation replication paths (the Reed-Solomon codec plus CLI-driven spread/gather over local and SSH sites exist; site placement is operator-driven, with no automatic failover, election, or re-sharding).
9. **Distributed writers**: leases or consensus for shared multi-node writers rather than advisory single-writer exclusion.

## Verification

On the remote build host, the final validation was:

```sh
cd ~/work/agentfs
~/.forge/bin/forge test
~/.forge/bin/forge clippy --all-targets -- -D warnings
~/.forge/bin/forge build --release
./target/release/afs bench /tmp/<fresh-volume> --files 10000 --size 4096 --baseline
```

Final validation completed on `user@192.0.2.9`: formatting passed, Clippy passed with warnings denied, **235 tests passed** (29 library unit tests, 41 CLI tests, 156 core integration tests with 1 ignored long-running soak, and 9 FUSE-mount tests), and the release build completed. Integration coverage now includes writable FUSE mounts, mmap writeback, xattrs, chmod persistence, recursive rename, open-unlinked-file semantics, mount-process kill recovery after fsync, a SIGKILL soak that kills a writer mid-batch at varied delays and always reopens to one complete atomic generation with zero bad chunks, incremental backup/restore verification, live backup/replication against an open writer with concurrent commits, SSH replication generation ordering/publication shell tests, lineage identity creation/adoption/propagation and cross-lineage refusal, appendable-hardlink separation, and retention-selection safety refusals, crash/corruption recovery including fail-closed journal transaction continuity (a missing segment or dropped transaction can never silently yield a wrong state at a plausible head), streaming IO, DAG execution, capability revocation, external key creation/migration/rotation/resume, ciphertext-only backup replication, fail-closed wrong-key behavior, GC, doctor health checks, and index behavior. Release validation additionally ran real SSH same-transaction/incremental/external-key/metachar-path/space-path/interrupted-transfer/writable-failover/concurrent-publisher smoke coverage against `192.0.2.9`; lineage-specific SSH smokes proved first-publication identity binding, same-lineage repeat replication, pre-allocation refusal for conflicting/malformed/symlinked remote identities, explicit one-time legacy remote adoption, subsequent enforcement without the migration flag, CLI adoption of a legacy source, and ciphertext-only external-key lineage replication. Restore-specific SSH smokes proved internal-key content/identity restore, external-key ciphertext-only restore, space-containing remote/local paths, existing-destination refusal, and malformed-remote-generation refusal without creating the local destination. Watch-mode smokes proved verified unchanged rounds skip without generation churn, changed rounds stage a new generation, and `--watch` repeats continuously. Status smokes proved zero-lag and one-transaction-lag reporting against a live SSH replica. Logical replication frame tests proved exact-state reproduction, idempotent retry, base-digest refusal, divergence refusal, pre-write chunk authentication, two-phase prepare/commit visibility, duplicate prepare retry, and conflicting-prepare rejection. Synchronous-coordinator tests proved pre-commit prepare failure, ambiguous remote-commit failure state handling, and exact local replica visibility before write acknowledgement; real SSH writable-mount smokes replicated writes to a direct replica with matching final state digests and no pending prepare record, then proved that claiming a newer replica epoch makes stale-mount writes fail before either side advances. Two-phase recovery tests prove abort removes an uncommitted prepared transaction and permits exact retry. State-digest SSH smokes proved exact-replica equality, same-height split-brain detection, refusal to overwrite a mutated published generation without creating a replacement generation, and digest-checked restore. The benchmark output above came from the release binary.
