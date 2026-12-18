use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Read;

/// Target average chunk size. Small files stay whole; large files use content-defined boundaries.
pub const CHUNK_SIZE: usize = 256 * 1024;
pub const MIN_CHUNK_SIZE: usize = 64 * 1024;
pub const MAX_CHUNK_SIZE: usize = 1024 * 1024;

pub type Hash = [u8; 32];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkDesc {
    pub hash: Hash,
    pub len: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Provenance {
    pub kind: String,
    pub reference: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileMeta {
    pub object: u64,
    pub size: u64,
    pub chunks: Vec<ChunkDesc>,
    pub attrs: BTreeMap<String, String>,
    pub provenance: Vec<Provenance>,
    pub created_tx: u64,
    pub modified_tx: u64,
}

#[derive(Clone, Debug)]
pub struct WriteFile {
    pub path: String,
    pub data: Vec<u8>,
    pub attrs: BTreeMap<String, String>,
    pub provenance: Vec<Provenance>,
}

impl WriteFile {
    pub fn new(path: impl Into<String>, data: Vec<u8>) -> Self {
        Self {
            path: path.into(),
            data,
            attrs: BTreeMap::new(),
            provenance: Vec::new(),
        }
    }
}

/// One file in a streaming batch. The reader is consumed incrementally; unlike
/// `WriteFile`, the complete file is never materialized by the storage engine.
pub struct StreamingWrite<'a> {
    pub path: String,
    pub reader: &'a mut dyn Read,
    pub attrs: BTreeMap<String, String>,
    pub provenance: Vec<Provenance>,
}

impl<'a> StreamingWrite<'a> {
    pub fn new(path: impl Into<String>, reader: &'a mut dyn Read) -> Self {
        Self {
            path: path.into(),
            reader,
            attrs: BTreeMap::new(),
            provenance: Vec::new(),
        }
    }
}

/// One worldline's portion of an atomic multi-worldline commit.
#[derive(Clone, Debug)]
pub struct WorldlineBatch {
    pub worldline: String,
    pub writes: Vec<WriteFile>,
    pub deletes: Vec<String>,
}

impl WorldlineBatch {
    pub fn new(worldline: impl Into<String>, writes: Vec<WriteFile>, deletes: Vec<String>) -> Self {
        Self {
            worldline: worldline.into(),
            writes,
            deletes,
        }
    }
}

/// One worldline's portion of an atomic streaming multi-worldline commit.
/// File contents are consumed through streaming readers during the commit;
/// they are never materialized as whole files in memory.
pub struct StreamingWorldlineBatch<'a> {
    pub worldline: String,
    pub writes: Vec<StreamingWrite<'a>>,
    pub deletes: Vec<String>,
}

impl<'a> StreamingWorldlineBatch<'a> {
    pub fn new(
        worldline: impl Into<String>,
        writes: Vec<StreamingWrite<'a>>,
        deletes: Vec<String>,
    ) -> Self {
        Self {
            worldline: worldline.into(),
            writes,
            deletes,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    /// Return once bytes reach the kernel. Best for benchmarks and disposable agent workspaces.
    Relaxed,
    /// Force chunk slabs before the journal commit. This is the safe default.
    DataAndJournal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteOptions {
    pub durability: Durability,
}

/// A compare-and-swap precondition on a mutation: the caller validated that
/// `path` in `worldline` was backed by object `object`, and the volume
/// re-checks that identity inside the mutation critical section. A mutation
/// carrying expectations rejects with `Error::StaleObject` when any of them
/// no longer matches -- including when the path has been vacated entirely.
/// Expectations are an API-level contract only: they are checked before the
/// event is constructed and are never serialized into the journal.
#[derive(Clone, Debug)]
pub struct ObjectExpectation {
    pub worldline: String,
    pub path: String,
    pub object: u64,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            durability: Durability::DataAndJournal,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct FileInfo {
    pub path: String,
    pub object: u64,
    pub size: u64,
    pub chunk_count: usize,
    pub attrs: BTreeMap<String, String>,
    pub provenance: Vec<Provenance>,
    pub created_tx: u64,
    pub modified_tx: u64,
}

/// One immediate child of a directory prefix, as returned by
/// [`crate::Volume::list_children`]. `file` is the exact entry at the
/// child path when one exists (any kind); implicit directories have
/// `file == None` and `descendants > 0`.
#[derive(Clone, Debug)]
pub struct ImmediateChild {
    pub name: String,
    pub file: Option<FileInfo>,
    pub descendants: usize,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct BackupReport {
    pub last_tx: u64,
    pub files_copied: usize,
    pub files_unchanged: usize,
    pub bytes_copied: u64,
    pub verified_files: usize,
    /// Obsolete destination files removed after successful verification
    /// (generations the source no longer contains).
    pub files_pruned: usize,
    /// Files recopied from the source by verification-guided self-heal
    /// (same-size destination corruption the size-based sync skips).
    pub healed_files: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct VolumeStats {
    pub worldlines: usize,
    pub files_in_worldline: usize,
    pub logical_bytes_in_worldline: u64,
    pub unique_chunks: usize,
    pub slabs: usize,
    pub slab_bytes: u64,
    pub journal_segments: usize,
    pub manifests: usize,
    pub last_tx: u64,
    pub next_object: u64,
    /// On-disk accounting for volume-owned files (see `PhysicalUsage`).
    pub physical: PhysicalUsage,
    /// Session physical ceiling currently installed on this handle, if any.
    /// Session-only: it is not persisted in the volume and a fresh open
    /// starts with no ceiling.
    pub physical_limit_bytes: Option<u64>,
}

/// Apparent on-disk bytes (file lengths, not allocated blocks) for the
/// files a volume unambiguously owns under its root, by category.
///
/// `total_bytes` is the sum of the slab, journal-segment, journal-anchor,
/// manifest, derived-index, and known root-metadata categories.
/// `pending_wal_payload_bytes` overlaps `journal_bytes` (payloads ride
/// inside journal frames until backfilled to slabs) and is deliberately
/// excluded from `total_bytes` so nothing is double-counted. Files with
/// no recognized volume-owned name are reported only as
/// `unrecognized_entries` (a count, no bytes claimed): their ownership is
/// ambiguous, as is everything outside the volume root — notably native
/// build caches, whose root is caller-supplied host scratch space.
/// Directory entries and filesystem block rounding are not counted.
/// Symlink targets are never counted as volume bytes; hard links are
/// conservative apparent-file entries and may count one inode once per
/// link name.
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct PhysicalUsage {
    /// All `*.slab` files in `slabs/`, indexed or not.
    pub slab_bytes: u64,
    pub slab_files: usize,
    /// Slab-file bytes whose slab id is in the chunk index.
    pub indexed_slab_bytes: u64,
    /// Slab-file bytes with no chunk-index entry (orphaned leftovers).
    pub unindexed_slab_bytes: u64,
    /// `.journal`/`.journal2` segment files in `journal/`.
    pub journal_bytes: u64,
    pub journal_files: usize,
    /// `journal.anchor` (and its transient `.tmp`) in `journal/`.
    pub journal_anchor_bytes: u64,
    /// `*.manifest` checkpoint files (and transient `*.manifest.tmp`).
    pub manifest_bytes: u64,
    pub manifest_files: usize,
    /// Derived trigram/compute index files in `indexes/`.
    pub index_bytes: u64,
    pub index_files: usize,
    /// Known volume-owned root files (`VOLUME`, key material, locks,
    /// prune watermark, replication prepare/ fence markers, ...).
    pub metadata_bytes: u64,
    pub metadata_files: usize,
    /// In-memory journal-resident payload bytes. Already counted inside
    /// `journal_bytes`; reported for visibility, excluded from the total.
    pub pending_wal_payload_bytes: u64,
    /// Entries under the root or its known subdirectories whose names are
    /// not recognized volume-owned files. Counted, never byte-charged.
    pub unrecognized_entries: usize,
    pub total_bytes: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub enum DiffKind {
    Added,
    Removed,
    Modified,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct DiffEntry {
    pub path: String,
    pub kind: DiffKind,
    pub left_size: Option<u64>,
    pub right_size: Option<u64>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MergePreference {
    Strict,
    Source,
    Target,
    /// Resolve file-level conflicts with a line-oriented three-way text merge when possible.
    /// Conflicting hunks remain conflicts; non-conflicting regions combine automatically.
    Text,
    /// Resolve file-level conflicts with a structural JSON three-way merge when
    /// all three versions parse as JSON: object keys merge recursively per key,
    /// while scalar/array conflicts remain conflicts. Merged output is
    /// pretty-printed with a trailing newline.
    Json,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct MergeReport {
    pub tx: Option<u64>,
    pub conflicts: Vec<String>,
    pub upserts: usize,
    pub deletes: usize,
}

#[derive(Clone, Debug, Default)]
pub struct QueryFilter {
    pub path_contains: Option<String>,
    pub tag_key: Option<String>,
    pub tag_value: Option<String>,
    pub contains: Option<Vec<u8>>,
    /// Exact ASCII identifier token, primarily for source and symbol lookup.
    pub identifier: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct QueryHit {
    pub path: String,
    pub size: u64,
    pub score: usize,
    pub snippet: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DagExecutionRecord {
    pub tx: u64,
    pub graph_hash: String,
    pub graph_json: String,
    pub transactions: Vec<(String, u64)>,
}

/// What `Volume::prune_journal_before_report` changed. Journal-segment
/// removal and manifest removal are reported separately because either one
/// can unpin chunks that garbage collection must rescan even when the other
/// count is zero.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct PruneReport {
    pub journal_segments_removed: usize,
    pub manifests_removed: usize,
    /// Effective durable watermark after the call (`max(requested, prior)`).
    pub watermark: u64,
}

impl PruneReport {
    pub fn changed(&self) -> bool {
        self.journal_segments_removed != 0 || self.manifests_removed != 0
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct GcReport {
    /// Chunk-index entries after this pass finished pruning, measured
    /// while the collection's write guard is still held. Stamping state
    /// for maintenance skips must come from inside the collection epoch:
    /// a length read after the guard is released can already include
    /// orphaned appends the pass never scanned.
    pub index_len_after: usize,
    pub live_chunks: usize,
    pub copied_chunks: usize,
    pub copied_bytes: u64,
    /// Dead chunks reclaimed by this collection (in victim slabs).
    pub dead_chunks: usize,
    pub dead_bytes: u64,
    /// Dead chunks left in place because their slabs are mostly live.
    pub deferred_chunks: usize,
    pub deferred_bytes: u64,
    pub slabs_deferred: usize,
    pub slabs_before: usize,
    pub slabs_after: usize,
}

/// Policy for `Volume::repair_derived_state`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairOptions {
    /// Remove slab files unreferenced by the chunk index (space
    /// reclamation after crashes or interrupted backups).
    pub reclaim_slabs: bool,
}

/// What `Volume::repair_derived_state` changed. Namespace truth is never
/// rewritten: indexes are rebuilt lazily and manifests are accelerators.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RepairReport {
    /// Transaction of the fresh checkpoint written when a corrupt or
    /// future-dated manifest had to be replaced.
    pub checkpoint_tx: Option<u64>,
    pub removed_index_files: Vec<String>,
    pub removed_manifests: usize,
    pub removed_slabs: usize,
    pub reclaimed_bytes: u64,
}

/// One content-addressed chunk payload as stored in a slab. `tagged` means
/// the payload uses the version-2 codec/encryption wrapper; false is the
/// legacy raw representation. The payload is transported byte-for-byte so an
/// encrypted replica never needs plaintext re-encryption merely to replicate.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationChunk {
    pub hash: Hash,
    pub tagged: bool,
    pub payload: Vec<u8>,
}

/// Self-contained logical transaction replication unit. `event` is the exact
/// bincode-serialized journal event. The initial format is memory-resident
/// and intentionally conservative: it includes every chunk referenced by the
/// event, including chunks the receiver may already have, so correctness does
/// not depend on receiver-side missing-set negotiation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationFrame {
    pub version: u32,
    pub tx: u64,
    /// Canonical logical-state digest before this transaction. Applying
    /// replicas must match it before the journal event may be appended.
    pub base_state_digest: String,
    /// Canonical logical-state digest after this transaction.
    pub state_digest: String,
    pub event: Vec<u8>,
    pub chunks: Vec<ReplicationChunk>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationApplyReport {
    pub tx: u64,
    pub chunks_written: usize,
    pub chunks_already_present: usize,
    pub bytes_written: u64,
    pub duplicate_transaction: bool,
}

pub const REPLICATION_FRAME_VERSION: u32 = 1;

/// Synchronous replication coordination hooks. `prepare` must durably stage
/// the frame on the replica before the primary's journal commit is written;
/// `commit` is called only after that local journal commit is durable. A
/// commit error therefore denotes the classic remote-commit/local-crash
/// ambiguity window and must be reconciled by recovery/fencing, never hidden.
/// Implementations are invoked while the writer's mutation serialization is
/// held, so they must not re-enter writer methods that acquire that same
/// serialization (including `set_physical_limit`) on the calling thread.
pub trait ReplicationCoordinator: Send + Sync {
    fn prepare(&self, frame: &ReplicationFrame) -> crate::Result<()>;
    fn commit(&self, tx: u64) -> crate::Result<()>;
    /// Extend the writer's fencing lease on the replica set. Called
    /// periodically by the mount; returning an error means the lease could
    /// not be maintained on a quorum and the writer must stop committing.
    fn renew(&self) -> crate::Result<()> {
        Ok(())
    }
    /// Best-effort release of the writer's leases on clean shutdown.
    fn release(&self) {}
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ReplicationReport {
    pub backup: BackupReport,
    pub source_last_tx: u64,
    pub destination_last_tx: u64,
    pub verified_chunks: usize,
    pub bad_chunks: usize,
    /// Files recopied from the source during verification-guided
    /// self-heal (same-size slab corruption the size-based sync skips).
    pub healed_files: usize,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct PromotionReport {
    /// Transaction head of the promoted replica after checkpointing.
    pub tx: u64,
    pub verified_chunks: usize,
    pub bad_chunks: usize,
}

/// Fragmentation-aware garbage-collection policy.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GcOptions {
    /// A slab is a victim only when its live-byte ratio is at most this
    /// value; mostly-live slabs keep their dead chunks until they degrade
    /// or a forced collection runs.
    pub max_live_ratio: f64,
    /// Rewrite every slab containing dead chunks, ignoring the ratio.
    pub force: bool,
    /// When false (default), chunks reachable from retained history stay
    /// live: fork/merge-base snapshots, the newest checkpoint manifest,
    /// and every upsert in the retained journal segments, so `--at`
    /// historical reads and structured merges keep working after GC.
    /// When true, only current worldline files are live and historical
    /// versions may be reclaimed (reads into them then fail loudly).
    pub reclaim_history: bool,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            max_live_ratio: 0.75,
            force: false,
            reclaim_history: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct VerifyReport {
    pub chunks_checked: usize,
    pub bytes_checked: u64,
    pub files_checked: usize,
    pub bad_chunks: usize,
}

/// Deep volume health report (`banyan doctor` / `Volume::doctor`).
///
/// `healthy` covers stored truth only: chunk contents rehash cleanly,
/// every namespace chunk reference resolves to an indexed chunk whose
/// length sums to the file size, every indexed slab id has a slab file,
/// the retained journal segment numbering has no gaps, and every
/// checkpoint manifest parses at or below the current head. Derived
/// state (trigram/compute indexes) and an in-progress key rotation
/// (`capability.key.prev` present) are reported separately because they
/// are rebuildable/transient rather than data loss.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct DoctorReport {
    pub healthy: bool,
    pub chunks_checked: usize,
    pub bad_chunks: usize,
    pub bytes_checked: u64,
    pub last_tx: u64,
    pub worldlines: usize,
    pub files_checked: usize,
    pub missing_chunk_refs: usize,
    /// Chunk references from retained history (journal upserts in retained
    /// segments plus the newest checkpoint manifest) that no longer
    /// resolve. Informational only: nonzero is expected after an
    /// intentional `reclaim_history` GC, and alarming otherwise.
    pub history_missing_chunk_refs: usize,
    pub size_mismatch_files: usize,
    pub missing_slab_files: usize,
    pub unreferenced_slab_files: usize,
    pub unreferenced_slab_bytes: u64,
    pub slabs: usize,
    pub slab_bytes: u64,
    pub journal_segments: usize,
    pub journal_gaps: usize,
    pub manifests: usize,
    pub corrupt_manifests: usize,
    pub derived_indexes_ok: bool,
    pub key_source: String,
    pub capability_key_ok: bool,
    pub previous_key_present: bool,
    /// Persistent non-secret lineage identity; None for legacy volumes not yet adopted.
    pub volume_identity: Option<String>,
    /// Canonical digest of the logical namespace state at `last_tx`. Equal
    /// transaction ids with different digests are divergent failover states,
    /// not a caught-up replica.
    pub state_digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ForkPoint {
    pub source: String,
    pub tx: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CommitBatchData {
    pub worldline: String,
    pub upserts: Vec<(String, FileMeta)>,
    pub deletes: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Event {
    CommitBatch {
        tx: u64,
        worldline: String,
        upserts: Vec<(String, FileMeta)>,
        deletes: Vec<String>,
    },
    CommitGroup {
        tx: u64,
        batches: Vec<CommitBatchData>,
    },
    Fork {
        tx: u64,
        source: String,
        target: String,
    },
    DagExecution {
        tx: u64,
        graph_hash: String,
        graph_json: String,
        transactions: Vec<(String, u64)>,
    },
    RevokeCapability {
        tx: u64,
        token_id: u64,
    },
    /// A merge of `source` into `target`: namespace changes for the target
    /// plus a recorded merge base (the source snapshot at merge time) used
    /// as the common ancestor for the next merge of the same pair.
    MergeCommit {
        tx: u64,
        source: String,
        target: String,
        upserts: Vec<(String, FileMeta)>,
        deletes: Vec<String>,
    },
    /// N8 journal-carried (WAL) group commit, appended at the end of the
    /// enum so every pre-existing bincode discriminant is unchanged.
    /// `payloads` carries stored-entry bytes (the exact version-2 tagged
    /// payload `encode_chunk_payload` produces: codec byte + logical
    /// length + body, then the XChaCha20-Poly1305 wrap when a key exists)
    /// for chunks that are journal-resident instead of slab-resident.
    /// Chunks absent from `payloads` are slab-resident (or already
    /// journal-resident from an earlier commit). Every variant keeps
    /// `tx` as its first field, preserving the tx-at-payload-offset-4
    /// convention used by `journal_segment_tx_range`.
    CommitGroupV2 {
        tx: u64,
        batches: Vec<CommitBatchData>,
        payloads: Vec<(Hash, Vec<u8>)>,
    },
    /// Backfill frontier marker, appended at the end of the enum.
    /// `tx` mirrors `through_tx` by design: this marker does NOT consume
    /// a namespace transaction (it never advances `last_tx`), it only
    /// records that every journal-resident payload from commits at or
    /// below `through_tx` has been written to slabs and bulk-fsynced.
    /// Journal2 segments whose transactions are all at or below the
    /// frontier become prunable.
    Backfill {
        tx: u64,
        through_tx: u64,
    },
}

impl Event {
    pub(crate) fn tx(&self) -> u64 {
        match self {
            Event::CommitBatch { tx, .. } => *tx,
            Event::CommitGroup { tx, .. } => *tx,
            Event::Fork { tx, .. } => *tx,
            Event::DagExecution { tx, .. } => *tx,
            Event::RevokeCapability { tx, .. } => *tx,
            Event::MergeCommit { tx, .. } => *tx,
            Event::CommitGroupV2 { tx, .. } => *tx,
            Event::Backfill { tx, .. } => *tx,
        }
    }
}
