use crate::capability::{Capability, KeySource, ScopedVolume, VolumeOpenOptions};
use crate::chunker::{prepare_files, PreparedChunk, StreamingChunker};
use crate::compute_cache::ComputeCache;
use crate::index::{
    content_key, should_index, TrigramIndex, MAX_INDEXED_FILE_BYTES, MAX_POSTING_REFERENCES,
};
use crate::journal::{
    adopt_journal_anchor, combined_journal_segments, for_each_journal_event, is_journal2_path,
    journal2_path, journal_path, journal_segment_tx_range, segment_path, verify_journal_anchor,
    verify_segment_contiguity, write_journal_anchor, JournalWriter, WAL_MAX_INLINE,
};

mod limits;
mod replication;
pub use limits::BranchLimits;

const PRUNE_WATERMARK_FILE: &str = "prune.watermark";

/// Journal segments rotate after exceeding this size (override for tests
/// via BANYAN_JOURNAL_SEGMENT_BYTES).
const DEFAULT_JOURNAL_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

fn journal_segment_max_bytes() -> u64 {
    std::env::var("BANYAN_JOURNAL_SEGMENT_BYTES")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value >= 1024)
        .unwrap_or(DEFAULT_JOURNAL_SEGMENT_BYTES)
}

/// Pending journal-resident payload entries that trigger an opportunistic
/// drain on the next commit, bounding WAL memory between explicit backfills
/// (each entry is at most `WAL_MAX_INLINE` stored bytes).
const WAL_BACKFILL_HIGH_WATER: usize = 256;

/// Crash-point injection (env-gated, test-only): when `BANYAN_VOLUME_FAULT`
/// equals `point` the process exits 137 as if kill -9 landed at that exact
/// durable boundary, leaving whatever partial on-disk state a real crash
/// would leave. Off by default and unreachable in normal operation — the
/// variable must be set explicitly, and only tests set it.
fn volume_fault(point: &str) {
    if std::env::var("BANYAN_VOLUME_FAULT").ok().as_deref() == Some(point) {
        std::process::exit(137);
    }
}

/// Counted variant for loops: dies on the `count`-th invocation when armed,
/// so a crash can land at an exact position inside a replay scan.
/// `BANYAN_VOLUME_FAULT_N` selects the invocation; default never fires.
fn volume_fault_after(point: &str, count: u64) {
    if std::env::var("BANYAN_VOLUME_FAULT").ok().as_deref() != Some(point) {
        return;
    }
    let target = std::env::var("BANYAN_VOLUME_FAULT_N")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(u64::MAX);
    if count >= target {
        std::process::exit(137);
    }
}

/// Non-fatal fsync injection (env-gated, test-only): when
/// `BANYAN_SYNC_FAULT` equals `kind` ("slab" or "journal"), the
/// `BANYAN_SYNC_FAULT_N`-th matching fdatasync (default 1) returns an
/// injected I/O error instead of reaching the kernel. Unlike
/// `volume_fault` the process survives, so tests can exercise the
/// error-and-continue paths a real fsync failure produces.
fn injected_sync_fault(kind: &str, count: &std::sync::atomic::AtomicU64) -> Option<std::io::Error> {
    if std::env::var("BANYAN_SYNC_FAULT").ok().as_deref() != Some(kind) {
        return None;
    }
    let target = std::env::var("BANYAN_SYNC_FAULT_N")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(1)
        .max(1);
    if count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1 == target {
        Some(std::io::Error::other(format!(
            "injected {kind} fsync failure"
        )))
    } else {
        None
    }
}

/// Copy an fsync failure for fan-out to every pending sync waiter (the
/// original goes to the flusher itself).
fn clone_sync_error(error: &Error) -> Error {
    match error {
        Error::Io(io) => Error::Io(std::io::Error::new(io.kind(), io.to_string())),
        other => Error::InvalidInput(other.to_string()),
    }
}

/// Counters backing `injected_sync_fault` — one armed sequence per
/// fdatasync kind so a test can pick exactly which sync fails.
static SLAB_SYNC_FAULT_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static JOURNAL_SYNC_FAULT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static JOURNAL2_SYNC_FAULT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static READ_RESOLVE_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_IO_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_DECODE_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_VERIFY_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_OUTPUT_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_CHUNKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_STORED_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_LOGICAL_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_CACHE_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_CACHE_MISSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PIPE_ENCODE_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PIPE_SEND_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PIPE_RECV_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PIPE_WRITE_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PIPE_PREPOP_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn thread_cpu_seconds() -> f64 {
    // CLOCK_THREAD_CPUTIME_ID: exact per-thread cpu, correct for overlapped
    // pipeline stages where process-wide clocks cannot attribute work.
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe {
        libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts);
    }
    ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
}

/// Zero-cost-when-off cpu capture: reads /proc only when the caller
/// already decided timing is enabled. Returns 0.0 otherwise, which makes
/// every derived delta print as zero instead of measuring anything.
fn cpu_if(timing: bool) -> f64 {
    if timing {
        process_cpu_seconds()
    } else {
        0.0
    }
}

fn process_cpu_seconds() -> f64 {
    // utime + stime from /proc/self/stat (fields 14, 15) in clock ticks (100/s).
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after_paren = stat.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = after_paren.split_whitespace().collect();
    let utime: u64 = fields.get(11).and_then(|v| v.parse().ok()).unwrap_or(0);
    let stime: u64 = fields.get(12).and_then(|v| v.parse().ok()).unwrap_or(0);
    (utime + stime) as f64 / 100.0
}

/// Thread-local pool of large read scratch buffers. Chunk-sized
/// allocations otherwise round-trip through the kernel (mmap, zeroing,
/// faulting, munmap) on every single read; rayon workers and scoped
/// pipeline threads both reuse their thread-local storage across tasks,
/// so a per-thread pool recycles the same pages without any locking.
mod bufpool {
    use std::cell::RefCell;

    thread_local! {
        static POOL: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
    }

    const MAX_POOLED_PER_THREAD: usize = 8;
    const MIN_POOL_CAPACITY: usize = 64 * 1024;

    /// Take a zero-length buffer with at least `min_cap` capacity. The
    /// contents of recycled capacity are uninitialized; callers must
    /// overwrite every byte before reading it.
    pub(crate) fn take(min_cap: usize) -> Vec<u8> {
        POOL.with(|pool| {
            let mut pool = pool.borrow_mut();
            let mut best: Option<usize> = None;
            for (index, candidate) in pool.iter().enumerate() {
                if candidate.capacity() >= min_cap
                    && best.is_none_or(|b| pool[b].capacity() > candidate.capacity())
                {
                    best = Some(index);
                }
            }
            if let Some(index) = best {
                pool.swap_remove(index)
            } else {
                // Zero-filled at birth (alloc_zeroed is free for fresh
                // pages) so every byte of capacity stays initialized for
                // the buffer's whole life; recycling can then re-extend
                // the length without any uninitialized-read soundness
                // question, whatever the caller's overwrite discipline.
                let mut fresh = vec![0u8; min_cap];
                fresh.clear();
                fresh
            }
        })
    }

    pub(crate) fn put(mut buffer: Vec<u8>) {
        if buffer.capacity() < MIN_POOL_CAPACITY {
            return;
        }
        buffer.clear();
        POOL.with(|pool| {
            let mut pool = pool.borrow_mut();
            if pool.len() < MAX_POOLED_PER_THREAD {
                pool.push(buffer);
            }
        });
    }

    /// Length-extend a pooled buffer for a full overwrite. Pooled buffers
    /// are zero-initialized at allocation, so every byte of capacity is
    /// initialized memory and re-extending the length is sound; callers
    /// must still overwrite every byte before reading it (as
    /// `read_exact_at` does) because the recycled contents are stale.
    ///
    /// # Safety
    /// Callers must guarantee the overwrite-before-read contract for
    /// contents correctness.
    pub(crate) unsafe fn extend_len(buffer: &mut Vec<u8>, len: usize) {
        debug_assert!(buffer.capacity() >= len);
        unsafe { buffer.set_len(len) };
    }
}

fn read_timing_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("BANYAN_TIMING").is_some())
}

fn add_read_timing(counter: &std::sync::atomic::AtomicU64, start: Option<std::time::Instant>) {
    if let Some(start) = start {
        counter.fetch_add(
            start.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

fn add_read_count(counter: &std::sync::atomic::AtomicU64, count: usize) {
    counter.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
}

fn read_timing_snapshot() -> (u64, u64, u64, u64, u64, u64, u64, u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        READ_RESOLVE_NANOS.load(Relaxed),
        READ_IO_NANOS.load(Relaxed),
        READ_DECODE_NANOS.load(Relaxed),
        READ_VERIFY_NANOS.load(Relaxed),
        READ_OUTPUT_NANOS.load(Relaxed),
        READ_CALLS.load(Relaxed),
        READ_CHUNKS.load(Relaxed),
        READ_STORED_BYTES.load(Relaxed),
        READ_LOGICAL_BYTES.load(Relaxed),
        READ_CACHE_HITS.load(Relaxed) | (READ_CACHE_MISSES.load(Relaxed) << 32),
    )
}

fn print_read_timing() {
    let (resolve, io, decode, verify, output, calls, chunks, stored, logical, cache) =
        read_timing_snapshot();
    eprintln!(
        "banyan read detail: calls={} chunks={} stored_bytes={} logical_bytes={} cache_hits={} cache_misses={} resolve={:?} io={:?} decode={:?} verify={:?} output={:?}",
        calls,
        chunks,
        stored,
        logical,
        cache & 0xffff_ffff,
        cache >> 32,
        std::time::Duration::from_nanos(resolve),
        std::time::Duration::from_nanos(io),
        std::time::Duration::from_nanos(decode),
        std::time::Duration::from_nanos(verify),
        std::time::Duration::from_nanos(output),
    );
}

use crate::slab::{
    append_vectored_at, create_slab, decode_chunk_payload, decode_chunk_payload_into,
    encode_chunk_payload, encode_entry_header, read_exact_at, scan_slabs, slab_id_from_path,
    slab_path, ChunkRef, ENTRY_HEADER_LEN, ENTRY_VERSION, ENTRY_VERSION_TAGGED, MAX_SLAB_BYTES,
    SLAB_HEADER_LEN,
};
use crate::types::{
    BackupReport, ChunkDesc, CommitBatchData, DagExecutionRecord, DiffEntry, DiffKind,
    DoctorReport, Durability, Event, FileInfo, FileMeta, ForkPoint, GcOptions, GcReport, Hash,
    MergePreference, MergeReport, PhysicalUsage, PromotionReport, Provenance, PruneReport,
    QueryFilter, QueryHit, RepairOptions, RepairReport, ReplicationApplyReport, ReplicationChunk,
    ReplicationCoordinator, ReplicationFrame, ReplicationReport, StreamingWorldlineBatch,
    StreamingWrite, VerifyReport, VolumeStats, WorldlineBatch, WriteFile, WriteOptions, CHUNK_SIZE,
    MAX_CHUNK_SIZE, REPLICATION_FRAME_VERSION,
};
use crate::{Error, Result};
use bincode::Options as _;
use im::ordmap::DiffItem;
use im::OrdMap;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Instant;

const VOLUME_FILE: &str = "VOLUME";
/// Failover fence marker written into a superseded primary's directory by
/// `banyan failover-ssh` after the replica set has been epoch-fenced. A
/// writable open refuses while it exists, so the zombie copy cannot keep
/// accepting local writes under the illusion that it still owns the set;
/// read-only opens (inspect/recovery) remain available. Removing it is an
/// explicit operator decision that the copy may serve again.
pub const REPLICATION_FENCED_FILE: &str = "replication.fenced";
pub const VOLUME_ID_FILE: &str = "volume.id";
const VOLUME_ID_PREFIX: &str = "banyan-volume-id-v1:";
/// Pre-rename identity prefix. AgentFS v0.1.x wrote volume.id under this
/// prefix; the identity content is the same hex random in either form, and
/// the file is never rewritten after creation, so parsing accepts both.
const LEGACY_VOLUME_ID_PREFIX: &str = "agentfs-volume-id-v1:";
/// Byte length of a well-formed `volume.id` file: prefix + 64 lowercase
/// hex chars + newline, matching parse_volume_identity_bytes. The SSH
/// publish scripts validate this length in shell, so it must track the
/// prefix exactly — a rename that changes the prefix length silently
/// breaks publication when the number is hardcoded.
pub const VOLUME_ID_FILE_LEN: usize = VOLUME_ID_PREFIX.len() + 64 + 1;
const SNAPSHOT_LOCK_FILE: &str = "snapshot.lock";
const VOLUME_MAGIC: &[u8] = b"banyan-volume-v1\n";
/// Volume marker written by AgentFS releases (v0.1.x) before the Banyan
/// rename. The bytes are the product identifier only — the format version
/// is identical v1 — so both markers denote the same v1 volume format and
/// every v1 volume in the field carries the legacy magic. The v1 read
/// guarantee covers those volumes: opens accept either marker. New volumes
/// are created with the current marker; existing markers are never
/// rewritten, since older releases strict-match the legacy marker and a
/// rewrite would needlessly cut their access to unmodified volumes.
const LEGACY_VOLUME_MAGIC: &[u8] = b"agentfs-volume-v1\n";

fn volume_marker_matches(bytes: &[u8]) -> bool {
    bytes == VOLUME_MAGIC || bytes == LEGACY_VOLUME_MAGIC
}
const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"AFSMFST\0");
const MANIFEST_VERSION: u64 = 2;

/// One file's journal-ready draft inside a multi-worldline group commit:
/// slab bytes are written and recorded dirty when this exists, so only
/// the journal append, the deferred sync-group join, and the in-memory
/// apply remain.
struct GroupFileDraft {
    path: String,
    size: u64,
    chunks: Vec<ChunkDesc>,
    attrs: BTreeMap<String, String>,
    provenance: Vec<Provenance>,
}

/// Accumulates journal-resident payloads for one commit under a byte
/// cap (one journal segment's worth), so a huge streaming commit spills
/// its later WAL-eligible chunks to slabs instead of materializing an
/// unbounded in-memory journal frame. Spilled chunks simply ride the
/// slab-first path; the event's `payloads` list records exactly which
/// hashes are journal-resident.
struct WalCollector {
    payloads: BTreeMap<Hash, Vec<u8>>,
    bytes: usize,
    cap: usize,
}

impl WalCollector {
    fn new() -> Self {
        Self {
            payloads: BTreeMap::new(),
            bytes: 0,
            // One segment of inline payloads at most; a single frame may
            // still legitimately exceed the segment size (rotation
            // happens after the append), but memory stays bounded.
            cap: journal_segment_max_bytes().min(64 * 1024 * 1024) as usize,
        }
    }

    fn contains(&self, hash: &Hash) -> bool {
        self.payloads.contains_key(hash)
    }

    /// Move `payload` into the collector if it fits under the cap. The
    /// vector is returned to the caller when it must spill to the slab path
    /// instead, avoiding a payload-sized copy in the common WAL fast path.
    fn try_insert(&mut self, hash: Hash, payload: Vec<u8>) -> std::result::Result<(), Vec<u8>> {
        if self.contains(&hash) {
            return Ok(());
        }
        if self.bytes + payload.len() > self.cap && !self.payloads.is_empty() {
            return Err(payload);
        }
        self.bytes += payload.len();
        self.payloads.insert(hash, payload);
        Ok(())
    }

    fn into_vec(self) -> Vec<(Hash, Vec<u8>)> {
        self.payloads.into_iter().collect()
    }
}

/// Result of streaming one file into derived-index collections.
enum IndexCollection {
    Skipped,
    Collected(BTreeSet<[u8; 3]>, BTreeSet<String>),
}

#[derive(Clone)]
struct Worldline {
    files: OrdMap<String, FileMeta>,
    /// Live reference count for each object number across `files`, maintained
    /// incrementally by `apply_commit_parts` so copy-on-write propagation to
    /// hard-linked siblings consults this index instead of rescanning the
    /// whole namespace on every commit.
    object_refs: im::HashMap<u64, usize>,
    base: OrdMap<String, FileMeta>,
    forked_from: Option<ForkPoint>,
    generation: u64,
    /// Common-ancestor snapshots per merge target: `merge_bases[t]` is this
    /// worldline's files snapshot when it last merged into `t`, used as the
    /// three-way merge base for the next merge into `t`. Falls back to
    /// `base` (fork snapshot) for pairs that never merged.
    merge_bases: im::OrdMap<String, OrdMap<String, FileMeta>>,
}

#[derive(Clone)]
struct State {
    last_tx: u64,
    next_object: u64,
    worldlines: im::OrdMap<String, Worldline>,
    revoked_tokens: im::OrdSet<u64>,
}

/// One journal-resident (N8 WAL) chunk payload: the exact stored-entry
/// bytes (tagged codec payload, encryption wrap included) that backfill
/// will write to a slab verbatim, plus the committing transaction so
/// backfill-frontier pruning can drop the entry once its slab copy is
/// durable and marked.
#[derive(Clone)]
pub(crate) struct PendingPayload {
    pub bytes: Arc<Vec<u8>>,
    pub tx: u64,
}

pub(crate) type PendingMap = im::HashMap<Hash, PendingPayload>;

/// Bound on plaintext retained for verified-read and read-after-write reuse.
/// Chunks are content-addressed and immutable, so entries never need
/// invalidation; memory pressure is controlled by approximate LRU eviction.
const VERIFIED_CHUNK_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// File buffers at or below this size are shared with the verified chunk
/// cache instead of copied chunk-by-chunk. Bounds the worst-case pin a
/// shared entry can cause to a small multiple of the cache budget.
const SHARED_CACHE_BUFFER_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone)]
struct VerifiedChunk {
    bytes: Arc<Vec<u8>>,
    start: usize,
    len: usize,
}

impl VerifiedChunk {
    fn as_slice(&self) -> &[u8] {
        &self.bytes[self.start..self.start + self.len]
    }
}

struct VerifiedChunkEntry {
    chunk: VerifiedChunk,
    generation: u64,
    // Share of `bytes` this entry currently carries. Entries that share one
    // backing allocation (small files published wholesale) carry zero after
    // the first; the carrier's share transfers to a survivor if it evicts
    // first, so `bytes` always mirrors physical pinning exactly.
    accounted: usize,
}

struct CacheBacking {
    // Live cache entries sharing this allocation. Nonempty by construction:
    // the backing row is removed when its last member evicts.
    members: Vec<Hash>,
}

/// Process-wide verified plaintext cache shared by every volume handle.
/// See the `verified_chunks` field documentation for the security-lifetime
/// rationale. The capacity is fixed at compile time rather than per volume
/// because the cache now outlives any single handle.
static GLOBAL_VERIFIED_CHUNKS: std::sync::OnceLock<Arc<Mutex<VerifiedChunkCache>>> =
    std::sync::OnceLock::new();

fn global_verified_chunks() -> Arc<Mutex<VerifiedChunkCache>> {
    Arc::clone(GLOBAL_VERIFIED_CHUNKS.get_or_init(|| {
        Arc::new(Mutex::new(VerifiedChunkCache::new(
            VERIFIED_CHUNK_CACHE_BYTES,
        )))
    }))
}

/// Small plaintext cache for immutable chunks. A chunk's BLAKE3 identity is
/// verified before insertion (or, for newly written whole-file chunks, the
/// hash was computed directly from the inserted bytes); because content
/// addressing makes the bytes immutable, later reads can slice or copy the
/// verified plaintext without repeating pread + decrypt + decompress + hash
/// work.
struct VerifiedChunkCache {
    entries: HashMap<Hash, VerifiedChunkEntry>,
    order: VecDeque<(Hash, u64)>,
    // Keyed by the backing allocation's data pointer. An entry keeps its
    // Arc alive, so a live backing row can never collide with a reused
    // address; the row is dropped before the last Arc can be.
    backings: HashMap<usize, CacheBacking>,
    bytes: usize,
    clock: u64,
    max_bytes: usize,
}

impl VerifiedChunkCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            backings: HashMap::new(),
            bytes: 0,
            clock: 0,
            max_bytes,
        }
    }

    fn get(&mut self, hash: &Hash) -> Option<VerifiedChunk> {
        let entry = self.entries.get_mut(hash)?;
        self.clock = self.clock.wrapping_add(1);
        entry.generation = self.clock;
        let chunk = entry.chunk.clone();
        self.order.push_back((*hash, self.clock));
        self.compact_order_if_needed();
        Some(chunk)
    }

    fn insert(&mut self, hash: Hash, bytes: Arc<Vec<u8>>, start: usize, len: usize) {
        if len > self.max_bytes
            || bytes.len() > self.max_bytes
            || start.checked_add(len).is_none_or(|end| end > bytes.len())
            || self.entries.contains_key(&hash)
        {
            return;
        }
        self.clock = self.clock.wrapping_add(1);
        let generation = self.clock;
        // Account physical pinning, not the served slice: the first entry
        // published from a backing allocation carries the allocation's whole
        // length, and later slices of the same allocation cost nothing extra
        // because the pin already exists. The write path publishes every
        // chunk of a small file together, so dense sharing accounts exactly
        // once either way; the backing transfer in remove_entry keeps the
        // accounting exact even when eviction sparsens the sharing set.
        let key = Arc::as_ptr(&bytes) as usize;
        let alloc_len = bytes.len();
        let accounted = match self.backings.get_mut(&key) {
            Some(backing) => {
                backing.members.push(hash);
                0
            }
            None => {
                self.backings.insert(
                    key,
                    CacheBacking {
                        members: vec![hash],
                    },
                );
                alloc_len
            }
        };
        self.bytes += accounted;
        self.entries.insert(
            hash,
            VerifiedChunkEntry {
                chunk: VerifiedChunk { bytes, start, len },
                generation,
                accounted,
            },
        );
        self.order.push_back((hash, generation));
        self.evict_to_limit();
    }

    fn remove_entry(&mut self, hash: &Hash) {
        let Some(entry) = self.entries.remove(hash) else {
            return;
        };
        self.bytes -= entry.accounted;
        let key = Arc::as_ptr(&entry.chunk.bytes) as usize;
        let transfer = match self.backings.get_mut(&key) {
            Some(backing) => {
                backing.members.retain(|member| member != hash);
                if backing.members.is_empty() {
                    self.backings.remove(&key);
                    None
                } else if entry.accounted > 0 {
                    Some((backing.members[0], entry.accounted))
                } else {
                    None
                }
            }
            None => None,
        };
        // The entry carrying a shared allocation's accounting evicted while
        // siblings survive: the pin outlives it, so the bytes move to the
        // survivor rather than leaving the budget.
        if let Some((survivor, accounted)) = transfer {
            if let Some(entry) = self.entries.get_mut(&survivor) {
                entry.accounted += accounted;
                self.bytes += accounted;
            }
        }
    }

    fn evict_to_limit(&mut self) {
        while self.bytes > self.max_bytes {
            let Some((hash, generation)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&hash)
                .is_some_and(|entry| entry.generation == generation)
            {
                self.remove_entry(&hash);
            }
        }
        self.compact_order_if_needed();
    }

    /// Hits leave stale generation records behind. Compact occasionally so
    /// a pure-hit workload cannot grow the queue without bound. Retaining
    /// live records (rather than rebuilding from the unordered HashMap)
    /// preserves the approximate least-recently-used order.
    fn compact_order_if_needed(&mut self) {
        if self.order.len() > self.entries.len().saturating_mul(4).saturating_add(64) {
            let entries = &self.entries;
            self.order.retain(|(hash, generation)| {
                entries
                    .get(hash)
                    .is_some_and(|entry| entry.generation == *generation)
            });
        }
    }
}

/// Where one chunk's stored bytes live for a read: an immutable slab entry,
/// or a journal-resident WAL payload that backfill has not yet moved.
enum ResolvedChunk {
    Slab(Arc<File>, ChunkRef),
    Pending(Arc<Vec<u8>>),
    Cached(VerifiedChunk),
}

fn push_read_output(out: &mut Vec<u8>, bytes: &[u8], timing: bool) -> usize {
    let output_start = timing.then(Instant::now);
    out.extend_from_slice(bytes);
    add_read_timing(&READ_OUTPUT_NANOS, output_start);
    bytes.len()
}

const PARALLEL_BATCH_DECODE_CHUNKS: usize = 16;

fn decode_stored_chunk_vec(
    desc: &ChunkDesc,
    chunk_ref: &ChunkRef,
    stored: &[u8],
    enc_keys: &[[u8; 32]],
    timing: bool,
) -> Result<Vec<u8>> {
    let bytes = if chunk_ref.compressed {
        let decode_start = timing.then(Instant::now);
        let mut decoded = Vec::with_capacity(desc.len as usize);
        let result = decode_chunk_payload_into(
            stored,
            chunk_ref.slab_id,
            chunk_ref.offset,
            enc_keys,
            &mut decoded,
        );
        add_read_timing(&READ_DECODE_NANOS, decode_start);
        result?;
        if decoded.len() != desc.len as usize {
            return Err(Error::MissingChunk(format!(
                "{} (decoded length mismatch: decoded {}, metadata {})",
                hex32(&desc.hash),
                decoded.len(),
                desc.len
            )));
        }
        let verify_start = timing.then(Instant::now);
        let verified = blake3::hash(&decoded).as_bytes() == &desc.hash;
        add_read_timing(&READ_VERIFY_NANOS, verify_start);
        if !verified {
            return Err(Error::CorruptSlab {
                slab_id: chunk_ref.slab_id,
                offset: chunk_ref.offset,
                reason: format!("{} (chunk hash mismatch after decode)", hex32(&desc.hash)),
            });
        }
        decoded
    } else {
        if chunk_ref.len != desc.len {
            return Err(Error::MissingChunk(format!(
                "{} (length mismatch: index {}, metadata {})",
                hex32(&desc.hash),
                chunk_ref.len,
                desc.len
            )));
        }
        let verify_start = timing.then(Instant::now);
        let verified = blake3::hash(stored).as_bytes() == &desc.hash;
        add_read_timing(&READ_VERIFY_NANOS, verify_start);
        if !verified {
            return Err(Error::CorruptSlab {
                slab_id: chunk_ref.slab_id,
                offset: chunk_ref.offset,
                reason: format!("{} (chunk hash mismatch)", hex32(&desc.hash)),
            });
        }
        stored.to_vec()
    };
    Ok(bytes)
}

fn push_stored_chunk_into(
    out: &mut Vec<u8>,
    desc: &ChunkDesc,
    chunk_ref: &ChunkRef,
    stored: &[u8],
    enc_keys: &[[u8; 32]],
    timing: bool,
) -> Result<usize> {
    let before = out.len();
    if chunk_ref.compressed {
        let decode_start = timing.then(Instant::now);
        decode_chunk_payload_into(stored, chunk_ref.slab_id, chunk_ref.offset, enc_keys, out)?;
        add_read_timing(&READ_DECODE_NANOS, decode_start);
        let decoded_len = out.len() - before;
        if decoded_len != desc.len as usize {
            out.truncate(before);
            return Err(Error::MissingChunk(format!(
                "{} (decoded length mismatch: decoded {}, metadata {})",
                hex32(&desc.hash),
                decoded_len,
                desc.len
            )));
        }
        let verify_start = timing.then(Instant::now);
        let verified = blake3::hash(&out[before..]).as_bytes() == &desc.hash;
        add_read_timing(&READ_VERIFY_NANOS, verify_start);
        if !verified {
            out.truncate(before);
            return Err(Error::CorruptSlab {
                slab_id: chunk_ref.slab_id,
                offset: chunk_ref.offset,
                reason: format!("{} (chunk hash mismatch after decode)", hex32(&desc.hash)),
            });
        }
    } else {
        if chunk_ref.len != desc.len {
            return Err(Error::MissingChunk(format!(
                "{} (length mismatch: index {}, metadata {})",
                hex32(&desc.hash),
                chunk_ref.len,
                desc.len
            )));
        }
        let verify_start = timing.then(Instant::now);
        let verified = blake3::hash(stored).as_bytes() == &desc.hash;
        add_read_timing(&READ_VERIFY_NANOS, verify_start);
        if !verified {
            return Err(Error::CorruptSlab {
                slab_id: chunk_ref.slab_id,
                offset: chunk_ref.offset,
                reason: format!("{} (chunk hash mismatch)", hex32(&desc.hash)),
            });
        }
        push_read_output(out, stored, timing);
    }
    Ok(out.len() - before)
}

/// One consistent published view of the lock-guarded state, chunk index,
/// pending-payload index, and slab map, swapped in atomically at the end
/// of every mutation so read paths never take those locks. All members
/// are cheap to clone: the state, chunk index, and pending index are
/// persistent maps, and the slab map holds only a handful of file
/// handles. The pending index rides inside the snapshot so lock-free
/// readers never observe a committed chunk hash without its payload:
/// a WAL commit's state, payloads, and chunk-index view publish in the
/// same swap.
pub(crate) struct ReadSnapshot {
    state: State,
    chunks: im::HashMap<Hash, ChunkRef>,
    slabs: BTreeMap<u64, Arc<File>>,
    pending: PendingMap,
}

struct ActiveSlab {
    id: u64,
    len: u64,
    max_bytes: u64,
}

/// Shared snapshot-lock ownership for one mutation critical section. Each
/// guard uses a separate open file description because flock ownership is
/// not refcounted: reusing one descriptor would let one guard's unlock
/// release another guard's shared lock.
struct SnapshotSharedGuard {
    file: File,
}

impl Drop for SnapshotSharedGuard {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self.file, rustix::fs::FlockOperation::Unlock);
    }
}

/// Borrowed-descriptor variant used by `MutationGuard`: the volume owns
/// one shared `snapshot.lock` file (see `Volume::snapshot_lock_file`) so a
/// commit does not pay an open+close just to take the snapshot lock.
struct SnapshotSharedLock<'a> {
    file: &'a File,
}

impl Drop for SnapshotSharedLock<'_> {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(self.file, rustix::fs::FlockOperation::Unlock);
    }
}

/// Serializes an in-process mutation and participates in the interprocess
/// snapshot protocol. Live backups hold the file lock exclusively; mutation
/// critical sections hold it shared, so a backup observes the same quiesced
/// on-disk generation that a closed-writer backup would.
///
/// Field order matters: `_publish` is declared before `_snapshot`, which
/// is declared before `_write`, so the snapshot publish and the flock
/// unlock both run while the write mutex is still held. Sharing one
/// `snapshot.lock` descriptor is only safe because every lock/unlock pair
/// is serialized by that mutex — flock state is per open file
/// description, not refcounted, so an unlock landing after the mutex
/// release could silently drop the *next* guard's freshly acquired shared
/// lock (the hazard the per-guard descriptor documented above avoids).
/// `_inflight` is declared first so the count drops ahead of everything
/// else: every journal append from the section has already landed.
struct MutationGuard<'a> {
    _inflight: InflightCount<'a>,
    _publish: SnapshotPublisher<'a>,
    _snapshot: SnapshotSharedLock<'a>,
    _write: MutexGuard<'a, ()>,
}

/// Counts one in-flight `mutation_guard` section. The sync-group flusher
/// lingers (bounded) while the count is nonzero so commits still blocked
/// on the journal lock land their append inside the covering round
/// instead of losing the leader's re-lock race — see `join_commit_sync`.
/// A section's count ends at guard drop, before a deferred committer
/// joins the sync group, so a lone deferred writer never lingers on
/// itself. A committer that joins while still holding its guard (the
/// `append_journal_replicated` paths) counts itself, but no other
/// section can append meanwhile — they are queued on `write_lock` —
/// so those joins skip the linger entirely; see
/// `join_commit_sync_holding_guard`.
struct InflightCount<'a> {
    count: &'a AtomicUsize,
}

impl<'a> InflightCount<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::AcqRel);
        Self { count }
    }
}

impl Drop for InflightCount<'_> {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Publishes the post-mutation read snapshot when the mutation guard
/// drops. Declared first in `MutationGuard` so it runs before the flock
/// unlock and while the write mutex still serializes publishers.
struct SnapshotPublisher<'a> {
    volume: &'a Volume,
}

impl Drop for SnapshotPublisher<'_> {
    fn drop(&mut self) {
        self.volume.publish_snapshot();
    }
}

/// One deferred durable-commit waiter: the commit's journal frame
/// location (segment id + end offset) and the rendezvous a flusher
/// resolves once an fdatasync round covers it.
struct SyncWaiter {
    seg_id: u64,
    journal_end: u64,
    result: std::sync::mpsc::Sender<Result<()>>,
}

/// Group-commit fsync batching queue. Every mutation section appends its
/// journal event and queues a `SyncWaiter`; the first joining committer
/// becomes the flusher and amortizes one slab+journal fdatasync pair over
/// every event that reached the segment before the round's length
/// snapshot.
///
/// Invariant: `pending` waiters always reference the *currently active*
/// journal segment. Both writer-swap sites (size rotation in
/// `append_journal`, checkpoint) fsync the outgoing segment and resolve
/// its waiters before switching, so no waiter is stranded on a dead
/// segment.
#[derive(Default)]
struct SyncGroup {
    pending: VecDeque<SyncWaiter>,
    flushing: bool,
}

/// Deferred durable-commit rendezvous returned by journal appends.
/// `Relaxed` commits produce `Done`; durable commits produce `Pending`,
/// which the caller resolves through `Volume::join_commit_sync`. Hot
/// commit paths drop the write lock before joining so concurrent commits
/// pile into the same flush round.
#[must_use = "a pending durable commit must be joined or the commit silently loses its durability guarantee"]
enum CommitSync {
    Done,
    Pending(std::sync::mpsc::Receiver<Result<()>>),
}

/// Read and strictly validate the non-secret persistent lineage identity for
/// a volume root. Missing means a legacy pre-identity volume; malformed means
/// fail closed rather than guessing whether two replicas belong together.
pub fn volume_identity_at(root: impl AsRef<Path>) -> Result<Option<String>> {
    let path = root.as_ref().join(VOLUME_ID_FILE);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.file_type().is_file() {
        return Err(Error::InvalidInput(format!(
            "volume identity file `{}` is not a regular file",
            path.display()
        )));
    }
    let bytes = std::fs::read(&path)?;
    parse_volume_identity_bytes(&bytes).map(Some).ok_or_else(|| {
        Error::InvalidInput(format!(
            "volume identity file `{}` is malformed; repair or remove it only after reconciling replica lineage manually",
            path.display()
        ))
    })
}

fn parse_volume_identity_bytes(bytes: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(bytes).ok()?.strip_suffix('\n')?;
    let hex = text
        .strip_prefix(VOLUME_ID_PREFIX)
        .or_else(|| text.strip_prefix(LEGACY_VOLUME_ID_PREFIX))?;
    if hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Some(hex.to_string())
    } else {
        None
    }
}

fn write_volume_identity(root: &Path) -> Result<String> {
    let mut random = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    let mut identity = String::with_capacity(64);
    for byte in random {
        use std::fmt::Write as _;
        write!(&mut identity, "{byte:02x}").expect("writing hex to string");
    }
    let body = format!("{VOLUME_ID_PREFIX}{identity}\n");
    let tmp = root.join(format!(".volume.id.tmp-{identity}"));
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o644)
            .open(&tmp)?;
        file.write_all(body.as_bytes())?;
        file.sync_data()?;
    }
    std::fs::rename(&tmp, root.join(VOLUME_ID_FILE))?;
    sync_directory(root)?;
    Ok(identity)
}

/// An agent-native copy-on-write volume.
///
/// The type is internally synchronized. Batch writes are serialized, while reads,
/// queries, and metadata snapshots can proceed concurrently.
pub struct Volume {
    root: PathBuf,
    volume_identity: RwLock<Option<String>>,
    state: RwLock<State>,
    chunks: RwLock<im::HashMap<Hash, ChunkRef>>,
    trigram_index: RwLock<Option<TrigramIndex>>,
    compute_cache: RwLock<ComputeCache>,
    slabs: RwLock<BTreeMap<u64, Arc<File>>>,
    read_snap: arc_swap::ArcSwap<ReadSnapshot>,
    active_slab: Mutex<ActiveSlab>,
    /// The single active journal writer: a `.journal` segment before the
    /// N8 upgrade, the `.journal2` segment after it (`.journal` then
    /// freezes). Segment ids come from one combined sequence, so
    /// `SyncWaiter.seg_id` identifies the segment in either stream.
    journal: Mutex<JournalWriter>,
    /// Journal-resident chunk payloads awaiting slab backfill, keyed by
    /// content hash. Published inside `ReadSnapshot` (see there); this
    /// lock-guarded map is the write-side source for publishes.
    pending_payloads: RwLock<PendingMap>,
    /// Decoded, hash-verified chunks retained for repeated partial reads.
    /// This is a performance cache only: insertion happens only after the
    /// whole chunk has satisfied its content hash, and entries are immutable.
    ///
    /// The cache is shared process-wide across every open and close of every
    /// volume: content addressing makes entries immutable and valid forever,
    /// so discarding verified plaintext at close only forced the next open to
    /// re-read, re-decrypt and re-verify identical bytes. Persistence is a
    /// confidentiality-lifetime trade, documented in docs/FORMAT.md: plaintext of
    /// recently accessed chunks remains in process memory (bounded by
    /// VERIFIED_CHUNK_CACHE_BYTES) after the volume handle is dropped. It
    /// never extends beyond process exit, and it never reveals plaintext a
    /// reader could not have decrypted anyway, because insertion requires
    /// either successful AEAD authentication of the volume's own ciphertext
    /// or a whole-chunk hash match.
    verified_chunks: Arc<Mutex<VerifiedChunkCache>>,
    /// Highest `through_tx` of a durably synced Backfill marker this
    /// handle has observed. Journal2 segments at or below it are the
    /// only ones pruning may remove.
    wal_backfill_frontier: std::sync::atomic::AtomicU64,
    /// Chunk slabs holding appended-but-not-yet-fsynced bytes. The
    /// sync-group flusher fdatasyncs them before each journal fdatasync so
    /// no durable journal event can reference un-durable slab bytes.
    dirty_slabs: Mutex<BTreeSet<u64>>,
    /// Group-commit fsync batching queue; see `SyncGroup`.
    sync_group: Mutex<SyncGroup>,
    /// Mutation sections queued-or-running right now. The flusher uses
    /// the count to decide whether a bounded linger can pull more
    /// commits into the covering round; see `InflightCount`.
    inflight_mutations: AtomicUsize,
    /// Shared `snapshot.lock` descriptor for mutation guards, opened
    /// lazily on the first mutation. flock lock/unlock pairs on it are
    /// serialized by `write_lock`; see `MutationGuard`'s field order.
    snapshot_lock_file: std::sync::OnceLock<File>,
    write_lock: Mutex<()>,
    read_only: bool,
    key_source: RwLock<KeySource>,
    capability_master: RwLock<Option<[u8; 32]>>,
    enc_keys: RwLock<Vec<[u8; 32]>>,
    /// Cached journal ancestry index keyed by head transaction, so repeated
    /// merges on a long-lived volume do not rescan the whole journal.
    ancestry_cache: Mutex<Option<(u64, Arc<AncestryIndex>)>>,
    limits: Mutex<limits::Policies>,
    /// Session-only volume-wide physical ceiling (apparent on-disk bytes
    /// of volume-owned files; see `PhysicalUsage`). Deliberately not
    /// per-branch: slab/journal bytes are shared by deduplication and
    /// history, so no truthful per-branch physical attribution exists.
    /// Not persisted; a fresh open starts unlimited.
    physical_limit: RwLock<Option<u64>>,
    replication_coordinator: RwLock<Option<Arc<dyn ReplicationCoordinator>>>,
    /// Sticky local fence set when a replicated commit failed after the
    /// local journal append: this handle's head may diverge from the
    /// quorum-acknowledged head, so it must refuse further replicated
    /// writes instead of building on a diverged transaction. Cleared only
    /// by installing a fresh coordinator (operator revalidation/rejoin).
    replication_commit_poisoned: std::sync::atomic::AtomicBool,
    _process_lock: Option<File>,
}

impl Drop for Volume {
    fn drop(&mut self) {
        if read_timing_enabled() {
            print_read_timing();
        }
    }
}

/// Record every chunk of one file metadata as GC-live (hash -> logical len),
/// assigning a stable first-seen locality rank in logical traversal order.
/// Copying victim chunks in this order keeps chunks that are normally read
/// together adjacent in replacement slabs instead of scattering them by hash.
fn add_live_meta(
    live: &mut HashMap<Hash, u32>,
    locality: &mut HashMap<Hash, u64>,
    next_locality: &mut u64,
    meta: &FileMeta,
) {
    for chunk in &meta.chunks {
        live.insert(chunk.hash, chunk.len);
        if let std::collections::hash_map::Entry::Vacant(entry) = locality.entry(chunk.hash) {
            entry.insert(*next_locality);
            *next_locality += 1;
        }
    }
}

/// Every chunk hash reachable from a `State`'s namespace, fork bases, and
/// merge-base snapshots. Replayed WAL payloads outside this set belong to
/// deleted or GC-reclaimed chunks and must not be resurrected.
fn state_chunk_hashes(state: &State) -> HashSet<Hash> {
    let mut hashes = HashSet::new();
    for world in state.worldlines.values() {
        for files in [&world.files, &world.base] {
            for meta in files.values() {
                hashes.extend(meta.chunks.iter().map(|chunk| chunk.hash));
            }
        }
        for snapshot in world.merge_bases.values() {
            for meta in snapshot.values() {
                hashes.extend(meta.chunks.iter().map(|chunk| chunk.hash));
            }
        }
    }
    hashes
}

/// Structural three-way JSON merge of (base, target, source) byte contents.
/// Returns pretty-printed merged bytes with a trailing newline, or `None`
/// when any side is not JSON or any value conflicts. Object keys merge
/// recursively per key; scalars and arrays merge only when one side kept
/// the base value (both-changed arrays with different contents conflict,
/// since element-wise array merge is not well-defined).
fn merge_json_bytes(base: &[u8], target: &[u8], source: &[u8]) -> Option<Vec<u8>> {
    let base: serde_json::Value = serde_json::from_slice(base).ok()?;
    let target: serde_json::Value = serde_json::from_slice(target).ok()?;
    let source: serde_json::Value = serde_json::from_slice(source).ok()?;
    let merged = merge_json_opt(Some(&base), Some(&source), Some(&target))??;
    let mut out = serde_json::to_vec_pretty(&merged).ok()?;
    out.push(b'\n');
    Some(out)
}

/// Three-way merge over optional values (`None` = absent/deleted).
/// Outer `None` means conflict; inner `None` means the merged value is absent.
fn merge_json_opt(
    base: Option<&serde_json::Value>,
    source: Option<&serde_json::Value>,
    target: Option<&serde_json::Value>,
) -> Option<Option<serde_json::Value>> {
    if source == target {
        return Some(source.cloned());
    }
    if base == source {
        return Some(target.cloned());
    }
    if base == target {
        return Some(source.cloned());
    }
    if let (
        Some(serde_json::Value::Object(base_obj)),
        Some(serde_json::Value::Object(src_obj)),
        Some(serde_json::Value::Object(dst_obj)),
    ) = (base, source, target)
    {
        let mut keys = BTreeSet::new();
        for key in base_obj.keys().chain(src_obj.keys()).chain(dst_obj.keys()) {
            keys.insert(key.clone());
        }
        let mut merged = serde_json::Map::new();
        for key in keys {
            let value = merge_json_opt(base_obj.get(&key), src_obj.get(&key), dst_obj.get(&key))?;
            if let Some(value) = value {
                merged.insert(key, value);
            }
        }
        return Some(Some(serde_json::Value::Object(merged)));
    }
    None
}

struct RotationRewrite {
    placements: HashMap<Hash, ChunkRef>,
    new_files: BTreeMap<u64, Arc<File>>,
    new_end_offsets: BTreeMap<u64, u64>,
    old_slab_ids: Vec<u64>,
}

fn digest_u64(hasher: &mut blake3::Hasher, value: u64) {
    hasher.update(&value.to_le_bytes());
}

fn digest_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    digest_u64(hasher, bytes.len() as u64);
    hasher.update(bytes);
}

fn digest_str(hasher: &mut blake3::Hasher, value: &str) {
    digest_bytes(hasher, value.as_bytes());
}

fn digest_file_meta(hasher: &mut blake3::Hasher, meta: &FileMeta) {
    digest_u64(hasher, meta.object);
    digest_u64(hasher, meta.size);
    digest_u64(hasher, meta.created_tx);
    digest_u64(hasher, meta.modified_tx);
    digest_u64(hasher, meta.chunks.len() as u64);
    for chunk in &meta.chunks {
        hasher.update(&chunk.hash);
        digest_u64(hasher, chunk.len as u64);
    }
    digest_u64(hasher, meta.attrs.len() as u64);
    for (key, value) in &meta.attrs {
        digest_str(hasher, key);
        digest_str(hasher, value);
    }
    digest_u64(hasher, meta.provenance.len() as u64);
    for provenance in &meta.provenance {
        digest_str(hasher, &provenance.kind);
        digest_str(hasher, &provenance.reference);
    }
}

fn digest_file_map(hasher: &mut blake3::Hasher, files: &OrdMap<String, FileMeta>) {
    digest_u64(hasher, files.len() as u64);
    for (path, meta) in files.iter() {
        digest_str(hasher, path);
        digest_file_meta(hasher, meta);
    }
}

/// Canonical deterministic digest of the complete logical namespace state.
/// This is deliberately derived rather than stored: replicas cannot carry a
/// forged or stale digest, and old volumes do not need a format migration.
/// It includes fork/merge metadata and object ids because those affect the
/// exact replicated state even when head file bytes happen to be equal.
fn canonical_state_digest(state: &State) -> String {
    let mut hasher = blake3::Hasher::new();
    // The derivation domain intentionally keeps the pre-rename product
    // name: the digest is live-computed on both sides of every comparison
    // (replication frames, failover health inspection), so the string is
    // never user-visible, and rolling upgrades replicate mixed
    // AgentFS/Banyan release pairs whose digests must agree on identical
    // state. Same argument as the chunk encryption derivation below.
    hasher.update(b"agentfs-state-digest-v1\0");
    digest_u64(&mut hasher, state.last_tx);
    digest_u64(&mut hasher, state.next_object);
    digest_u64(&mut hasher, state.worldlines.len() as u64);
    for (name, world) in &state.worldlines {
        digest_str(&mut hasher, name);
        digest_u64(&mut hasher, world.generation);
        match &world.forked_from {
            Some(fork) => {
                hasher.update(&[1]);
                digest_str(&mut hasher, &fork.source);
                digest_u64(&mut hasher, fork.tx);
            }
            None => {
                hasher.update(&[0]);
            }
        }
        digest_file_map(&mut hasher, &world.files);
        digest_file_map(&mut hasher, &world.base);
        digest_u64(&mut hasher, world.merge_bases.len() as u64);
        for (target, files) in &world.merge_bases {
            digest_str(&mut hasher, target);
            digest_file_map(&mut hasher, files);
        }
    }
    digest_u64(&mut hasher, state.revoked_tokens.len() as u64);
    for token in &state.revoked_tokens {
        digest_u64(&mut hasher, *token);
    }
    hex32(hasher.finalize().as_bytes())
}

impl Volume {
    pub fn create(root: impl AsRef<Path>) -> Result<Self> {
        Self::create_with_options(root, &VolumeOpenOptions::default())
    }

    pub fn create_with_options(
        root: impl AsRef<Path>,
        options: &VolumeOpenOptions,
    ) -> Result<Self> {
        let root = root.as_ref();
        if root.join(VOLUME_FILE).exists() {
            return Err(Error::VolumeExists(root.display().to_string()));
        }
        if root.exists() && std::fs::read_dir(root)?.next().is_some() {
            return Err(Error::RootNotEmpty(root.display().to_string()));
        }

        let external_key = match &options.key_source {
            KeySource::InVolume => None,
            KeySource::External(path) => {
                if path_inside(path, root) {
                    return Err(Error::InvalidInput(format!(
                        "external key file `{}` cannot be inside the volume root",
                        path.display()
                    )));
                }
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
                if path.exists() {
                    return Err(Error::InvalidInput(format!(
                        "external key file `{}` already exists; refusing to silently share key material across volumes",
                        path.display()
                    )));
                }
                crate::capability::write_capability_key(path)?;
                Some((
                    path.clone(),
                    crate::capability::read_capability_key_file(path)?,
                ))
            }
        };

        std::fs::create_dir_all(root.join("slabs"))?;
        std::fs::create_dir_all(root.join("journal"))?;
        std::fs::create_dir_all(root.join("manifests"))?;
        std::fs::write(root.join(VOLUME_FILE), VOLUME_MAGIC)?;
        write_volume_identity(root)?;
        if let Some((_, key)) = &external_key {
            crate::capability::write_key_binding(
                root,
                &crate::capability::KeyBinding {
                    external: true,
                    current: crate::capability::key_fingerprint(key),
                    previous: None,
                },
            )?;
        } else {
            crate::capability::write_capability_key(&root.join("capability.key"))?;
        }
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(root.join(SNAPSHOT_LOCK_FILE))?;
        create_slab(&root.join("slabs"), 1)?;
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(journal_path(&root.join("journal"), 1))?;
        // Creation durability: sync the marker file and every directory
        // entry created above (subdirectories, VOLUME, first journal
        // segment, and the volume root itself in its parent), so a power
        // loss right after create() cannot lose names that later synced
        // commits depend on.
        File::open(root.join(VOLUME_FILE))?.sync_data()?;
        sync_directory(root)?;
        sync_directory(&root.join("journal"))?;
        sync_directory(&root.join("slabs"))?;
        sync_directory(&root.join("manifests"))?;
        let parent = root
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync_directory(parent)?;
        Self::open_internal(root, None, false, options)
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_internal(root, None, false, &VolumeOpenOptions::default())
    }

    pub fn open_with_options(root: impl AsRef<Path>, options: &VolumeOpenOptions) -> Result<Self> {
        Self::open_internal(root, None, false, options)
    }

    /// Open a read-only snapshot without taking the writer lock. The snapshot is the
    /// newest consistently replayed journal prefix visible to this process.
    pub fn open_read_only(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_internal(root, None, true, &VolumeOpenOptions::default())
    }

    pub fn open_read_only_with_options(
        root: impl AsRef<Path>,
        options: &VolumeOpenOptions,
    ) -> Result<Self> {
        Self::open_internal(root, None, true, options)
    }

    /// Open a read-only view of the volume at or before a historical transaction.
    ///
    /// Replay bases off the newest checkpoint manifest at or before the
    /// target and depends on journal segments being retained for later
    /// transactions. It never writes or truncates recovery tails.
    pub fn open_at(root: impl AsRef<Path>, tx: u64) -> Result<Self> {
        Self::open_internal(root, Some(tx), true, &VolumeOpenOptions::default())
    }

    pub fn open_at_with_options(
        root: impl AsRef<Path>,
        tx: u64,
        options: &VolumeOpenOptions,
    ) -> Result<Self> {
        Self::open_internal(root, Some(tx), true, options)
    }

    fn open_internal(
        root: impl AsRef<Path>,
        at_tx: Option<u64>,
        read_only: bool,
        options: &VolumeOpenOptions,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let volume_file = root.join(VOLUME_FILE);
        if !volume_file.exists() || !volume_marker_matches(&std::fs::read(&volume_file)?) {
            return Err(Error::NotVolume(root.display().to_string()));
        }

        if !read_only && root.join(REPLICATION_FENCED_FILE).exists() {
            return Err(Error::InvalidInput(format!(
                "volume at {} is fenced by a completed failover ({} present): writable open refused; inspect the copy read-only, reseed it from the promoted primary, or remove the marker only if this copy is deliberately being restored to service",
                root.display(),
                REPLICATION_FENCED_FILE
            )));
        }

        let process_lock = if read_only {
            None
        } else {
            let lock_file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(root.join("writer.lock"))?;
            // Retry briefly: lock release from a just-closed previous handle
            // (or transient kernel pressure under heavy parallel load) can
            // make the first non-blocking attempt fail spuriously. A truly
            // live writer still yields VolumeLocked after the retry budget.
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
            loop {
                match rustix::fs::flock(
                    &lock_file,
                    rustix::fs::FlockOperation::NonBlockingLockExclusive,
                ) {
                    Ok(()) => break,
                    Err(_) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => {
                        return Err(Error::VolumeLocked(root.display().to_string()));
                    }
                }
            }
            Some(lock_file)
        };
        // Writable-open recovery can truncate torn slab/journal tails and
        // recreate missing scaffold files. Those writes are part of the same
        // mutation domain as ordinary commits, so hold the snapshot lock
        // shared for the whole open rather than letting a live backup copy a
        // generation while recovery is rewriting it.
        let _snapshot_open_guard = if read_only {
            None
        } else {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(root.join(SNAPSHOT_LOCK_FILE))?;
            rustix::fs::flock(&file, rustix::fs::FlockOperation::LockShared)
                .map_err(std::io::Error::from)?;
            Some(SnapshotSharedGuard { file })
        };
        let slab_dir = root.join("slabs");
        let journal_dir = root.join("journal");
        if !read_only {
            std::fs::create_dir_all(&slab_dir)?;
            std::fs::create_dir_all(&journal_dir)?;
            std::fs::create_dir_all(root.join("manifests"))?;
            // Persist subdirectory entries before any commit can reference
            // slabs/journal segments inside them (legacy/incomplete volumes
            // reaching writable open without create()'s sync pass).
            sync_directory(&root)?;
        }

        let volume_identity = volume_identity_at(&root)?;

        let scan = scan_slabs(&slab_dir, read_only)?;
        let mut slab_files = scan.files;
        let mut end_offsets = scan.end_offsets;
        let chunk_index: im::HashMap<Hash, ChunkRef> = scan.chunks.into_iter().collect();
        if slab_files.is_empty() && !read_only {
            let file = create_slab(&slab_dir, 1)?;
            slab_files.insert(1, file);
            end_offsets.insert(1, SLAB_HEADER_LEN);
        }

        let key_binding = crate::capability::read_key_binding(&root)?;
        let mut key_source_used = KeySource::InVolume;
        let mut capability_master = None;
        let enc_keys: Vec<[u8; 32]>;
        if let Some(binding) = key_binding.as_ref().filter(|binding| binding.external) {
            let key_path = match &options.key_source {
                KeySource::External(path) => path.clone(),
                KeySource::InVolume => {
                    return Err(Error::InvalidInput(format!(
                        "volume `{}` is bound to an external key; supply its key file",
                        root.display()
                    )))
                }
            };
            let key = crate::capability::read_capability_key_file(&key_path)?;
            let presented_is_current =
                crate::capability::key_fingerprint_matches(&key, &binding.current);
            let presented_is_previous = binding
                .previous
                .map(|previous| crate::capability::key_fingerprint_matches(&key, &previous))
                .unwrap_or(false);
            let mut accepted = vec![binding.current];
            if let Some(previous) = binding.previous {
                if !accepted.contains(&previous) {
                    accepted.push(previous);
                }
            }
            // `previous` names the staged replacement before activation and the
            // retired key after activation. A canonical file matching it is
            // valid only in the genuine post-rename/stale-binding state, where
            // the `.prev` sidecar still contains the binding's current key.
            // This prevents pointing `--key-file` directly at `.next` and
            // silently making staged material the primary encryption domain.
            let stale_post_activation = presented_is_previous
                && !presented_is_current
                && crate::capability::read_capability_key_file(&suffixed_path(&key_path, ".prev"))
                    .map(|previous_key| {
                        crate::capability::key_fingerprint_matches(&previous_key, &binding.current)
                    })
                    .unwrap_or(false);
            if !presented_is_current && !stale_post_activation {
                return Err(Error::InvalidInput(format!(
                    "external capability key `{}` does not match the current key binding for volume `{}`",
                    key_path.display(),
                    root.display()
                )));
            }

            // The canonical file is always the token-signing/master key and
            // the primary encryption key. Sidecars are decryption-only key
            // material for a rotation window. Unknown sidecars are ignored;
            // corrupt sidecars fail writable opens because they may be the only
            // remaining decrypt key for scan-preferred old slabs.
            let mut master_keys = vec![key];
            for sidecar in [
                suffixed_path(&key_path, ".next"),
                suffixed_path(&key_path, ".prev"),
            ] {
                if !path_present(&sidecar)? {
                    continue;
                }
                let sidecar_key = match crate::capability::read_capability_key_file(&sidecar) {
                    Ok(key) => key,
                    Err(error) if !read_only => return Err(error),
                    Err(_) => continue,
                };
                if accepted
                    .iter()
                    .any(|stored| crate::capability::key_fingerprint_matches(&sidecar_key, stored))
                    && !master_keys.contains(&sidecar_key)
                {
                    master_keys.push(sidecar_key);
                }
            }
            capability_master = Some(key);
            key_source_used = KeySource::External(key_path);
            enc_keys = master_keys.iter().map(derive_encryption_key).collect();
        } else {
            if let KeySource::External(path) = &options.key_source {
                return Err(Error::InvalidInput(format!(
                    "external key `{}` was supplied, but volume `{}` is not bound to an external key; migrate the volume key explicitly",
                    path.display(),
                    root.display()
                )));
            }
            if !read_only {
                // Never silently replace or bypass the volume key. If encrypted
                // chunks exist and the key is gone, generating a fresh key would
                // orphan them; if the key file is corrupt, continuing would write
                // new plaintext chunks into an encrypted volume. Legacy plaintext
                // volumes are the only case allowed to mint a key here.
                let key_path = root.join("capability.key");
                let key_valid = std::fs::read(&key_path)
                    .ok()
                    .and_then(|bytes| crate::capability::parse_capability_key(&bytes))
                    .is_some();
                if !key_valid {
                    if key_path.exists() {
                        return Err(Error::InvalidInput(format!(
                            "capability key at `{}` is corrupt; restore it before writable open",
                            key_path.display()
                        )));
                    }
                    if key_binding.is_some() {
                        return Err(Error::InvalidInput(format!(
                            "capability key at `{}` is missing but the volume has an internal key binding; restore the key instead of generating a new one",
                            key_path.display()
                        )));
                    }
                    if encrypted_chunks_present(&slab_files, &chunk_index)?
                        || journal2_has_encrypted_payloads(&journal_dir)?
                    {
                        return Err(Error::InvalidInput(format!(
                            "capability key at `{}` is missing but encrypted chunks exist; restore the key instead of generating a new one",
                            key_path.display()
                        )));
                    }
                    crate::capability::write_capability_key(&key_path)?;
                }
            }
            let key_path = root.join("capability.key");
            match crate::capability::read_capability_key_file(&key_path) {
                Ok(key) => {
                    if let Some(binding) = key_binding.as_ref().filter(|binding| !binding.external)
                    {
                        if !crate::capability::key_fingerprint_matches(&key, &binding.current) {
                            return Err(Error::InvalidInput(format!(
                                "capability key `{}` does not match the volume key binding",
                                key_path.display()
                            )));
                        }
                    }
                    capability_master = Some(key);
                }
                Err(error) if key_binding.is_some() => return Err(error),
                Err(_) => {}
            }
            enc_keys = load_encryption_keys(&root, !read_only)?;
        }

        // A read-only open of a slab-less volume keeps an empty slab map
        // (active id 0); every write path is rejected by `ensure_writable`.
        let active_id = slab_files.keys().next_back().copied().unwrap_or(0);
        let active_file_len = slab_files
            .get(&active_id)
            .map(|file| file.metadata().map(|meta| meta.len()))
            .transpose()?
            .unwrap_or(0);
        let active_len = *end_offsets.get(&active_id).unwrap_or(&SLAB_HEADER_LEN);
        if active_len < active_file_len && !read_only {
            // Incomplete trailing appends were never journal-committed. Remove them before reuse.
            slab_files
                .get(&active_id)
                .expect("active slab exists")
                .set_len(active_len)?;
        }

        // Base replay on the newest checkpoint manifest at or before the
        // target transaction instead of replaying from genesis. For
        // read-only opens at the head this is simply the latest manifest.
        let mut state = if read_only {
            load_manifest_at_or_before(&root, at_tx.unwrap_or(u64::MAX))?
                .unwrap_or_else(fresh_state)
        } else {
            load_latest_manifest(&root)?.unwrap_or_else(fresh_state)
        };
        let base_tx = state.last_tx;
        // Pruned history must never be silently mis-replayed: historical
        // targets below the watermark are refused, and a base checkpoint
        // older than the watermark means required events are gone.
        let watermark = prune_watermark(&root)?;
        if let Some(limit) = at_tx {
            if limit < watermark {
                return Err(Error::InvalidInput(format!(
                    "transaction {limit} has been pruned (watermark {watermark}); earlier history is no longer retained"
                )));
            }
        }
        if watermark > base_tx {
            return Err(Error::CorruptJournal(format!(
                "prune watermark {watermark} is ahead of the newest usable checkpoint (tx {base_tx}); refusing to replay across pruned history"
            )));
        }
        let mut segments = combined_journal_segments(&journal_dir)?;
        // Check the durable anchor BEFORE creating any segment: if an
        // anchored segment vanished, recreating an empty segment with the
        // same id would mask the loss and silently rewind head. The
        // anchor tracks the combined (.journal + .journal2) id space, so
        // this check is also the old-binary tripwire for WAL volumes.
        verify_journal_anchor(&journal_dir, &segments)?;
        verify_segment_contiguity(&segments)?;
        if segments.is_empty() && !read_only {
            let path = journal_path(&journal_dir, 1);
            OpenOptions::new().create(true).append(true).open(&path)?;
            // Anchor the first segment in the same dir-sync window so a
            // lost power can only drop both dentries together.
            write_journal_anchor(&journal_dir, 1)?;
            sync_directory(&journal_dir)?;
            segments = combined_journal_segments(&journal_dir)?;
        }
        let mut active_journal_tail = None;
        let active_journal_id = segments.last().map(|(id, _)| *id).unwrap_or(0);
        // Pending-payload index rebuilt from the journal2 stream, and
        // the durable backfill frontier from Backfill markers.
        let mut pending: PendingMap = im::HashMap::new();
        let mut wal_frontier_replayed: u64 = 0;
        for (id, path) in &segments {
            let journal2_segment = is_journal2_path(path);
            // Skip segments the base manifest already covers, and (for
            // historical read-only opens) stop at the first segment past the
            // target. Transaction order increases monotonically with segment
            // id, so skipping is safe. The active segment is always fully
            // scanned in writable mode so a torn tail is still detected.
            // Journal2 segments are the exception to the covered-skip:
            // a manifest can cover a WAL commit whose payloads are not
            // yet backfilled, so payloads and frontier markers must be
            // collected even for covered segments (state application
            // still skips them via the last_tx guard below).
            if *id != active_journal_id || read_only {
                if let Some((first_tx, last_tx)) = journal_segment_tx_range(path)? {
                    if journal2_segment {
                        if read_only {
                            if let Some(limit) = at_tx {
                                if first_tx > limit {
                                    break;
                                }
                            }
                        }
                    } else {
                        if last_tx <= base_tx {
                            continue;
                        }
                        if read_only {
                            if let Some(limit) = at_tx {
                                if first_tx > limit {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            let mut apply_error: Option<Error> = None;
            let mut applied_events = 0u64;
            let end_offset = for_each_journal_event(path, &mut |event| {
                if apply_error.is_some() {
                    return;
                }
                let included = at_tx.is_none_or(|limit| event.tx() <= limit);
                let mut event = event;
                if included {
                    if let Event::CommitGroupV2 {
                        tx,
                        batches,
                        payloads,
                    } = &mut event
                    {
                        for (hash, bytes) in payloads.drain(..) {
                            if !chunk_index.contains_key(&hash) {
                                // Validate decodability only when no slab
                                // copy can serve reads: a retained
                                // pre-rotation segment carries old-key
                                // payloads for chunks since rewritten under
                                // the new key, and the slab copy (plus the
                                // frontier drop above) is authoritative for
                                // those.
                                match decode_chunk_payload(&bytes, 0, 0, &enc_keys) {
                                    Ok(decoded) if blake3::hash(&decoded).as_bytes() == &hash => {}
                                    Ok(_) => {
                                        apply_error = Some(Error::CorruptJournal(format!(
                                            "journal2 payload for chunk {} at tx {} does not hash to its key",
                                            hex32(&hash),
                                            tx
                                        )));
                                        return;
                                    }
                                    Err(error) => {
                                        // No key material at all: this may be
                                        // an encrypted payload whose key is
                                        // missing (open refuses below or
                                        // verify reports it), not provably
                                        // corrupt bytes. Keep the payload
                                        // pending instead of failing the
                                        // whole volume.
                                        if !enc_keys.is_empty() {
                                            apply_error = Some(Error::CorruptJournal(format!(
                                                "journal2 payload for chunk {} at tx {} is undecodable: {error}",
                                                hex32(&hash),
                                                tx
                                            )));
                                            return;
                                        }
                                    }
                                }
                            }
                            // Slab-resident payloads are authoritative; never
                            // shadow them with a duplicate pending entry.
                            if chunk_index.contains_key(&hash) {
                                continue;
                            }
                            pending.insert(
                                hash,
                                PendingPayload {
                                    bytes: Arc::new(bytes),
                                    tx: *tx,
                                },
                            );
                        }
                        // A commit referencing a hash that is neither
                        // journal-resident nor slab-resident is corrupt: the
                        // payload should have ridden this record (WAL path)
                        // or the chunk should have been slabbed before the
                        // journal sync (slab path). Refuse loudly.
                        for batch in batches.iter() {
                            for (_, meta) in &batch.upserts {
                                for desc in &meta.chunks {
                                    if !pending.contains_key(&desc.hash)
                                        && !chunk_index.contains_key(&desc.hash)
                                    {
                                        apply_error = Some(Error::CorruptJournal(format!(
                                            "journal commit tx {} references chunk {} with no payload in journal2 and no slab entry; refusing silent replay",
                                            tx,
                                            hex32(&desc.hash)
                                        )));
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
                match &event {
                    Event::Backfill { through_tx, .. } => {
                        wal_frontier_replayed = wal_frontier_replayed.max(*through_tx);
                        // entries whose commits are at/below the
                        // frontier and that the slab scan can already
                        // serve are no longer journal-resident.
                        let frontier = *through_tx;
                        pending.retain(|hash, payload| {
                            !(payload.tx <= frontier && chunk_index.contains_key(hash))
                        });
                        return;
                    }
                    Event::CommitGroupV2 { .. } if included => {}
                    Event::CommitGroupV2 { .. } => {}
                    _ => {}
                }
                if included && event.tx() > state.last_tx {
                    // Journal history must be contiguous: a missing segment or
                    // dropped transaction must never silently yield a state
                    // that claims the correct head while skipping writes.
                    if event.tx() != state.last_tx + 1 {
                        apply_error = Some(Error::CorruptJournal(format!(
                            "journal transaction gap: expected tx {} but found tx {}",
                            state.last_tx + 1,
                            event.tx()
                        )));
                        return;
                    }
                    if let Err(error) = apply_event(&mut state, &event) {
                        apply_error = Some(error);
                    } else {
                        applied_events += 1;
                        volume_fault_after("replay-apply", applied_events);
                    }
                }
            })?;
            if let Some(error) = apply_error {
                return Err(error);
            }
            let disk_len = std::fs::metadata(path)?.len();
            if !read_only && *id == active_journal_id && end_offset < disk_len {
                active_journal_tail = Some(end_offset);
            }
        }

        // Retained journal segments still carry chunks that later commits
        // deleted or that GC reclaimed. Reconstituting those into the pending
        // index would resurrect dead slab bytes on the next backfill, so keep
        // only payloads the replayed state still references.
        let live_chunks = state_chunk_hashes(&state);
        pending.retain(|hash, _| live_chunks.contains(hash));

        // A historical target beyond the head must not silently open the
        // head state: the caller asked for a specific past view.
        if let Some(limit) = at_tx {
            if limit > state.last_tx {
                return Err(Error::InvalidInput(format!(
                    "transaction {limit} is beyond the volume head {}",
                    state.last_tx
                )));
            }
        }

        // Adopt/heal the anchor only now that replay has succeeded: an
        // anchor written before replay would bless a truncated head even
        // when this open then fails.
        if !read_only {
            adopt_journal_anchor(&journal_dir, &segments)?;
        }

        let mut journal = if read_only {
            // Never create or request write access on a read-only open, so
            // snapshots on read-only media open cleanly. With no segments
            // the journal directory itself is the placeholder handle.
            match segments.last() {
                Some((id, path)) => JournalWriter::open_readonly(*id, path.clone())?,
                None => JournalWriter::open_readonly(0, journal_dir.clone())?,
            }
        } else {
            let (_, active_journal_path) = segments.last().expect("journal segment exists").clone();
            let journal = JournalWriter::open(active_journal_id, active_journal_path)?;
            if let Some(end) = active_journal_tail {
                volume_fault("replay-tail-truncate");
                journal.truncate(end)?;
            }
            journal
        };

        // N8 WAL upgrade: a writable open stops appending v1 frames. The
        // next segment id in the combined space becomes the first
        // `.journal2`; the old `.journal` stays frozen and replayable.
        // The anchor records the combined newest id, which is exactly what
        // makes every anchor-aware older binary refuse this volume loudly
        // (it cannot see `.journal2` names) instead of replaying a
        // truncated head. Creating the segment and rewriting the anchor
        // share one dir-sync window, so power loss drops both together.
        if !read_only && !journal.is_journal2() {
            let next_id = journal.id + 1;
            let next_path = journal2_path(&journal_dir, next_id);
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&next_path)?;
            write_journal_anchor(&journal_dir, next_id)?;
            volume_fault("journal2-upgrade-pre-dirsync");
            File::open(&journal_dir)?.sync_all()?;
            volume_fault("journal2-upgrade-dirsynced");
            journal = JournalWriter::open(next_id, next_path)?;
        }

        let compute_cache = ComputeCache::load(&root);
        let read_snap = arc_swap::ArcSwap::new(Arc::new(ReadSnapshot {
            state: state.clone(),
            chunks: chunk_index.clone(),
            pending: pending.clone(),
            slabs: slab_files.clone(),
        }));
        let volume = Self {
            root,
            volume_identity: RwLock::new(volume_identity),
            state: RwLock::new(state),
            chunks: RwLock::new(chunk_index),
            trigram_index: RwLock::new(None),
            compute_cache: RwLock::new(compute_cache),
            slabs: RwLock::new(slab_files),
            read_snap,
            active_slab: Mutex::new(ActiveSlab {
                id: active_id,
                len: active_len,
                max_bytes: MAX_SLAB_BYTES,
            }),
            journal: Mutex::new(journal),
            pending_payloads: RwLock::new(pending),
            verified_chunks: global_verified_chunks(),
            wal_backfill_frontier: std::sync::atomic::AtomicU64::new(wal_frontier_replayed),
            dirty_slabs: Mutex::new(BTreeSet::new()),
            sync_group: Mutex::new(SyncGroup::default()),
            inflight_mutations: AtomicUsize::new(0),
            snapshot_lock_file: std::sync::OnceLock::new(),
            write_lock: Mutex::new(()),
            read_only,
            key_source: RwLock::new(key_source_used),
            capability_master: RwLock::new(capability_master),
            enc_keys: RwLock::new(enc_keys),
            ancestry_cache: Mutex::new(None),
            limits: Mutex::default(),
            physical_limit: RwLock::new(None),
            replication_coordinator: RwLock::new(None),
            replication_commit_poisoned: std::sync::atomic::AtomicBool::new(false),
            _process_lock: process_lock,
        };
        // Recovered journal-resident payloads are drained to slabs before
        // the handle serves writes: this turns replay's pending index back
        // into ordinary slab placements and advances the durable backfill
        // frontier, so pruning and GC start from a fully-materialized
        // state. A crash mid-drain is idempotent (slab copies are keyed by
        // content hash and replay prefers them over the pending entry).
        if !read_only
            && !volume
                .pending_payloads
                .read()
                .expect("pending lock poisoned")
                .is_empty()
        {
            volume.backfill_journal()?;
        }
        Ok(volume)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Non-secret persistent lineage identity, or None for a legacy volume
    /// whose operator has not explicitly adopted one.
    pub fn volume_identity(&self) -> Option<String> {
        self.volume_identity
            .read()
            .expect("volume identity lock poisoned")
            .clone()
    }

    /// Explicitly bind a legacy pre-identity volume to a freshly generated
    /// lineage identity. This is idempotent for an already identified volume.
    /// It is deliberately not implicit in writable open: two pre-identity
    /// copies cannot prove whether they share lineage, so inventing identities
    /// as a side effect could turn one replica family into conflicting lineages
    /// without the operator reconciling them.
    pub fn adopt_volume_identity(&self) -> Result<String> {
        self.ensure_writable()?;
        let _mutation = self.mutation_guard()?;
        let mut current = self
            .volume_identity
            .write()
            .expect("volume identity lock poisoned");
        if let Some(existing) = current.as_ref() {
            return Ok(existing.clone());
        }
        // A prior adoption may have completed the atomic rename but failed or
        // crashed before the in-memory handle observed success. Recheck the
        // durable file under the mutation lock rather than overwriting it with
        // a fresh lineage.
        if let Some(existing) = volume_identity_at(&self.root)? {
            *current = Some(existing.clone());
            return Ok(existing);
        }
        let identity = write_volume_identity(&self.root)?;
        *current = Some(identity.clone());
        Ok(identity)
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub(crate) fn capability_key_material(&self) -> Result<[u8; 32]> {
        self.capability_master
            .read()
            .expect("capability key lock poisoned")
            .ok_or_else(|| Error::InvalidCapabilityToken("volume capability key is missing".into()))
    }

    pub(crate) fn uses_external_key(&self) -> bool {
        matches!(
            *self.key_source.read().expect("key source lock poisoned"),
            KeySource::External(_)
        )
    }

    fn open_options_for_key_source(&self) -> VolumeOpenOptions {
        VolumeOpenOptions {
            key_source: self
                .key_source
                .read()
                .expect("key source lock poisoned")
                .clone(),
        }
    }

    fn backup_root_files(&self) -> Vec<&'static str> {
        if self.uses_external_key() {
            vec![
                "VOLUME",
                VOLUME_ID_FILE,
                crate::capability::KEY_META_FILE,
                PRUNE_WATERMARK_FILE,
            ]
        } else {
            vec![
                "VOLUME",
                VOLUME_ID_FILE,
                "capability.key",
                "capability.key.prev",
                "capability.key.next",
                PRUNE_WATERMARK_FILE,
            ]
        }
    }

    fn mutation_guard(&self) -> Result<MutationGuard<'_>> {
        // Count queued-and-running sections: incrementing before the
        // mutex wait means a writer waiting on `write_lock` still keeps
        // the flusher's linger honest.
        let inflight = InflightCount::new(&self.inflight_mutations);
        let write = self.write_lock.lock().expect("write lock poisoned");
        let file = match self.snapshot_lock_file.get() {
            Some(file) => file,
            None => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(self.root.join(SNAPSHOT_LOCK_FILE))?;
                // `write` serializes this section: the shared descriptor
                // is initialized at most once.
                self.snapshot_lock_file
                    .set(file)
                    .expect("snapshot lock file already set under write lock");
                self.snapshot_lock_file
                    .get()
                    .expect("snapshot lock file set")
            }
        };
        rustix::fs::flock(file, rustix::fs::FlockOperation::LockShared)
            .map_err(std::io::Error::from)?;
        Ok(MutationGuard {
            _inflight: inflight,
            _publish: SnapshotPublisher { volume: self },
            _snapshot: SnapshotSharedLock { file },
            _write: write,
        })
    }

    /// Publish one consistent snapshot of the state, chunk index, and
    /// slab map for lock-free readers. Callers hold the write lock (via
    /// `MutationGuard` or directly), so publishes stay serialized and
    /// never observe a half-applied mutation; the state/chunk/slab
    /// write guards have already been released by the time this runs.
    ///
    /// Runs inside `SnapshotPublisher::drop`, so it must not panic: a
    /// poisoned lock (some writer panicked mid-guard) skips the publish
    /// rather than aborting the process during unwind — every subsequent
    /// lock acquisition still fails loudly on its own `expect`.
    fn publish_snapshot(&self) {
        let (Ok(state), Ok(chunks), Ok(pending), Ok(slabs)) = (
            self.state.read(),
            self.chunks.read(),
            self.pending_payloads.read(),
            self.slabs.read(),
        ) else {
            return;
        };
        self.read_snap.store(Arc::new(ReadSnapshot {
            state: state.clone(),
            chunks: chunks.clone(),
            pending: pending.clone(),
            slabs: slabs.clone(),
        }));
    }

    pub(crate) fn snapshot(&self) -> Arc<ReadSnapshot> {
        self.read_snap.load_full()
    }

    /// Return the intent-bearing DAG execution records preserved in the journal.
    ///
    /// These records are audit metadata. Namespace truth remains defined by commit,
    /// group-commit, and fork events.
    pub fn dag_history(&self) -> Result<Vec<DagExecutionRecord>> {
        let mut records = Vec::new();
        for (_, path) in combined_journal_segments(&self.root.join("journal"))? {
            for_each_journal_event(&path, &mut |event| {
                if let Event::DagExecution {
                    tx,
                    graph_hash,
                    graph_json,
                    transactions,
                } = event
                {
                    records.push(DagExecutionRecord {
                        tx,
                        graph_hash,
                        graph_json,
                        transactions,
                    });
                }
            })?;
        }
        records.sort_by_key(|record| record.tx);
        Ok(records)
    }

    pub(crate) fn record_dag_execution(
        &self,
        graph_hash: String,
        graph_json: String,
        transactions: Vec<(String, u64)>,
        durability: Durability,
    ) -> Result<u64> {
        self.ensure_writable()?;
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        let tx = state.last_tx + 1;
        let event = Event::DagExecution {
            tx,
            graph_hash,
            graph_json,
            transactions,
        };
        self.append_journal_replicated(&mut state, &event, durability)?;
        state.last_tx = state.last_tx.max(tx);
        Ok(tx)
    }

    pub(crate) fn state_revoked_tokens(&self) -> BTreeSet<u64> {
        self.state
            .read()
            .expect("state lock poisoned")
            .revoked_tokens
            .iter()
            .copied()
            .collect()
    }

    pub(crate) fn revoke_token_id(&self, token_id: u64) -> Result<u64> {
        self.ensure_writable()?;
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        if state.revoked_tokens.contains(&token_id) {
            return Err(Error::InvalidCapabilityToken(
                "token already revoked".into(),
            ));
        }
        let tx = state.last_tx + 1;
        let event = Event::RevokeCapability { tx, token_id };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        state.revoked_tokens.insert(token_id);
        state.last_tx = state.last_tx.max(tx);
        Ok(tx)
    }

    pub(crate) fn wasm_cache_get(
        &self,
        module_bytes: &[u8],
        input: &[u8],
        fuel: u64,
        max_memory: u64,
        max_output: u64,
    ) -> Option<Vec<u8>> {
        let key = ComputeCache::key(module_bytes, input, fuel, max_memory, max_output);
        self.compute_cache
            .write()
            .expect("compute cache lock poisoned")
            .get(&key)
    }

    pub(crate) fn wasm_cache_insert(
        &self,
        module_bytes: &[u8],
        input: &[u8],
        fuel: u64,
        max_memory: u64,
        max_output: u64,
        output: &[u8],
    ) -> Result<()> {
        let key = ComputeCache::key(module_bytes, input, fuel, max_memory, max_output);
        {
            let mut cache = self
                .compute_cache
                .write()
                .expect("compute cache lock poisoned");
            if cache.insert(key, output.to_vec()) {
                cache.save(&self.root)?;
            }
        }
        Ok(())
    }

    /// Create an in-process object-capability view restricted to one worldline.
    pub fn scope(&self, capability: Capability) -> Result<ScopedVolume<'_>> {
        validate_worldline_name(capability.worldline())?;
        if !self
            .read_snap
            .load()
            .state
            .worldlines
            .contains_key(capability.worldline())
        {
            return Err(Error::WorldlineNotFound(capability.worldline().to_string()));
        }
        Ok(ScopedVolume::new(self, capability))
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        Ok(())
    }

    /// Stream one file through incremental content-defined chunking without materializing it.
    ///
    /// Memory use is bounded by one maximum-size chunk plus a small read buffer. Chunks
    /// reach slab storage before the namespace commit, preserving the same crash ordering
    /// as batch writes. Orphaned chunks after a crash are immutable unreferenced data and
    /// are reclaimable by GC.
    pub fn put_reader(&self, worldline: &str, path: &str, reader: &mut impl Read) -> Result<u64> {
        self.put_reader_with_options(worldline, path, reader, WriteOptions::default())
    }

    pub fn put_reader_with_options(
        &self,
        worldline: &str,
        path: &str,
        reader: &mut impl Read,
        options: WriteOptions,
    ) -> Result<u64> {
        let reader: &mut dyn Read = reader;
        self.commit_streaming_batch_with_options(
            worldline,
            vec![StreamingWrite::new(path, reader)],
            Vec::new(),
            options,
        )
    }

    /// Commit a mixed batch whose file contents are streamed through CDC ingestion.
    ///
    /// Like memory-resident batch commits, all upserts and deletes are represented by one
    /// journal transaction. Unlike those commits, file contents are never materialized as
    /// whole files in memory. Readers are consumed sequentially while the write lock is held;
    /// use memory-resident commits for tiny latency-sensitive batches and streaming commits
    /// for large artifacts.
    pub fn commit_streaming_batch_with_options(
        &self,
        worldline: &str,
        writes: Vec<StreamingWrite<'_>>,
        deletes: Vec<String>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.commit_streaming_batch_object_qualified(worldline, writes, deletes, options, &[])
    }

    /// Streaming batch commit with compare-and-swap object expectations,
    /// re-checked inside the mutation critical section. The first mismatch
    /// rejects the whole batch with `Error::StaleObject`; nothing is
    /// journaled.
    pub fn commit_streaming_batch_object_qualified(
        &self,
        worldline: &str,
        mut writes: Vec<StreamingWrite<'_>>,
        deletes: Vec<String>,
        options: WriteOptions,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        if writes.is_empty() && deletes.is_empty() {
            return Err(Error::EmptyBatch);
        }

        let mut seen_paths = BTreeSet::new();
        for write in &mut writes {
            write.path = normalize_path(&write.path)?;
            if !seen_paths.insert(write.path.clone()) {
                return Err(Error::DuplicatePath(write.path.clone()));
            }
        }
        let mut normalized_deletes = Vec::with_capacity(deletes.len());
        let mut seen_deletes = BTreeSet::new();
        for path in deletes {
            let path = normalize_path(&path)?;
            if seen_paths.contains(&path) {
                return Err(Error::ConflictingBatchPath(path));
            }
            if !seen_deletes.insert(path.clone()) {
                return Err(Error::DuplicatePath(path));
            }
            normalized_deletes.push(path);
        }

        let _write_guard = self.mutation_guard()?;
        {
            let state = self.state.read().expect("state lock poisoned");
            Self::check_object_expectations(&state, expectations)?;
            let world = state
                .worldlines
                .get(worldline)
                .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
            for path in &normalized_deletes {
                if !world.files.contains_key(path) {
                    return Err(Error::FileNotFound(path.clone(), worldline.into()));
                }
            }
        }

        let mut touched_slabs = BTreeMap::new();
        let mut wal = WalCollector::new();
        let wal_enabled = self
            .journal
            .lock()
            .expect("journal lock poisoned")
            .is_journal2();
        let mut streamed = Vec::with_capacity(writes.len());
        for write in writes {
            let (size, chunks) = self.ingest_reader(
                write.reader,
                options.durability,
                &mut touched_slabs,
                &mut wal,
                wal_enabled,
            )?;
            streamed.push((write.path, size, chunks, write.attrs, write.provenance));
        }
        // Slab fdatasyncs are deferred to the sync-group round covering
        // this commit's journal event: record the touched slabs after
        // their writes and before the journal append so the flusher's
        // length-then-dirty snapshot always observes a completed set.
        self.mark_slabs_dirty(touched_slabs.keys().copied());

        let files = streamed
            .into_iter()
            .map(|(path, size, chunks, attrs, provenance)| GroupFileDraft {
                path,
                size,
                chunks,
                attrs,
                provenance,
            })
            .collect();
        let drafts = vec![(worldline.to_string(), files, normalized_deletes)];
        let (tx, sync) = self.journal_commit_group(
            drafts,
            wal,
            options,
            std::time::Duration::ZERO,
            std::time::Duration::ZERO,
        )?;
        // Match memory-resident commits: publish the mutation before waiting
        // for durability so concurrent durable writers can share one flush.
        drop(_write_guard);
        self.join_commit_sync(sync)?;
        Ok(tx)
    }

    /// Atomically update file metadata attributes without rewriting chunk content.
    ///
    /// Values of `None` remove an attribute. This is used by the POSIX projection
    /// for chmod/chown/xattr metadata and is committed as one journal transaction.
    pub fn update_file_attrs(
        &self,
        worldline: &str,
        path: &str,
        changes: BTreeMap<String, Option<String>>,
    ) -> Result<u64> {
        self.update_file_attrs_object_qualified(worldline, path, changes, None)
    }

    /// Object-qualified attr update: compare-and-swap on the object identity
    /// the caller validated, re-checked inside the mutation guard.
    pub fn update_file_attrs_object_qualified(
        &self,
        worldline: &str,
        path: &str,
        changes: BTreeMap<String, Option<String>>,
        expected: Option<u64>,
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let path = normalize_path(path)?;
        if changes.is_empty() {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let mut meta = match world.files.get(&path).cloned() {
            Some(meta) => meta,
            None => {
                // A vacated path with an expected identity is stale, not
                // missing: the caller holds a handle to an object that
                // used to exist there.
                return Err(match expected {
                    Some(expected) => Error::StaleObject {
                        path: path.clone(),
                        expected,
                        actual: None,
                    },
                    None => Error::FileNotFound(path.clone(), worldline.into()),
                });
            }
        };
        if let Some(expected) = expected {
            if meta.object != expected {
                return Err(Error::StaleObject {
                    path: path.clone(),
                    expected,
                    actual: Some(meta.object),
                });
            }
        }
        let tx = state.last_tx + 1;
        for (key, value) in changes {
            match value {
                Some(value) => {
                    meta.attrs.insert(key, value);
                }
                None => {
                    meta.attrs.remove(&key);
                }
            }
        }
        meta.modified_tx = tx;
        let upserts = vec![(path, meta)];
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: Vec::new(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_commit_parts(&mut state, worldline, &upserts, &[])?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Create a hard link by sharing one object identity across two paths.
    ///
    /// Banyan file bytes remain immutable and copy-on-write. Subsequent writes,
    /// truncations, and metadata updates through any link are propagated to every
    /// link in the same worldline in the same atomic commit, preserving POSIX
    /// shared-inode behavior without mutable chunks.
    pub fn hard_link(&self, worldline: &str, source: &str, target: &str) -> Result<u64> {
        self.hard_link_object_qualified(worldline, source, target, &[])
    }

    /// Object-qualified hard link: compare-and-swap expectations re-checked
    /// inside the mutation guard. Binding the source object ensures the link
    /// is taken on the object the caller validated, not a replacement.
    pub fn hard_link_object_qualified(
        &self,
        worldline: &str,
        source: &str,
        target: &str,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let source = normalize_path(source)?;
        let target = normalize_path(target)?;
        if source == target {
            return Err(Error::InvalidInput(
                "hard link target must differ from source".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        Self::check_object_expectations(&state, expectations)?;
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        if world.files.contains_key(&target) {
            return Err(Error::InvalidInput(
                "hard link target already exists".into(),
            ));
        }
        let mut meta = world
            .files
            .get(&source)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(source.clone(), worldline.into()))?;
        let tx = state.last_tx + 1;
        meta.modified_tx = tx;
        let upserts = vec![(target, meta)];
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: Vec::new(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_commit_parts(&mut state, worldline, &upserts, &[])?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Atomically rename one object key and every descendant key beneath it.
    ///
    /// Banyan namespaces are flat, so POSIX directory rename is represented as one
    /// atomic prefix rewrite. Immutable chunks are shared by the old and new metadata
    /// in the same transaction; no file bytes are copied.
    pub fn rename_prefix(&self, worldline: &str, from: &str, to: &str) -> Result<u64> {
        self.rename_prefix_with_target_orphan(worldline, from, to, None)
    }

    /// Atomically rename a prefix while moving an existing exact target object to
    /// an internal orphan key in the same transaction. The FUSE layer uses this
    /// to preserve the POSIX open-unlinked-file object without exposing it in
    /// the namespace.
    pub fn rename_prefix_with_target_orphan(
        &self,
        worldline: &str,
        from: &str,
        to: &str,
        target_orphan: Option<&str>,
    ) -> Result<u64> {
        self.rename_prefix_object_qualified(worldline, from, to, target_orphan, &[])
    }

    /// Object-qualified prefix rename: compare-and-swap expectations
    /// re-checked inside the mutation guard. The caller typically binds the
    /// source directory object; a swapped source rejects with
    /// `Error::StaleObject` rather than moving a replacement tree.
    pub fn rename_prefix_object_qualified(
        &self,
        worldline: &str,
        from: &str,
        to: &str,
        target_orphan: Option<&str>,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let from = normalize_path(from)?;
        let to = normalize_path(to)?;
        if from == to {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }
        if to == from || to.starts_with(&format!("{from}/")) {
            return Err(Error::InvalidInput(
                "cannot rename a prefix into itself".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        Self::check_object_expectations(&state, expectations)?;
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let prefix = format!("{from}/");
        let mut moves: Vec<(String, String, FileMeta)> = world
            .files
            .iter()
            .filter(|(path, _)| path.as_str() == from || path.starts_with(&prefix))
            .map(|(path, meta)| {
                let suffix = path.strip_prefix(&from).expect("prefix checked");
                (path.clone(), format!("{to}{suffix}"), meta.clone())
            })
            .collect();
        if moves.is_empty() {
            return Err(Error::FileNotFound(from, worldline.into()));
        }
        moves.sort_by(|a, b| a.0.cmp(&b.0));

        let target_prefix = format!("{to}/");
        let target_has_descendants = world
            .files
            .iter()
            .any(|(path, _)| path.starts_with(&target_prefix));
        if target_has_descendants {
            return Err(Error::InvalidInput(
                "rename target directory is not empty".into(),
            ));
        }
        let preserved_target = match target_orphan {
            Some(orphan) => {
                let orphan = normalize_path(orphan)?;
                if world.files.contains_key(&orphan) {
                    return Err(Error::InvalidInput("orphan target already exists".into()));
                }
                world.files.get(&to).cloned().map(|meta| (orphan, meta))
            }
            None => None,
        };

        let tx = state.last_tx + 1;
        let mut upserts = Vec::with_capacity(moves.len() + usize::from(preserved_target.is_some()));
        let mut deletes = Vec::with_capacity(moves.len());
        if let Some((orphan, mut meta)) = preserved_target {
            meta.modified_tx = tx;
            upserts.push((orphan, meta));
        }
        for (old, new, mut meta) in moves {
            meta.modified_tx = tx;
            deletes.push(old);
            upserts.push((new, meta));
        }
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: deletes.clone(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_commit_parts(&mut state, worldline, &upserts, &deletes)?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Atomically rename one file while preserving immutable chunk references.
    /// An existing target file is replaced in the same journal transaction.
    pub fn rename_file(&self, worldline: &str, from: &str, to: &str) -> Result<u64> {
        self.rename_file_object_qualified(worldline, from, to, &[])
    }

    /// Object-qualified rename: compare-and-swap expectations re-checked
    /// inside the mutation guard. The caller typically binds the source
    /// object; a swapped source rejects with `Error::StaleObject` rather
    /// than moving a replacement object the caller never validated.
    pub fn rename_file_object_qualified(
        &self,
        worldline: &str,
        from: &str,
        to: &str,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let from = normalize_path(from)?;
        let to = normalize_path(to)?;
        if from == to {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }
        let _write_guard = self.mutation_guard()?;
        {
            let state = self.state.read().expect("state lock poisoned");
            Self::check_object_expectations(&state, expectations)?;
        }
        let mut state = self.state.write().expect("state lock poisoned");
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let meta = world
            .files
            .get(&from)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(from.clone(), worldline.into()))?;
        let tx = state.last_tx + 1;
        let mut moved = meta;
        moved.modified_tx = tx;
        let upserts = vec![(to, moved)];
        let deletes = vec![from];
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: deletes.clone(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_commit_parts(&mut state, worldline, &upserts, &deletes)?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Atomically exchange two existing file objects (`RENAME_EXCHANGE`).
    ///
    /// Both paths keep existing in the same journal transaction; each path
    /// afterwards names the other path's object. Hard links to either object
    /// observe the exchanged metadata through the normal propagation path.
    pub fn exchange_files(&self, worldline: &str, first: &str, second: &str) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let first = normalize_path(first)?;
        let second = normalize_path(second)?;
        if first == second {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let mut first_meta = world
            .files
            .get(&first)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(first.clone(), worldline.into()))?;
        let mut second_meta = world
            .files
            .get(&second)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(second.clone(), worldline.into()))?;
        if first_meta.object == second_meta.object {
            // Both paths already name the same object; swapping link names
            // changes nothing observable.
            return Ok(state.last_tx);
        }
        let tx = state.last_tx + 1;
        first_meta.modified_tx = tx;
        second_meta.modified_tx = tx;
        let upserts = vec![(first, second_meta), (second, first_meta)];
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: Vec::new(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_commit_parts(&mut state, worldline, &upserts, &[])?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Atomically exchange two namespace prefixes (`RENAME_EXCHANGE` for
    /// directories, and a general form of `exchange_files`).
    ///
    /// Every path equal to either prefix or beneath it swaps sides in one
    /// journal transaction. Neither prefix may be inside the other. Hard-link
    /// objects keep their identity; links outside the exchanged prefixes
    /// observe updated metadata through normal propagation.
    pub fn exchange_prefixes(&self, worldline: &str, first: &str, second: &str) -> Result<u64> {
        self.exchange_prefixes_object_qualified(worldline, first, second, &[])
    }

    /// Object-qualified prefix exchange: compare-and-swap expectations
    /// re-checked inside the mutation guard. The caller typically binds
    /// both endpoint objects; a swapped endpoint rejects with
    /// `Error::StaleObject` rather than exchanging a replacement tree.
    pub fn exchange_prefixes_object_qualified(
        &self,
        worldline: &str,
        first: &str,
        second: &str,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let first = normalize_path(first)?;
        let second = normalize_path(second)?;
        if first == second {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }
        if second.starts_with(&format!("{first}/")) || first.starts_with(&format!("{second}/")) {
            return Err(Error::InvalidInput(
                "cannot exchange a prefix with its descendant".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        Self::check_object_expectations(&state, expectations)?;
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let collect_moves = |from: &str, to: &str, world: &Worldline| {
            let prefix = format!("{from}/");
            world
                .files
                .iter()
                .filter(|(path, _)| path.as_str() == from || path.starts_with(&prefix))
                .map(|(path, meta)| {
                    let suffix = path.strip_prefix(from).expect("prefix checked");
                    (path.clone(), format!("{to}{suffix}"), meta.clone())
                })
                .collect::<Vec<_>>()
        };
        let mut moves = collect_moves(&first, &second, world);
        if moves.is_empty() {
            return Err(Error::FileNotFound(first.clone(), worldline.into()));
        }
        let second_moves = collect_moves(&second, &first, world);
        if second_moves.is_empty() {
            return Err(Error::FileNotFound(second.clone(), worldline.into()));
        }
        moves.extend(second_moves);
        moves.sort_by(|a, b| a.0.cmp(&b.0));

        let tx = state.last_tx + 1;
        let mut upserts = Vec::with_capacity(moves.len());
        for (_, new, meta) in &moves {
            let mut meta = meta.clone();
            meta.modified_tx = tx;
            upserts.push((new.clone(), meta));
        }
        // Paths that are both vacated and reoccupied by the swap are already
        // carried by their upsert; deleting them would remove the exchanged
        // entry (apply order is upserts, then deletes).
        let upsert_paths: HashSet<&str> = upserts.iter().map(|(path, _)| path.as_str()).collect();
        let deletes: Vec<String> = moves
            .into_iter()
            .map(|(old, _, _)| old)
            .filter(|old| !upsert_paths.contains(old.as_str()))
            .collect();
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: deletes.clone(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_commit_parts(&mut state, worldline, &upserts, &deletes)?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Resize one file with copy-on-write chunk semantics. Shrinking reuses whole
    /// prefix chunks and rewrites at most one boundary chunk. Growth appends
    /// deduplicated zero-filled chunks without materializing the whole file.
    pub fn truncate_file_with_options(
        &self,
        worldline: &str,
        path: &str,
        len: u64,
        options: WriteOptions,
    ) -> Result<u64> {
        self.truncate_file_object_qualified(worldline, path, len, options, None)
    }

    /// Object-qualified truncate: compare-and-swap on the object identity
    /// the caller validated, re-checked inside the mutation guard. Pass
    /// `None` for the unqualified behavior.
    pub fn truncate_file_object_qualified(
        &self,
        worldline: &str,
        path: &str,
        len: u64,
        options: WriteOptions,
        expected: Option<u64>,
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let path = normalize_path(path)?;
        let _write_guard = self.mutation_guard()?;
        let existing = {
            let state = self.state.read().expect("state lock poisoned");
            let world = state
                .worldlines
                .get(worldline)
                .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
            match world.files.get(&path).cloned() {
                Some(meta) => meta,
                None => {
                    // A vacated path with an expected identity is stale,
                    // not missing: the caller holds a handle to an object
                    // that used to exist there.
                    return Err(match expected {
                        Some(expected) => Error::StaleObject {
                            path: path.clone(),
                            expected,
                            actual: None,
                        },
                        None => Error::FileNotFound(path.clone(), worldline.into()),
                    });
                }
            }
        };
        if let Some(expected) = expected {
            if existing.object != expected {
                return Err(Error::StaleObject {
                    path: path.clone(),
                    expected,
                    actual: Some(existing.object),
                });
            }
        }
        if len == existing.size {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }

        let mut chunks = Vec::new();
        let mut touched_slabs = BTreeMap::new();
        let mut wal = WalCollector::new();
        let wal_enabled = self
            .journal
            .lock()
            .expect("journal lock poisoned")
            .is_journal2();
        if len < existing.size {
            let mut position = 0u64;
            for desc in &existing.chunks {
                let end = position + desc.len as u64;
                if end <= len {
                    chunks.push(desc.clone());
                } else if position < len {
                    let keep = len - position;
                    let bytes = self.read_chunk_part(desc, 0, keep)?;
                    chunks.push(self.ingest_stream_chunk(
                        &bytes,
                        options.durability,
                        &mut touched_slabs,
                        &mut wal,
                        wal_enabled,
                    )?);
                    break;
                } else {
                    break;
                }
                position = end;
            }
        } else {
            chunks = existing.chunks.clone();
            let mut remaining = len - existing.size;
            while remaining > 0 {
                let zero_len = remaining.min(CHUNK_SIZE as u64) as usize;
                let zeros = vec![0u8; zero_len];
                chunks.push(self.ingest_stream_chunk(
                    &zeros,
                    options.durability,
                    &mut touched_slabs,
                    &mut wal,
                    wal_enabled,
                )?);
                remaining -= zero_len as u64;
            }
        }

        // Slab fdatasyncs are deferred to the sync-group round covering
        // this commit's journal event: record the touched slabs after
        // their writes and before the journal append so the flusher's
        // length-then-dirty snapshot always observes a completed set.
        self.mark_slabs_dirty(touched_slabs.keys().copied());
        let files = vec![GroupFileDraft {
            path,
            size: len,
            chunks,
            attrs: BTreeMap::new(),
            provenance: Vec::new(),
        }];
        let drafts = vec![(worldline.to_string(), files, Vec::new())];
        let (tx, sync) = self.journal_commit_group(
            drafts,
            wal,
            options,
            std::time::Duration::ZERO,
            std::time::Duration::ZERO,
        )?;
        drop(_write_guard);
        self.join_commit_sync(sync)?;
        Ok(tx)
    }

    /// Copy one file's complete content onto another path without copying or
    /// re-chunking bytes. The destination receives its own object identity (or
    /// keeps an existing destination object's identity), so future copy-on-write
    /// updates do not alias the source even though immutable chunks are shared.
    /// Metadata belongs to the destination: an existing destination keeps its
    /// attrs/provenance; a new destination starts empty except for transaction
    /// metadata. This is the fast path for full-file copies.
    pub fn clone_file_content(
        &self,
        worldline: &str,
        source: &str,
        target: &str,
        durability: Durability,
    ) -> Result<u64> {
        self.clone_file_content_object_qualified(worldline, source, target, durability, &[])
    }

    /// Object-qualified clone: compare-and-swap expectations re-checked
    /// inside the mutation guard. Binding the source object ensures the
    /// bytes come from the object the caller validated; binding the target
    /// ensures the overwrite lands on the validated target rather than a
    /// replacement.
    pub fn clone_file_content_object_qualified(
        &self,
        worldline: &str,
        source: &str,
        target: &str,
        durability: Durability,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let source = normalize_path(source)?;
        let target = normalize_path(target)?;
        if source == target {
            return Err(Error::InvalidInput(
                "cannot clone a file onto itself".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        Self::check_object_expectations(&state, expectations)?;
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let source_meta = world
            .files
            .get(&source)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(source.clone(), worldline.into()))?;
        let existing_target = world.files.get(&target).cloned();
        let tx = state.last_tx + 1;
        let object = if let Some(existing) = &existing_target {
            existing.object
        } else {
            let object = state.next_object;
            state.next_object += 1;
            object
        };
        let meta = FileMeta {
            object,
            size: source_meta.size,
            chunks: source_meta.chunks,
            attrs: existing_target
                .as_ref()
                .map(|meta| meta.attrs.clone())
                .unwrap_or_default(),
            provenance: existing_target
                .as_ref()
                .map(|meta| meta.provenance.clone())
                .unwrap_or_default(),
            created_tx: existing_target
                .as_ref()
                .map(|meta| meta.created_tx)
                .unwrap_or(tx),
            modified_tx: tx,
        };
        let upserts = vec![(target, meta)];
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: upserts.clone(),
            deletes: Vec::new(),
        };
        self.append_journal_replicated(&mut state, &event, durability)?;
        apply_commit_parts(&mut state, worldline, &upserts, &[])?;
        state.last_tx = tx;
        Ok(tx)
    }

    /// Overwrite a byte range using copy-on-write chunks.
    ///
    /// Existing chunks outside the written range retain their content identity and
    /// placement. Only intersected existing chunks are reconstructed, while gaps and
    /// extensions are chunked incrementally. The input buffer itself is memory-resident;
    /// the surrounding file is not.
    pub fn write_range_with_options(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> Result<u64> {
        self.write_range_inner(
            worldline,
            path,
            offset,
            data,
            options,
            false,
            BTreeMap::new(),
            None,
        )
    }

    /// Object-qualified overwrite: compare-and-swap on the object identity
    /// the caller validated. The expectation is re-checked inside the
    /// mutation guard -- the same critical section as the commit -- so a
    /// concurrent unlink/recreate at `path` rejects with StaleObject rather
    /// than silently mutating the replacement object.
    pub fn write_range_object_qualified(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
        expected: u64,
    ) -> Result<u64> {
        self.write_range_inner(
            worldline,
            path,
            offset,
            data,
            options,
            false,
            BTreeMap::new(),
            Some(expected),
        )
    }

    /// Overwrite a byte range starting from an empty file in ONE durable
    /// commit: any existing content is discarded (truncate-to-zero
    /// semantics) and a missing file is created with `attrs` applied
    /// (attrs merge over any existing attrs, preserving unrelated ones).
    /// A gap before `offset` reads as zeros. Slab/WAL bytes are written
    /// before the journal commit exactly as in `write_range`, and the
    /// commit reuses the same `CommitBatch`/`CommitGroupV2` events — no
    /// new on-disk event type. Empty `data` is a no-op returning the
    /// last transaction, matching `write_range`; use `put`/truncate for
    /// an empty fresh file.
    pub fn write_range_fresh(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        data: &[u8],
        attrs: BTreeMap<String, String>,
    ) -> Result<u64> {
        self.write_range_inner(
            worldline,
            path,
            offset,
            data,
            WriteOptions::default(),
            true,
            attrs,
            None,
        )
    }

    /// Object-qualified variant of `write_range_fresh`: the caller-validated
    /// object identity is re-checked inside the mutation guard. A staged
    /// truncate+rewrite that loses the race to an unlink+recreate rejects
    /// with `Error::StaleObject` instead of discarding the replacement
    /// object's content.
    pub fn write_range_fresh_object_qualified(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        data: &[u8],
        attrs: BTreeMap<String, String>,
        expected: u64,
    ) -> Result<u64> {
        self.write_range_inner(
            worldline,
            path,
            offset,
            data,
            WriteOptions::default(),
            true,
            attrs,
            Some(expected),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn write_range_inner(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
        fresh: bool,
        attrs: BTreeMap<String, String>,
        expected: Option<u64>,
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let path = normalize_path(path)?;
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| Error::InvalidInput("write range overflows u64".into()))?;

        let _write_guard = self.mutation_guard()?;
        let existing = {
            let state = self.state.read().expect("state lock poisoned");
            let world = state
                .worldlines
                .get(worldline)
                .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
            world.files.get(&path).cloned()
        };
        // Compare-and-swap: the expectation was captured by the caller when
        // it validated the object, and it is re-checked here inside the
        // mutation guard -- the same critical section as the commit -- so a
        // concurrent unlink/recreate cannot slip between check and apply.
        if let Some(expected) = expected {
            let actual = existing.as_ref().map(|meta| meta.object);
            if actual != Some(expected) {
                return Err(Error::StaleObject {
                    path: path.clone(),
                    expected,
                    actual,
                });
            }
        }
        let old_size = if fresh {
            0
        } else {
            existing.as_ref().map(|meta| meta.size).unwrap_or(0)
        };
        if data.is_empty() {
            return Ok(self.state.read().expect("state lock poisoned").last_tx);
        }

        let mut chunks = Vec::new();
        let mut touched_slabs = BTreeMap::new();
        let mut wal = WalCollector::new();
        let wal_enabled = self
            .journal
            .lock()
            .expect("journal lock poisoned")
            .is_journal2();
        let existing_end = end.min(old_size);
        let mut logical_start = 0u64;
        // A fresh write discards any existing content (truncate-to-zero
        // or create semantics): no existing chunks carry over.
        let existing_chunks: &[ChunkDesc] = if fresh {
            &[]
        } else {
            existing
                .as_ref()
                .map(|meta| meta.chunks.as_slice())
                .unwrap_or(&[])
        };
        for desc in existing_chunks {
            let logical_end = logical_start + desc.len as u64;
            let overlaps_write = logical_end > offset && logical_start < existing_end;
            if overlaps_write {
                let mut replacement = self.read_chunk(desc)?;
                let overwrite_start = offset.max(logical_start);
                let overwrite_end = end.min(logical_end);
                let source_start = (overwrite_start - offset) as usize;
                let source_end = (overwrite_end - offset) as usize;
                let target_start = (overwrite_start - logical_start) as usize;
                let target_end = target_start + (source_end - source_start);
                replacement[target_start..target_end]
                    .copy_from_slice(&data[source_start..source_end]);
                chunks.push(self.ingest_stream_chunk(
                    &replacement,
                    options.durability,
                    &mut touched_slabs,
                    &mut wal,
                    wal_enabled,
                )?);
            } else {
                chunks.push(desc.clone());
            }
            logical_start = logical_end;
        }

        if end > old_size {
            if offset > old_size {
                let mut remaining_gap = offset - old_size;
                while remaining_gap > 0 {
                    let zero_len = remaining_gap.min(CHUNK_SIZE as u64) as usize;
                    let zeros = vec![0u8; zero_len];
                    chunks.push(self.ingest_stream_chunk(
                        &zeros,
                        options.durability,
                        &mut touched_slabs,
                        &mut wal,
                        wal_enabled,
                    )?);
                    remaining_gap -= zero_len as u64;
                }
            }
            let tail_source_start = if offset >= old_size {
                0usize
            } else {
                (old_size - offset) as usize
            };
            let tail = &data[tail_source_start..];
            if !tail.is_empty() {
                let mut chunker = StreamingChunker::new();
                for chunk in chunker.push(tail) {
                    chunks.push(self.ingest_stream_chunk(
                        &chunk,
                        options.durability,
                        &mut touched_slabs,
                        &mut wal,
                        wal_enabled,
                    )?);
                }
                if let Some(chunk) = chunker.finish() {
                    chunks.push(self.ingest_stream_chunk(
                        &chunk,
                        options.durability,
                        &mut touched_slabs,
                        &mut wal,
                        wal_enabled,
                    )?);
                }
            }
        }

        // Slab fdatasyncs are deferred to the sync-group round covering
        // this commit's journal event: record the touched slabs after
        // their writes and before the journal append so the flusher's
        // length-then-dirty snapshot always observes a completed set.
        self.mark_slabs_dirty(touched_slabs.keys().copied());

        let files = vec![GroupFileDraft {
            path,
            size: end.max(old_size),
            chunks,
            attrs,
            provenance: Vec::new(),
        }];
        let drafts = vec![(worldline.to_string(), files, Vec::new())];
        let (tx, sync) = self.journal_commit_group(
            drafts,
            wal,
            options,
            std::time::Duration::ZERO,
            std::time::Duration::ZERO,
        )?;
        drop(_write_guard);
        self.join_commit_sync(sync)?;
        Ok(tx)
    }

    pub fn write_range(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<u64> {
        self.write_range_with_options(worldline, path, offset, data, WriteOptions::default())
    }

    pub fn put(&self, worldline: &str, path: &str, data: Vec<u8>) -> Result<u64> {
        self.put_batch(worldline, vec![WriteFile::new(path, data)])
    }

    pub fn put_batch(&self, worldline: &str, writes: Vec<WriteFile>) -> Result<u64> {
        self.put_batch_with_options(worldline, writes, WriteOptions::default())
    }

    pub fn put_batch_with_options(
        &self,
        worldline: &str,
        writes: Vec<WriteFile>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.commit_batch_with_options(worldline, writes, Vec::new(), options)
    }

    /// Atomically apply upserts and deletes to one worldline in a single journal transaction.
    pub fn commit_batch(
        &self,
        worldline: &str,
        writes: Vec<WriteFile>,
        deletes: Vec<String>,
    ) -> Result<u64> {
        self.commit_batch_with_options(worldline, writes, deletes, WriteOptions::default())
    }

    /// Atomically apply upserts and deletes with explicit durability.
    pub fn commit_batch_with_options(
        &self,
        worldline: &str,
        writes: Vec<WriteFile>,
        deletes: Vec<String>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.commit_group_with_options(
            vec![WorldlineBatch::new(worldline, writes, deletes)],
            options,
        )
    }

    /// Atomically apply writes and deletes across multiple worldlines in one journal transaction.
    pub fn commit_group(&self, batches: Vec<WorldlineBatch>) -> Result<u64> {
        self.commit_group_with_options(batches, WriteOptions::default())
    }

    /// Atomically apply a multi-worldline commit with explicit durability.
    ///
    /// All namespace validation happens before the journal commit. A multi-worldline
    /// group is represented by one immutable `CommitGroup` event, so replay either
    /// observes every worldline in the group or none of them.
    pub fn commit_group_with_options(
        &self,
        batches: Vec<WorldlineBatch>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.commit_group_checked(batches, options, false, &[])
    }

    /// Atomically apply a multi-worldline commit with explicit durability
    /// and compare-and-swap object expectations. Every expectation is
    /// re-checked inside the mutation critical section; the first mismatch
    /// rejects the whole group with `Error::StaleObject` and nothing is
    /// journaled.
    pub fn commit_group_object_qualified(
        &self,
        batches: Vec<WorldlineBatch>,
        options: WriteOptions,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.commit_group_checked(batches, options, false, expectations)
    }

    /// Create one entry without overwriting an existing object. A directory
    /// marker can materialize a prefix that already has children.
    pub fn create_entry(&self, worldline: &str, write: WriteFile) -> Result<u64> {
        self.commit_group_checked(
            vec![WorldlineBatch::new(worldline, vec![write], Vec::new())],
            WriteOptions::default(),
            true,
            &[],
        )
    }

    /// Validate caller-supplied object expectations against current state.
    /// Must be called inside the mutation guard so the check is atomic with
    /// the commit: a matching expectation proves the object the caller
    /// validated is still the object at that path.
    fn check_object_expectations(
        state: &State,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<()> {
        for expectation in expectations {
            let world = state
                .worldlines
                .get(&expectation.worldline)
                .ok_or_else(|| Error::WorldlineNotFound(expectation.worldline.clone()))?;
            let path = normalize_path(&expectation.path)?;
            let actual = world.files.get(&path).map(|meta| meta.object);
            if actual != Some(expectation.object) {
                return Err(Error::StaleObject {
                    path,
                    expected: expectation.object,
                    actual,
                });
            }
        }
        Ok(())
    }

    fn commit_group_checked(
        &self,
        batches: Vec<WorldlineBatch>,
        options: WriteOptions,
        create_only: bool,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        if batches.is_empty() {
            return Err(Error::EmptyBatch);
        }

        let prepare_start = Instant::now();
        let cpu_timing = crate::slab::encode_timing_enabled();
        let cpu_t0 = cpu_if(cpu_timing);
        let mut seen_worldlines = BTreeSet::new();
        let mut prepared_batches = Vec::with_capacity(batches.len());

        for batch in batches {
            let WorldlineBatch {
                worldline,
                writes,
                deletes,
            } = batch;
            validate_worldline_name(&worldline)?;
            if !seen_worldlines.insert(worldline.clone()) {
                return Err(Error::InvalidName(format!(
                    "duplicate worldline `{worldline}` in commit group"
                )));
            }
            if writes.is_empty() && deletes.is_empty() {
                return Err(Error::EmptyBatch);
            }

            let mut seen_paths = BTreeSet::new();
            let mut normalized = Vec::with_capacity(writes.len());
            for mut write in writes {
                write.path = normalize_path(&write.path)?;
                if !seen_paths.insert(write.path.clone()) {
                    return Err(Error::DuplicatePath(write.path));
                }
                normalized.push(write);
            }

            let mut normalized_deletes = Vec::with_capacity(deletes.len());
            let mut seen_deletes = BTreeSet::new();
            for path in deletes {
                let path = normalize_path(&path)?;
                if seen_paths.contains(&path) {
                    return Err(Error::ConflictingBatchPath(path));
                }
                if !seen_deletes.insert(path.clone()) {
                    return Err(Error::DuplicatePath(path));
                }
                normalized_deletes.push(path);
            }

            let prepared = prepare_files(normalized);
            prepared_batches.push((worldline, prepared, normalized_deletes));
        }
        let prepare_elapsed = prepare_start.elapsed();
        let prepare_cpu = cpu_if(cpu_timing);

        let _write_guard = self.mutation_guard()?;
        {
            let state = self.state.read().expect("state lock poisoned");
            // Expectations validate before the per-path lookups below:
            // an expected path another writer vacated must surface
            // StaleObject with `actual: None` — the object-expectation
            // contract for a removed object — rather than FileNotFound,
            // which would tell the handle-holder the wrong story.
            Self::check_object_expectations(&state, expectations)?;
            for (worldline, prepared, deletes) in &prepared_batches {
                let world = state
                    .worldlines
                    .get(worldline)
                    .ok_or_else(|| Error::WorldlineNotFound(worldline.clone()))?;
                if create_only {
                    for file in prepared {
                        let directory = file
                            .attrs
                            .get("banyan.posix.type")
                            .or_else(|| file.attrs.get("agentfs.posix.type"))
                            .is_some_and(|v| v == "dir");
                        let prefix = format!("{}/", file.path);
                        if world.files.contains_key(&file.path)
                            || (!directory
                                && world
                                    .files
                                    .get_next(&prefix)
                                    .is_some_and(|(key, _)| key.starts_with(&prefix)))
                        {
                            return Err(Error::InvalidInput(format!(
                                "target already exists: {}",
                                file.path
                            )));
                        }
                    }
                }
                for path in deletes {
                    if !world.files.contains_key(path) {
                        return Err(Error::FileNotFound(path.clone(), worldline.clone()));
                    }
                }
            }
        }

        let append_start = Instant::now();
        let cpu_append0 = cpu_if(cpu_timing);
        let all_prepared: Vec<&crate::chunker::PreparedFile> = prepared_batches
            .iter()
            .flat_map(|(_, prepared, _)| prepared.iter())
            .collect();
        let wal = self.append_missing_chunks(&all_prepared, true)?;
        let append_elapsed = append_start.elapsed();

        let drafts = prepared_batches
            .into_iter()
            .map(|(worldline, prepared, deletes)| {
                (
                    worldline,
                    prepared
                        .into_iter()
                        .map(|file| GroupFileDraft {
                            path: file.path,
                            size: file.size,
                            attrs: file.attrs,
                            provenance: file.provenance,
                            chunks: file
                                .chunks
                                .iter()
                                .map(|chunk| ChunkDesc {
                                    hash: chunk.hash,
                                    len: chunk.len,
                                })
                                .collect(),
                        })
                        .collect::<Vec<_>>(),
                    deletes,
                )
            })
            .collect::<Vec<_>>();
        let cpu_append_end = cpu_if(cpu_timing);
        if cpu_timing {
            eprintln!(
                "banyan cpu detail: prepare={:.1}ms append={:.1}ms",
                (prepare_cpu - cpu_t0) * 1000.0,
                (cpu_append_end - cpu_append0) * 1000.0,
            );
        }
        let (tx, sync) =
            self.journal_commit_group(drafts, wal, options, prepare_elapsed, append_elapsed)?;
        // Durability rendezvous runs after the write lock is released so
        // concurrent commits pile into the same sync-group round.
        drop(_write_guard);
        self.join_commit_sync(sync)?;
        Ok(tx)
    }

    /// Journal one validated multi-worldline group whose slab bytes are
    /// written and recorded dirty. The caller must hold the write lock and
    /// must have validated namespace deletes. The returned `CommitSync`
    /// completes the commit's durability once joined; the in-memory state
    /// is already applied (inside the serialized section, preserving the
    /// transaction order), so a failed join means the journal frame exists
    /// but its durability is unproven — the same ambiguity a power cut
    /// leaves, which reopen recovery resolves.
    fn journal_commit_group(
        &self,
        prepared_batches: Vec<(String, Vec<GroupFileDraft>, Vec<String>)>,
        wal: WalCollector,
        options: WriteOptions,
        prepare_elapsed: std::time::Duration,
        append_elapsed: std::time::Duration,
    ) -> Result<(u64, CommitSync)> {
        let timing = std::env::var_os("BANYAN_TIMING").is_some();
        // Bound WAL memory on long-lived writers: once enough payloads have
        // accumulated, drain them to slabs before appending this commit. The
        // drain is a bulk slab fdatasync + one marker sync, amortized over
        // many commits, and runs under the same write lock as the commit.
        if self
            .pending_payloads
            .read()
            .expect("pending lock poisoned")
            .len()
            >= WAL_BACKFILL_HIGH_WATER
        {
            let mut journal = self.journal.lock().expect("journal lock poisoned");
            self.wal_backfill_locked(u64::MAX, &mut journal)?;
        }
        let metadata_start = Instant::now();
        let mut state = self.state.write().expect("state lock poisoned");
        let tx = state.last_tx + 1;
        let mut next_object = state.next_object;
        let mut commit_batches = Vec::with_capacity(prepared_batches.len());

        for (worldline, prepared, deletes) in prepared_batches {
            let current_files = state
                .worldlines
                .get(&worldline)
                .expect("validated before append")
                .files
                .clone();
            let mut upserts = Vec::with_capacity(prepared.len());

            for file in prepared {
                let existing = current_files.get(&file.path).cloned();
                let object = if let Some(existing) = &existing {
                    existing.object
                } else {
                    let object = next_object;
                    next_object += 1;
                    object
                };
                let mut attrs = existing
                    .as_ref()
                    .map(|meta| meta.attrs.clone())
                    .unwrap_or_default();
                attrs.extend(file.attrs);
                let provenance = if file.provenance.is_empty() {
                    existing
                        .as_ref()
                        .map(|meta| meta.provenance.clone())
                        .unwrap_or_default()
                } else {
                    file.provenance
                };
                let meta = FileMeta {
                    object,
                    size: file.size,
                    chunks: file
                        .chunks
                        .iter()
                        .map(|chunk| ChunkDesc {
                            hash: chunk.hash,
                            len: chunk.len,
                        })
                        .collect(),
                    attrs,
                    provenance,
                    created_tx: existing.as_ref().map(|meta| meta.created_tx).unwrap_or(tx),
                    modified_tx: tx,
                };
                upserts.push((file.path, meta));
            }
            commit_batches.push(CommitBatchData {
                worldline,
                upserts,
                deletes,
            });
        }

        // The WAL form carries inline payloads; when nothing was routed to
        // the journal (empty collector, or a streaming commit) keep the
        // historical event shapes so v1 readers see byte-identical events.
        let payloads = wal.into_vec();
        let mut event = if !payloads.is_empty() {
            Event::CommitGroupV2 {
                tx,
                batches: commit_batches,
                payloads,
            }
        } else if commit_batches.len() == 1 {
            let batch = commit_batches.pop().expect("one batch");
            Event::CommitBatch {
                tx,
                worldline: batch.worldline,
                upserts: batch.upserts,
                deletes: batch.deletes,
            }
        } else {
            Event::CommitGroup {
                tx,
                batches: commit_batches,
            }
        };
        let metadata_elapsed = metadata_start.elapsed();
        let journal_start = Instant::now();
        let sync =
            self.append_journal_replicated_deferred(&mut state, &event, options.durability)?;
        // In the common non-replicated path the payload vectors still belong
        // to the local event. Move them into the pending-payload index rather
        // than cloning every journal-carried chunk a second time. Applying the
        // event only reads namespace metadata, so emptying the payload list is
        // safe here; the journal frame has already been written byte-for-byte.
        let record_start = Instant::now();
        self.record_pending_payloads_owned(&mut event);
        let record_elapsed = record_start.elapsed();
        let journal_elapsed = journal_start.elapsed();

        let apply_start = Instant::now();
        match event {
            Event::CommitBatch {
                worldline,
                upserts,
                deletes,
                ..
            } => apply_commit_parts_owned(&mut state, &worldline, upserts, deletes)?,
            Event::CommitGroup { batches, .. } | Event::CommitGroupV2 { batches, .. } => {
                for batch in batches {
                    apply_commit_parts_owned(
                        &mut state,
                        &batch.worldline,
                        batch.upserts,
                        batch.deletes,
                    )?;
                }
            }
            Event::Backfill { .. } => unreachable!("commit group never creates backfill markers"),
            Event::Fork { .. }
            | Event::DagExecution { .. }
            | Event::RevokeCapability { .. }
            | Event::MergeCommit { .. } => {
                unreachable!("commit group never creates non-commit events")
            }
        }
        let apply_elapsed = apply_start.elapsed();
        state.last_tx = tx;
        state.next_object = next_object;
        if timing {
            eprintln!(
                "banyan timing: prepare={prepare_elapsed:?} append={append_elapsed:?} metadata={metadata_elapsed:?} journal={journal_elapsed:?} record={record_elapsed:?} apply={apply_elapsed:?}"
            );
        }
        Ok((tx, sync))
    }

    /// Atomically apply a multi-worldline commit whose file contents are
    /// streamed through CDC ingestion.
    ///
    /// Semantics match `commit_group_with_options` (one `CommitGroup` journal
    /// event: replay observes every worldline or none), but readers are
    /// consumed sequentially under the write lock and file contents are never
    /// materialized whole in memory.
    pub fn commit_streaming_group_with_options(
        &self,
        batches: Vec<StreamingWorldlineBatch<'_>>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.commit_streaming_group_object_qualified(batches, options, &[])
    }

    /// Streaming group commit with compare-and-swap object expectations,
    /// re-checked inside the mutation critical section. The first mismatch
    /// rejects the whole group with `Error::StaleObject`; nothing is
    /// journaled.
    pub fn commit_streaming_group_object_qualified(
        &self,
        batches: Vec<StreamingWorldlineBatch<'_>>,
        options: WriteOptions,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.ensure_writable()?;
        if batches.is_empty() {
            return Err(Error::EmptyBatch);
        }

        // Normalize and validate every batch before touching storage.
        let mut seen_worldlines = BTreeSet::new();
        let mut normalized: Vec<(String, Vec<StreamingWrite<'_>>, Vec<String>)> =
            Vec::with_capacity(batches.len());
        for batch in batches {
            let StreamingWorldlineBatch {
                worldline,
                mut writes,
                deletes,
            } = batch;
            validate_worldline_name(&worldline)?;
            if !seen_worldlines.insert(worldline.clone()) {
                return Err(Error::InvalidName(format!(
                    "duplicate worldline `{worldline}` in commit group"
                )));
            }
            if writes.is_empty() && deletes.is_empty() {
                return Err(Error::EmptyBatch);
            }
            let mut seen_paths = BTreeSet::new();
            for write in &mut writes {
                write.path = normalize_path(&write.path)?;
                if !seen_paths.insert(write.path.clone()) {
                    return Err(Error::DuplicatePath(write.path.clone()));
                }
            }
            let mut normalized_deletes = Vec::with_capacity(deletes.len());
            let mut seen_deletes = BTreeSet::new();
            for path in deletes {
                let path = normalize_path(&path)?;
                if seen_paths.contains(&path) {
                    return Err(Error::ConflictingBatchPath(path));
                }
                if !seen_deletes.insert(path.clone()) {
                    return Err(Error::DuplicatePath(path));
                }
                normalized_deletes.push(path);
            }
            normalized.push((worldline, writes, normalized_deletes));
        }

        let _write_guard = self.mutation_guard()?;
        {
            let state = self.state.read().expect("state lock poisoned");
            // Expectations validate before the per-path lookups below:
            // an expected path another writer vacated must surface
            // StaleObject with `actual: None` — the object-expectation
            // contract for a removed object — rather than FileNotFound,
            // which would tell the handle-holder the wrong story.
            Self::check_object_expectations(&state, expectations)?;
            for (worldline, _, deletes) in &normalized {
                let world = state
                    .worldlines
                    .get(worldline)
                    .ok_or_else(|| Error::WorldlineNotFound(worldline.clone()))?;
                for path in deletes {
                    if !world.files.contains_key(path) {
                        return Err(Error::FileNotFound(path.clone(), worldline.clone()));
                    }
                }
            }
        }

        let ingest_start = Instant::now();
        let mut touched_slabs = BTreeMap::new();
        let mut wal = WalCollector::new();
        let wal_enabled = self
            .journal
            .lock()
            .expect("journal lock poisoned")
            .is_journal2();
        let mut drafts = Vec::with_capacity(normalized.len());
        for (worldline, writes, deletes) in normalized {
            let mut files = Vec::with_capacity(writes.len());
            for write in writes {
                let (size, chunks) = self.ingest_reader(
                    write.reader,
                    options.durability,
                    &mut touched_slabs,
                    &mut wal,
                    wal_enabled,
                )?;
                files.push(GroupFileDraft {
                    path: write.path,
                    size,
                    chunks,
                    attrs: write.attrs,
                    provenance: write.provenance,
                });
            }
            drafts.push((worldline, files, deletes));
        }
        volume_fault("commit-slab-written");
        // Slab fdatasyncs are deferred to the sync-group round covering
        // this commit's journal event: record the touched slabs after
        // their writes and before the journal append so the flusher's
        // length-then-dirty snapshot always observes a completed set.
        self.mark_slabs_dirty(touched_slabs.keys().copied());
        volume_fault("commit-slab-synced");
        let ingest_elapsed = ingest_start.elapsed();
        let (tx, sync) = self.journal_commit_group(
            drafts,
            wal,
            options,
            std::time::Duration::ZERO,
            ingest_elapsed,
        )?;
        // Durability rendezvous runs after the write lock is released so
        // concurrent commits pile into the same sync-group round.
        drop(_write_guard);
        self.join_commit_sync(sync)?;
        Ok(tx)
    }

    pub fn delete_batch(&self, worldline: &str, paths: &[String]) -> Result<u64> {
        self.delete_batch_with_options(worldline, paths, WriteOptions::default())
    }

    pub fn delete_batch_with_options(
        &self,
        worldline: &str,
        paths: &[String],
        options: WriteOptions,
    ) -> Result<u64> {
        self.commit_batch_with_options(worldline, Vec::new(), paths.to_vec(), options)
    }

    /// Object-qualified delete batch: compare-and-swap expectations
    /// re-checked inside the mutation critical section. Binding each deleted
    /// path's object ensures an unlink removes the object the caller
    /// validated; if a concurrent recreate swapped it, the delete rejects
    /// with `Error::StaleObject` instead of removing the wrong object.
    pub fn delete_batch_object_qualified(
        &self,
        worldline: &str,
        paths: &[String],
        options: WriteOptions,
        expectations: &[crate::types::ObjectExpectation],
    ) -> Result<u64> {
        self.commit_group_object_qualified(
            vec![WorldlineBatch::new(worldline, Vec::new(), paths.to_vec())],
            options,
            expectations,
        )
    }

    pub fn set_attr(
        &self,
        worldline: &str,
        path: &str,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(worldline)?;
        let path = normalize_path(path)?;
        let key = key.into();
        if key.is_empty() {
            return Err(Error::InvalidName(key));
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let mut meta = world
            .files
            .get(&path)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(path.clone(), worldline.into()))?;
        let tx = state.last_tx + 1;
        meta.attrs.insert(key, value.into());
        meta.modified_tx = tx;
        let mut files = world.files.clone();
        files.insert(path.clone(), meta.clone());
        let event = Event::CommitBatch {
            tx,
            worldline: worldline.into(),
            upserts: vec![(path, meta)],
            deletes: Vec::new(),
        };
        self.append_journal_replicated(&mut state, &event, WriteOptions::default().durability)?;
        let world = state
            .worldlines
            .get_mut(worldline)
            .expect("existence checked");
        world.files = files;
        world.generation += 1;
        state.last_tx = tx;
        Ok(tx)
    }

    pub fn fork(&self, source: &str, target: &str) -> Result<u64> {
        self.ensure_writable()?;
        validate_worldline_name(source)?;
        validate_worldline_name(target)?;
        if source == target {
            return Err(Error::InvalidName(target.into()));
        }
        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        if !state.worldlines.contains_key(source) {
            return Err(Error::WorldlineNotFound(source.into()));
        }
        if state.worldlines.contains_key(target) {
            return Err(Error::WorldlineExists(target.into()));
        }
        let tx = state.last_tx + 1;
        let event = Event::Fork {
            tx,
            source: source.into(),
            target: target.into(),
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;

        let source_world = state
            .worldlines
            .get(source)
            .expect("existence checked")
            .clone();
        let files = source_world.files.clone();
        state.worldlines.insert(
            target.into(),
            Worldline {
                files: files.clone(),
                object_refs: source_world.object_refs.clone(),
                base: files,
                forked_from: Some(ForkPoint {
                    source: source.into(),
                    tx,
                }),
                generation: 0,
                merge_bases: im::OrdMap::new(),
            },
        );
        state.last_tx = tx;
        Ok(tx)
    }

    /// Best common-ancestor snapshot of two worldlines from the journal
    /// parent graph (fork/merge edges). Transaction ids are a global
    /// logical clock respecting ancestry order, so the highest-tx common
    /// node is a best common ancestor. Returns `None` when the histories
    /// share no ancestor (callers fall back to fork/merge snapshots).
    /// Ancestry index for the journal as of `head_tx`, reusing the cached
    /// index when the head has not moved. Callers pass the head tx from
    /// state they already hold locked (merge holds the state write lock).
    fn ancestry_index(&self, head_tx: u64) -> Result<Arc<AncestryIndex>> {
        {
            let cache = self.ancestry_cache.lock().expect("ancestry cache poisoned");
            if let Some((cached_tx, index)) = cache.as_ref() {
                if *cached_tx == head_tx {
                    return Ok(index.clone());
                }
            }
        }
        let index = Arc::new(build_ancestry(&self.root)?);
        *self.ancestry_cache.lock().expect("ancestry cache poisoned") =
            Some((head_tx, index.clone()));
        Ok(index)
    }

    fn merge_base_snapshot(
        &self,
        source: &str,
        target: &str,
        head_tx: u64,
    ) -> Result<Option<OrdMap<String, FileMeta>>> {
        let index = self.ancestry_index(head_tx)?;
        let tip_now = |worldline: &str| {
            index
                .tips
                .get(worldline)
                .and_then(|tips| tips.last())
                .copied()
                .unwrap_or(0)
        };
        let from_source = ancestry_reachable(&index, (source.to_string(), tip_now(source)));
        let from_target = ancestry_reachable(&index, (target.to_string(), tip_now(target)));
        let Some((ancestor_worldline, ancestor_tx)) = from_source
            .intersection(&from_target)
            .max_by_key(|(_, tx)| *tx)
            .cloned()
        else {
            return Ok(None);
        };
        if ancestor_tx == 0 {
            return Ok(Some(OrdMap::new()));
        }
        // Ancestors at/below the prune watermark cannot be reconstructed;
        // fall back to per-pair snapshots in the caller.
        if ancestor_tx < prune_watermark(&self.root).unwrap_or(0) {
            return Ok(None);
        }
        let state = match state_at_tx(&self.root, ancestor_tx) {
            Ok(state) => state,
            Err(_) => return Ok(None),
        };
        Ok(state
            .worldlines
            .get(&ancestor_worldline)
            .map(|world| world.files.clone()))
    }

    pub fn merge(
        &self,
        source: &str,
        target: &str,
        preference: MergePreference,
    ) -> Result<MergeReport> {
        self.ensure_writable()?;
        validate_worldline_name(source)?;
        validate_worldline_name(target)?;
        if source == target {
            return Err(Error::InvalidName(source.into()));
        }

        let _write_guard = self.mutation_guard()?;
        let mut state = self.state.write().expect("state lock poisoned");
        let source_world = state
            .worldlines
            .get(source)
            .ok_or_else(|| Error::WorldlineNotFound(source.into()))?
            .clone();
        let target_world = state
            .worldlines
            .get(target)
            .ok_or_else(|| Error::WorldlineNotFound(target.into()))?
            .clone();

        // Common ancestor: best node in the journal parent graph when the
        // histories share one; otherwise the source snapshot recorded at
        // the last merge into this target, or the fork snapshot.
        let dag_base = self.merge_base_snapshot(source, target, state.last_tx)?;
        let base_map = dag_base.as_ref().unwrap_or_else(|| {
            source_world
                .merge_bases
                .get(target)
                .unwrap_or(&source_world.base)
        });
        let mut keys = BTreeSet::new();
        for key in source_world.files.iter().map(|(key, _)| key.clone()) {
            keys.insert(key);
        }
        for key in target_world.files.iter().map(|(key, _)| key.clone()) {
            keys.insert(key);
        }
        for key in base_map.iter().map(|(key, _)| key.clone()) {
            keys.insert(key);
        }

        let mut conflicts = Vec::new();
        let mut upserts: Vec<(String, FileMeta)> = Vec::new();
        let mut deletes = Vec::new();
        let tx = state.last_tx + 1;

        for path in keys {
            let base = base_map.get(&path);
            let src = source_world.files.get(&path);
            let dst = target_world.files.get(&path);

            if same_entry(src, dst) {
                continue;
            }
            if same_entry(base, src) {
                // Only the target changed; keep it.
                continue;
            }
            if same_entry(base, dst) {
                // Only the source changed; apply it.
                if let Some(meta) = src {
                    upserts.push((path.clone(), meta.clone()));
                } else {
                    deletes.push(path.clone());
                }
                continue;
            }

            let mut resolved_bytes: Option<Vec<u8>> = None;
            if matches!(preference, MergePreference::Text | MergePreference::Json) {
                if let (Some(base), Some(src), Some(dst)) = (base, src, dst) {
                    const MAX_STRUCTURED_MERGE_BYTES: u64 = 16 * 1024 * 1024;
                    if base.size <= MAX_STRUCTURED_MERGE_BYTES
                        && src.size <= MAX_STRUCTURED_MERGE_BYTES
                        && dst.size <= MAX_STRUCTURED_MERGE_BYTES
                    {
                        let base_bytes = self.read_file_meta(base)?;
                        let source_bytes = self.read_file_meta(src)?;
                        let target_bytes = self.read_file_meta(dst)?;
                        resolved_bytes = if preference == MergePreference::Text {
                            diffy::merge_bytes(&base_bytes, &target_bytes, &source_bytes).ok()
                        } else {
                            merge_json_bytes(&base_bytes, &target_bytes, &source_bytes)
                        };
                    }
                }
            }

            if let Some(merged) = resolved_bytes {
                let dst = dst.expect("structured merge requires a target entry");
                let prepared = prepare_files(vec![WriteFile::new(path.clone(), merged)]);
                // MergeCommit has no inline-payload form: keep these chunks
                // slab-first so the merge event alone remains replayable.
                let prepared_refs: Vec<&crate::chunker::PreparedFile> = prepared.iter().collect();
                self.append_missing_chunks(&prepared_refs, false)?;
                let prepared = prepared.into_iter().next().expect("one merge file");
                let mut meta = dst.clone();
                meta.size = prepared.size;
                meta.chunks = prepared
                    .chunks
                    .iter()
                    .map(|chunk| ChunkDesc {
                        hash: chunk.hash,
                        len: chunk.len,
                    })
                    .collect();
                meta.provenance.push(crate::types::Provenance {
                    kind: "banyan.merge".into(),
                    reference: format!("{source}->{target}"),
                });
                meta.modified_tx = tx;
                upserts.push((path.clone(), meta));
            } else {
                conflicts.push(path.clone());
                match preference {
                    MergePreference::Strict | MergePreference::Text | MergePreference::Json => {}
                    MergePreference::Source => {
                        if let Some(meta) = src {
                            upserts.push((path.clone(), meta.clone()));
                        } else {
                            deletes.push(path.clone());
                        }
                    }
                    MergePreference::Target => {}
                }
            }
        }

        if preference == MergePreference::Strict && !conflicts.is_empty() {
            return Ok(MergeReport {
                tx: None,
                conflicts,
                upserts: 0,
                deletes: 0,
            });
        }
        if upserts.is_empty() && deletes.is_empty() {
            return Ok(MergeReport {
                tx: None,
                conflicts,
                upserts: 0,
                deletes: 0,
            });
        }

        let upsert_count = upserts.len();
        let delete_count = deletes.len();
        let event = Event::MergeCommit {
            tx,
            source: source.into(),
            target: target.into(),
            upserts,
            deletes,
        };
        self.append_journal_replicated(&mut state, &event, Durability::DataAndJournal)?;
        apply_event(&mut state, &event)?;

        Ok(MergeReport {
            tx: Some(tx),
            conflicts,
            upserts: upsert_count,
            deletes: delete_count,
        })
    }

    pub fn get(&self, worldline: &str, path: &str) -> Result<Vec<u8>> {
        let snap = self.read_snap.load();
        let meta = Self::borrow_meta(&snap, worldline, path)?;
        self.read_file_meta_snap(&snap, meta)
    }

    pub fn read_range(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        let snap = self.read_snap.load();
        let meta = Self::borrow_meta(&snap, worldline, path)?;
        let end = offset.saturating_add(len);
        if offset > meta.size || len > meta.size - offset {
            return Err(Error::RangeOutOfBounds {
                offset,
                end,
                len: meta.size,
            });
        }
        if len == 0 {
            return Ok(Vec::new());
        }

        let mut out = Vec::new();
        let mut chunk_start = 0u64;
        for desc in &meta.chunks {
            let chunk_end = chunk_start + desc.len as u64;
            if chunk_end > offset && chunk_start < end {
                let overlap_start = offset.max(chunk_start);
                let overlap_end = end.min(chunk_end);
                let within_start = overlap_start - chunk_start;
                let read_len = overlap_end - overlap_start;
                if read_len == len {
                    return self.read_chunk_part_snap(&snap, desc, within_start, read_len);
                }
                if out.is_empty() {
                    out.reserve_exact(len as usize);
                }
                out.extend_from_slice(&self.read_chunk_part_snap(
                    &snap,
                    desc,
                    within_start,
                    read_len,
                )?);
            }
            chunk_start = chunk_end;
            if chunk_start >= end {
                break;
            }
        }
        Ok(out)
    }

    /// Read a byte range with object-identity validation atomic against
    /// the snapshot: the meta lookup and object comparison observe one
    /// consistent state, so a matching object proves these bytes belong to
    /// the object the caller pinned — a path swapped to a different object
    /// surfaces `Error::StaleObject` instead of silently reading
    /// replacement bytes. Handle-based copy loops use this per chunk: the
    /// copy either reads every chunk of the original object or fails,
    /// never a torn mix of two objects.
    pub fn read_range_object_qualified(
        &self,
        worldline: &str,
        path: &str,
        offset: u64,
        len: u64,
        expected: u64,
    ) -> Result<Vec<u8>> {
        let snap = self.read_snap.load();
        let meta = match Self::borrow_meta(&snap, worldline, path) {
            Ok(meta) => meta,
            // A vacated path is stale, not missing, for a pinned read:
            // the caller holds a handle to an object that used to exist
            // there, and ENOENT would tell it the wrong story.
            Err(Error::FileNotFound(..)) => {
                return Err(Error::StaleObject {
                    path: normalize_path(path)?,
                    expected,
                    actual: None,
                });
            }
            Err(error) => return Err(error),
        };
        if meta.object != expected {
            return Err(Error::StaleObject {
                path: normalize_path(path)?,
                expected,
                actual: Some(meta.object),
            });
        }
        let end = offset.saturating_add(len);
        if offset > meta.size || len > meta.size - offset {
            return Err(Error::RangeOutOfBounds {
                offset,
                end,
                len: meta.size,
            });
        }
        if len == 0 {
            return Ok(Vec::new());
        }

        // Read against the same snapshot the object comparison observed:
        // the validation and every chunk read form one atomic observation,
        // so replacement bytes can never be returned for the pinned object.
        let mut out = Vec::new();
        let mut chunk_start = 0u64;
        for desc in &meta.chunks {
            let chunk_end = chunk_start + desc.len as u64;
            if chunk_end > offset && chunk_start < end {
                let overlap_start = offset.max(chunk_start);
                let overlap_end = end.min(chunk_end);
                let within_start = overlap_start - chunk_start;
                let read_len = overlap_end - overlap_start;
                if read_len == len {
                    return self.read_chunk_part_snap(&snap, desc, within_start, read_len);
                }
                if out.is_empty() {
                    out.reserve_exact(len as usize);
                }
                out.extend_from_slice(&self.read_chunk_part_snap(
                    &snap,
                    desc,
                    within_start,
                    read_len,
                )?);
            }
            chunk_start = chunk_end;
            if chunk_start >= end {
                break;
            }
        }
        Ok(out)
    }

    pub fn stat(&self, worldline: &str, path: &str) -> Result<FileInfo> {
        let snap = self.read_snap.load_full();
        let meta = self.meta_snap(&snap, worldline, path)?;
        Ok(file_info(normalize_path(path)?, &meta))
    }

    pub fn list(&self, worldline: &str, prefix: &str) -> Result<Vec<FileInfo>> {
        validate_worldline_name(worldline)?;
        let prefix = if prefix.is_empty() || prefix == "/" {
            String::new()
        } else {
            normalize_path(prefix)?
        };
        let snap = self.read_snap.load();
        let world = snap
            .state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        Ok(world
            .files
            .iter()
            .filter(|(path, _)| {
                prefix.is_empty()
                    || path.as_str() == prefix
                    || path.starts_with(&format!("{prefix}/"))
            })
            .map(|(path, meta)| file_info(path.clone(), meta))
            .collect())
    }

    /// Immediate children of `prefix` (`""`/`"/"` = root) without
    /// cloning `FileInfo` for deeper descendants. Returns the exact
    /// entry at `prefix` itself (when non-root) plus one entry per
    /// immediate child name, sorted by name: `file` is set only for an
    /// exact depth-1 entry, `descendants` counts entries strictly
    /// below the child. Uses the sorted map range for non-root
    /// prefixes so cost tracks the subtree, not the whole worldline.
    pub fn list_children(
        &self,
        worldline: &str,
        prefix: &str,
    ) -> Result<(Option<FileInfo>, Vec<crate::ImmediateChild>)> {
        validate_worldline_name(worldline)?;
        let prefix = if prefix.is_empty() || prefix == "/" {
            String::new()
        } else {
            normalize_path(prefix)?
        };
        let snap = self.read_snap.load();
        let world = snap
            .state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let self_file = if prefix.is_empty() {
            None
        } else {
            world
                .files
                .get(&prefix)
                .map(|meta| file_info(prefix.clone(), meta))
        };
        // `world.files` is an ordered map and both scans below walk
        // it in ascending path order, so entries sharing an
        // immediate-child name arrive in contiguous runs (a run can
        // only be split by a name whose paths sort between this
        // name's exact entry and its descendants — e.g. `a`, `a.txt`,
        // `a/b`, where `.` sorts before `/`). Group runs into a Vec
        // instead of probing a BTreeMap per file: no allocation or
        // tree probe on run hits. When group names are not already
        // strictly increasing, sort by name and merge any split
        // runs, preserving the sorted-by-name output exactly.
        let mut children: Vec<crate::ImmediateChild> = Vec::new();
        let mut names_increasing = true;
        let child_prefix = format!("{prefix}/");
        let mut visit = |path: &str, meta: &FileMeta| {
            let rel = if prefix.is_empty() {
                path
            } else {
                match path.strip_prefix(child_prefix.as_str()) {
                    Some(rest) => rest,
                    None => return,
                }
            };
            if rel.is_empty() {
                return;
            }
            let (name, deeper) = match rel.find('/') {
                Some(idx) => (&rel[..idx], true),
                None => (rel, false),
            };
            if matches!(children.last(), Some(last) if last.name == name) {
                let last = children.last_mut().expect("checked above");
                if deeper {
                    last.descendants += 1;
                } else {
                    last.file = Some(file_info(path.to_string(), meta));
                }
                return;
            }
            if let Some(last) = children.last() {
                if name < last.name.as_str() {
                    names_increasing = false;
                }
            }
            let mut entry = crate::ImmediateChild {
                name: name.to_string(),
                file: None,
                descendants: 0,
            };
            if deeper {
                entry.descendants = 1;
            } else {
                entry.file = Some(file_info(path.to_string(), meta));
            }
            children.push(entry);
        };
        if prefix.is_empty() {
            for (path, meta) in world.files.iter() {
                visit(path, meta);
            }
        } else {
            let start = format!("{prefix}/");
            for (path, meta) in world.files.range(start.clone()..) {
                if !path.starts_with(&start) {
                    break;
                }
                visit(path, meta);
            }
        }
        if !names_increasing {
            children.sort_by(|a, b| a.name.cmp(&b.name));
            let mut merged: Vec<crate::ImmediateChild> = Vec::with_capacity(children.len());
            for entry in children {
                match merged.last_mut() {
                    Some(last) if last.name == entry.name => {
                        last.descendants += entry.descendants;
                        // The exact depth-1 entry is unique per name
                        // (one map key), so at most one run carries
                        // `file`; keep whichever run has it.
                        if last.file.is_none() {
                            last.file = entry.file;
                        }
                    }
                    _ => merged.push(entry),
                }
            }
            children = merged;
        }
        Ok((self_file, children))
    }

    /// Live reference count for `object` in `worldline` (the maintained
    /// `object_refs` index; 0 when unreferenced). Counts every entry
    /// referencing the object, so callers that only link files/fifos
    /// get the exact hard-link count for those kinds.
    pub fn object_link_count(&self, worldline: &str, object: u64) -> Result<u32> {
        validate_worldline_name(worldline)?;
        if object == 0 {
            return Ok(0);
        }
        let snap = self.read_snap.load();
        let world = snap
            .state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        Ok(world.object_refs.get(&object).copied().unwrap_or(0) as u32)
    }

    pub fn worldlines(&self) -> Vec<String> {
        self.read_snap
            .load()
            .state
            .worldlines
            .keys()
            .cloned()
            .collect()
    }

    pub fn diff(&self, left: &str, right: &str) -> Result<Vec<DiffEntry>> {
        validate_worldline_name(left)?;
        validate_worldline_name(right)?;
        let snap = self.read_snap.load();
        let left_world = snap
            .state
            .worldlines
            .get(left)
            .ok_or_else(|| Error::WorldlineNotFound(left.into()))?;
        let right_world = snap
            .state
            .worldlines
            .get(right)
            .ok_or_else(|| Error::WorldlineNotFound(right.into()))?;

        // Skip shared subtrees, but ignore transaction-only metadata changes.
        let mut out = Vec::new();
        for change in left_world.files.diff(&right_world.files) {
            let entry = match change {
                DiffItem::Add(path, right_meta) => DiffEntry {
                    path: path.clone(),
                    kind: DiffKind::Added,
                    left_size: None,
                    right_size: Some(right_meta.size),
                },
                DiffItem::Remove(path, left_meta) => DiffEntry {
                    path: path.clone(),
                    kind: DiffKind::Removed,
                    left_size: Some(left_meta.size),
                    right_size: None,
                },
                DiffItem::Update {
                    old: (path, left_meta),
                    new: (_, right_meta),
                } if !same_payload(left_meta, right_meta) => DiffEntry {
                    path: path.clone(),
                    kind: DiffKind::Modified,
                    left_size: Some(left_meta.size),
                    right_size: Some(right_meta.size),
                },
                _ => continue,
            };
            out.push(entry);
        }
        Ok(out)
    }

    pub fn query(&self, worldline: &str, filter: QueryFilter) -> Result<Vec<QueryHit>> {
        validate_worldline_name(worldline)?;
        let snap = self.read_snap.load_full();
        let mut candidates: Vec<(String, FileMeta)> = {
            let world = snap
                .state
                .worldlines
                .get(worldline)
                .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
            world
                .files
                .iter()
                .filter(|(path, meta)| {
                    if let Some(needle) = &filter.path_contains {
                        if !path.contains(needle) {
                            return false;
                        }
                    }
                    if let Some(key) = &filter.tag_key {
                        match meta.attrs.get(key) {
                            None => return false,
                            Some(value) => {
                                if let Some(expected) = &filter.tag_value {
                                    if value != expected {
                                        return false;
                                    }
                                }
                            }
                        }
                    }
                    true
                })
                .map(|(path, meta)| (path.clone(), meta.clone()))
                .collect()
        };

        if let Some(identifier) = &filter.identifier {
            self.ensure_trigram_indexed(&candidates)?;
            let slot = self.trigram_index.read().expect("index lock poisoned");
            let index = slot.as_ref().expect("trigram index loaded");
            let allowed = index.identifier_candidates(identifier);
            candidates.retain(|(_, meta)| {
                let key = content_key(meta.size, &meta.chunks);
                !index.is_indexed(&key) || allowed.contains(&key)
            });
            drop(slot);
        }

        if let Some(needle) = &filter.contains {
            if needle.len() >= 3 {
                self.ensure_trigram_indexed(&candidates)?;
                let slot = self.trigram_index.read().expect("index lock poisoned");
                let index = slot.as_ref().expect("trigram index loaded");
                let allowed = index.candidates(needle).unwrap_or_default();
                candidates.retain(|(_, meta)| {
                    let key = content_key(meta.size, &meta.chunks);
                    !index.is_indexed(&key) || allowed.contains(&key)
                });
                drop(slot);
            }
        }

        let mut hits: Vec<QueryHit> = candidates
            .into_par_iter()
            .filter_map(|(path, meta)| {
                if let Some(needle) = &filter.contains {
                    if needle.is_empty() {
                        return Some(QueryHit {
                            path,
                            size: meta.size,
                            score: 1,
                            snippet: None,
                        });
                    }
                    let (score, snippet) = self
                        .stream_query_contains(snap.clone(), &meta, needle)
                        .ok()??;
                    Some(QueryHit {
                        path,
                        size: meta.size,
                        score,
                        snippet: Some(snippet),
                    })
                } else if let Some(identifier) = &filter.identifier {
                    let found = self
                        .stream_query_identifier(snap.clone(), &meta, identifier)
                        .ok()?;
                    found.then_some(QueryHit {
                        path,
                        size: meta.size,
                        score: 1,
                        snippet: None,
                    })
                } else {
                    Some(QueryHit {
                        path,
                        size: meta.size,
                        score: 1,
                        snippet: None,
                    })
                }
            })
            .collect();
        hits.sort_by(|a, b| a.path.cmp(&b.path));
        if let Some(limit) = filter.limit {
            hits.truncate(limit);
        }
        Ok(hits)
    }

    /// Streaming content-match probe for one committed path: returns the
    /// non-overlapping match count and ±48-byte snippet around the first
    /// match, without materializing the file.
    pub(crate) fn query_contains_path(
        &self,
        worldline: &str,
        path: &str,
        needle: &[u8],
    ) -> Result<Option<(usize, String)>> {
        let snap = self.read_snap.load_full();
        let meta = self.meta_snap(&snap, worldline, path)?;
        self.stream_query_contains(snap, &meta, needle)
    }

    /// Streaming equivalent of counting non-overlapping `needle` matches and
    /// capturing the ±48-byte snippet around the first match. Memory stays
    /// bounded by one read block plus the needle, regardless of file size;
    /// chunk/needle boundaries and the snippet semantics match the previous
    /// whole-file implementation exactly.
    fn stream_query_contains(
        &self,
        snap: Arc<ReadSnapshot>,
        meta: &FileMeta,
        needle: &[u8],
    ) -> Result<Option<(usize, String)>> {
        let reader = crate::reader::VolumeReader::new_with_snapshot(self, meta.clone(), snap);
        Ok(crate::reader::stream_contains(reader, needle)?)
    }

    /// Streaming equivalent of `contains_identifier`: exact ASCII identifier
    /// tokens are tracked across read-block boundaries without materializing
    /// the file, and only tokens of at least two bytes can match.
    fn stream_query_identifier(
        &self,
        snap: Arc<ReadSnapshot>,
        meta: &FileMeta,
        identifier: &str,
    ) -> Result<bool> {
        if identifier.len() < 2 {
            return Ok(false);
        }
        let reader = crate::reader::VolumeReader::new_with_snapshot(self, meta.clone(), snap);
        Ok(crate::reader::stream_identifier_match(
            reader,
            identifier.as_bytes(),
        )?)
    }

    /// Path-level identifier lookup used by the DAG query path, mirroring
    /// `query_contains_path`.
    pub(crate) fn query_identifier_path(
        &self,
        worldline: &str,
        path: &str,
        identifier: &str,
    ) -> Result<bool> {
        let snap = self.read_snap.load_full();
        let meta = self.meta_snap(&snap, worldline, path)?;
        self.stream_query_identifier(snap, &meta, identifier)
    }

    /// Current journal transaction head replayed by this handle.
    pub fn head_tx(&self) -> u64 {
        self.state.read().expect("state lock poisoned").last_tx
    }

    /// Number of entries in the chunk index. Grows with every slab or
    /// backfill insertion — including orphaned appends from streamed
    /// writes that fail before their commit advances the head — and
    /// shrinks only inside garbage collection, so alongside `head_tx`
    /// it lets maintenance distinguish "nothing new to collect" from
    /// "garbage exists but no transaction ever landed".
    pub fn chunk_index_len(&self) -> usize {
        self.chunks.read().expect("chunks lock poisoned").len()
    }

    /// Durable prune watermark: journal segments before this transaction
    /// have been intentionally discarded (0 means nothing was pruned).
    /// Maintenance compares a retention target against it so checkpointing
    /// and pruning happen only when the watermark still lags.
    pub fn journal_prune_watermark(&self) -> Result<u64> {
        prune_watermark(&self.root)
    }

    /// Newest checkpoint manifest transaction at or before `tx`, if any.
    /// Retention pruning uses it to land the watermark exactly on a
    /// checkpoint: `open_at` inside the retained window replays from the
    /// newest manifest at-or-before the asked transaction plus later
    /// journal records, and journal records below the watermark are gone
    /// — a watermark between checkpoints would strand that replay base.
    pub fn newest_checkpoint_at_or_before(&self, tx: u64) -> Result<Option<u64>> {
        let manifests = manifest_segments(&self.root.join("manifests"))?;
        // Filename order alone cannot choose the watermark: a corrupt
        // manifest, or one whose payload transaction does not match its
        // filename, is skipped by replay — advancing the watermark past
        // it would strand open_at on an older checkpoint below the
        // watermark and make the advertised boundary unreconstructible.
        // Apply the same usability check replay uses and pick the newest
        // usable candidate instead.
        Ok(manifests
            .iter()
            .rev()
            .filter(|(t, _)| *t <= tx)
            .find(|(t, path)| usable_manifest(*t, path).is_some())
            .map(|(t, _)| *t))
    }

    /// Newest usable checkpoint manifest transaction overall, if any.
    /// Retention seeding uses it to checkpoint only when the head has
    /// advanced past the newest replayable manifest instead of rewriting an
    /// unchanged one every maintenance interval. A corrupt newest manifest
    /// must not suppress that re-checkpointing merely because its filename
    /// carries the current transaction.
    pub fn newest_checkpoint_tx(&self) -> Result<Option<u64>> {
        let manifests = manifest_segments(&self.root.join("manifests"))?;
        Ok(manifests
            .iter()
            .rev()
            .find(|entry| usable_manifest(entry.0, &entry.1).is_some())
            .map(|entry| entry.0))
    }

    /// Canonical digest of the logical namespace state replayed by this
    /// handle. Divergent writers that coincidentally reach the same
    /// transaction height produce different digests, allowing replication
    /// and disaster-recovery checks to fail closed instead of treating the
    /// copies as interchangeable.
    pub fn state_digest(&self) -> String {
        canonical_state_digest(&self.state.read().expect("state lock poisoned"))
    }

    pub fn stats(&self, worldline: &str) -> Result<VolumeStats> {
        let snap = self.read_snap.load();
        let world = snap
            .state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        let slab_bytes = snap
            .slabs
            .values()
            .map(|file| file.metadata().map(|meta| meta.len()).unwrap_or(0))
            .sum();
        // Journal-resident WAL payloads are unique chunks too; they only lack
        // a slab placement until backfill.
        let pending_only = snap
            .pending
            .keys()
            .filter(|hash| !snap.chunks.contains_key(*hash))
            .count();
        Ok(VolumeStats {
            worldlines: snap.state.worldlines.len(),
            files_in_worldline: world.files.len(),
            logical_bytes_in_worldline: world.files.iter().map(|(_, meta)| meta.size).sum(),
            unique_chunks: snap.chunks.len() + pending_only,
            slabs: snap.slabs.len(),
            slab_bytes,
            journal_segments: combined_journal_segments(&self.root.join("journal"))?.len(),
            manifests: manifest_segments(&self.root.join("manifests"))?.len(),
            last_tx: snap.state.last_tx,
            next_object: snap.state.next_object,
            physical: self.physical_usage_counted(&snap.chunks, &snap.pending)?,
            physical_limit_bytes: self.physical_limit(),
        })
    }

    /// Apparent on-disk bytes of the files this volume unambiguously owns,
    /// by category (slabs, journal segments/anchor, manifests, derived
    /// indexes, known root metadata). This is a directory scan of the
    /// volume root: it includes unindexed slab leftovers and retained
    /// history that logical branch quotas never see. It excludes bytes
    /// with ambiguous ownership (unrecognized entries are counted, not
    /// charged), everything outside the volume root (notably native
    /// build caches under a caller-supplied root), directory entries,
    /// and filesystem block rounding. A scan racing an in-flight commit
    /// may also observe that commit's not-yet-journaled slab bytes.
    pub fn physical_usage(&self) -> Result<PhysicalUsage> {
        let snap = self.read_snap.load_full();
        self.physical_usage_counted(&snap.chunks, &snap.pending)
    }

    fn physical_usage_counted(
        &self,
        chunks: &im::HashMap<Hash, ChunkRef>,
        pending: &PendingMap,
    ) -> Result<PhysicalUsage> {
        let indexed_slabs: BTreeSet<u64> = chunks.values().map(|chunk| chunk.slab_id).collect();
        let pending_bytes = pending.values().fold(0u64, |sum, payload| {
            sum.saturating_add(payload.bytes.len() as u64)
        });
        scan_physical_usage(&self.root, &indexed_slabs, pending_bytes)
    }

    /// Install (or clear, with `None`) this handle's volume-wide physical
    /// ceiling, in apparent on-disk bytes of volume-owned files (see
    /// `physical_usage`). An installed ceiling is session-only and is
    /// never persisted.
    ///
    /// Enforcement is at new-allocation boundaries only: slab appends
    /// (batch, streaming, and replication chunk ingest), the journal
    /// append that publishes a local or replicated commit (by exact frame
    /// size), durable replication prepare records, and creation of a
    /// checkpoint manifest for a transaction that has none. Refusals are
    /// typed `ENOSPC` branch-policy errors raised before publication, so
    /// a refused commit never changes the namespace; slab bytes already
    /// written for a refused streaming/journal-gated/replicated commit
    /// stay as counted, unreferenced chunks until GC/repair reclaims
    /// them. Exempt by design, because gating them could block recovery
    /// or reclamation itself: pure-delete journal events (so an
    /// over-limit volume can still delete namespace entries), WAL
    /// backfill and GC copy-forward (they duplicate already-accounted
    /// bytes before reclaiming), derived-index saves (accounted, and
    /// bounded by the indexers' own caps), and everything open/recovery
    /// writes before a handle exists. Most exempt paths can only
    /// transiently push the total past the ceiling; derived indexes can
    /// persistently keep it over the ceiling until repair/reclamation.
    /// The next gated write refuses until the total is back under it.
    /// `prune`/`collect_garbage`/`repair_derived_state` remain the
    /// reclamation paths: the ceiling refuses growth, it does not reclaim.
    /// Prune can itself remain blocked while the ceiling prevents creation
    /// of a checkpoint manifest it needs; clearing/raising the ceiling or
    /// reclaiming space is then the operator's recovery path.
    ///
    /// Installing or clearing the ceiling is serialized with in-flight
    /// commits through the same mutation guard used by writers. Without
    /// that serialization a commit could pass an older/no ceiling check and
    /// append after a lower ceiling was installed. This method is therefore
    /// not re-entrant: do not call it while holding a mutation section open
    /// on the same thread.
    pub fn set_physical_limit(&self, limit: Option<u64>) -> Result<()> {
        self.ensure_writable()?;
        let _guard = self.mutation_guard()?;
        *self
            .physical_limit
            .write()
            .expect("physical limit lock poisoned") = limit;
        Ok(())
    }

    /// This handle's installed physical ceiling, if any.
    pub fn physical_limit(&self) -> Option<u64> {
        *self
            .physical_limit
            .read()
            .expect("physical limit lock poisoned")
    }

    /// Refuse `additional_bytes` of new volume-owned growth when it would
    /// push the scanned physical total past this handle's ceiling. The
    /// scan runs under the caller's mutation serialization (every gated
    /// writer holds the write lock), and no scan runs at all while no
    /// ceiling is installed. The error reuses `BranchPolicy` solely so
    /// the FUSE projection maps it to `ENOSPC`; `scope` names the
    /// worldline a commit event targets, or `volume` for volume-wide
    /// allocations (slab appends, checkpoints).
    fn check_physical_ceiling(&self, additional_bytes: u64, scope: &str) -> Result<()> {
        let Some(limit) = self.physical_limit() else {
            return Ok(());
        };
        let current = self.physical_usage()?.total_bytes;
        if current.saturating_add(additional_bytes) > limit {
            return Err(Error::BranchPolicy(
                scope.to_string(),
                "physical storage limit exceeded",
                libc::ENOSPC,
            ));
        }
        Ok(())
    }

    /// Copy live chunks out of slabs containing dead chunks, then reclaim those slabs.
    ///
    /// Chunk placement is derived state: slab scans rebuild it after a crash. New slabs
    /// are written and synchronized before old slab files are unlinked, so a crash can
    /// leave duplicate chunks but never a namespace reference without content.
    pub fn collect_garbage(&self) -> Result<GcReport> {
        self.collect_garbage_with_options(GcOptions::default())
    }

    /// Fragmentation-aware garbage collection.
    ///
    /// Each slab is graded by its live-byte ratio. Only slabs at or below
    /// `options.max_live_ratio` live bytes (or every slab with dead chunks
    /// when `options.force` is set) are rewritten; mostly-live slabs keep
    /// their immutable placement and their dead chunks stay indexed for a
    /// later collection. This avoids copying nearly-live slabs to reclaim a
    /// few dead bytes while still guaranteeing reclamation progress: a slab
    /// is always copied once its live ratio crosses the threshold.
    pub fn collect_garbage_with_options(&self, options: GcOptions) -> Result<GcReport> {
        self.ensure_writable()?;
        if !(0.0..=1.0).contains(&options.max_live_ratio) {
            return Err(Error::InvalidInput(
                "gc max_live_ratio must be between 0 and 1".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;

        // Deferred durable commits may still be pending: their events are
        // already applied to the in-memory live set below but their journal
        // frames are not yet durable. A crash before the covering flush
        // replays without them and can re-reference a chunk this pass would
        // have collected as dead. Flush while holding the write lock — no
        // event can append or apply in the meantime — so the live set is
        // exactly the durable journal's state. No-op when nothing pending.
        self.sync_flush_pending(&self.journal.lock().expect("journal lock poisoned"))?;
        // Materialize journal-resident payloads before grading slabs: GC's
        // dead/live accounting and copy-forward path are slab-based, and a
        // pending payload has no slab placement to grade yet.
        {
            let mut journal = self.journal.lock().expect("journal lock poisoned");
            self.wal_backfill_locked(u64::MAX, &mut journal)?;
        }

        // Live chunk hash -> logical (uncompressed) length from file metadata.
        // Index entries carry stored lengths, which differ for compressed chunks.
        //
        // By default the live set also pins every chunk reachable from
        // retained history (fork/merge-base snapshots, every retained
        // checkpoint manifest, and upserts in retained journal segments),
        // so time-travel reads and structured merges survive GC. History
        // becomes reclaimable only after `prune_journal_before` drops its
        // segments, or immediately with `reclaim_history`.
        let mut live_hashes: HashMap<Hash, u32> = HashMap::new();
        let mut locality: HashMap<Hash, u64> = HashMap::new();
        let mut next_locality = 0u64;
        {
            let state = self.state.read().expect("state lock poisoned");
            for world in state.worldlines.values() {
                for meta in world.files.values() {
                    add_live_meta(&mut live_hashes, &mut locality, &mut next_locality, meta);
                }
                for meta in world.base.values() {
                    add_live_meta(&mut live_hashes, &mut locality, &mut next_locality, meta);
                }
                for snapshot in world.merge_bases.values() {
                    for meta in snapshot.values() {
                        add_live_meta(&mut live_hashes, &mut locality, &mut next_locality, meta);
                    }
                }
            }
        }
        if !options.reclaim_history {
            for (_, path) in combined_journal_segments(&self.root.join("journal"))? {
                for_each_journal_event(&path, &mut |event| match &event {
                    Event::CommitBatch { upserts, .. } => {
                        for (_, meta) in upserts {
                            add_live_meta(
                                &mut live_hashes,
                                &mut locality,
                                &mut next_locality,
                                meta,
                            );
                        }
                    }
                    Event::CommitGroup { batches, .. } | Event::CommitGroupV2 { batches, .. } => {
                        for batch in batches {
                            for (_, meta) in &batch.upserts {
                                add_live_meta(
                                    &mut live_hashes,
                                    &mut locality,
                                    &mut next_locality,
                                    meta,
                                );
                            }
                        }
                    }
                    Event::MergeCommit { upserts, .. } => {
                        for (_, meta) in upserts {
                            add_live_meta(
                                &mut live_hashes,
                                &mut locality,
                                &mut next_locality,
                                meta,
                            );
                        }
                    }
                    _ => {}
                })?;
            }
            // Every retained manifest, not just the newest: a time-travel
            // open at tx T loads the newest manifest at or before T, so any
            // manifest still present can serve a `--at` read and its chunks
            // must stay live until history is pruned or reclaimed.
            for (_, path) in manifest_segments(&self.root.join("manifests"))? {
                if let Some(manifest_state) = try_load_manifest(&path) {
                    for world in manifest_state.worldlines.values() {
                        for meta in world.files.values() {
                            add_live_meta(
                                &mut live_hashes,
                                &mut locality,
                                &mut next_locality,
                                meta,
                            );
                        }
                    }
                }
            }
        }

        let mut live_list = Vec::new();
        // slab_id -> (total_bytes, live_bytes) in stored bytes
        let mut slab_totals: HashMap<u64, (u64, u64)> = HashMap::new();
        let slabs_before;
        let first_new_slab;
        {
            let index = self.chunks.read().expect("chunk lock poisoned");
            for (hash, chunk_ref) in index.iter() {
                let entry_bytes = ENTRY_HEADER_LEN + chunk_ref.len as u64;
                let totals = slab_totals.entry(chunk_ref.slab_id).or_default();
                totals.0 += entry_bytes;
                if let Some(logical_len) = live_hashes.get(hash) {
                    totals.1 += entry_bytes;
                    live_list.push((*hash, *logical_len, chunk_ref.slab_id));
                }
            }
            let slabs = self.slabs.read().expect("slab lock poisoned");
            slabs_before = slabs.len();
            first_new_slab = slabs.keys().next_back().copied().unwrap_or(0) + 1;
        }
        let total_live_chunks = live_list.len();

        // Grade slabs: victims are rewritten; deferred slabs keep dead chunks.
        let mut victim_slabs = HashSet::new();
        let mut dead_chunks = 0usize;
        let mut dead_bytes = 0u64;
        let mut deferred_chunks = 0usize;
        let mut deferred_bytes = 0u64;
        let mut slabs_deferred = 0usize;
        {
            let index = self.chunks.read().expect("chunk lock poisoned");
            for (slab_id, (total_bytes, live_bytes)) in &slab_totals {
                let slab_dead_bytes = total_bytes - live_bytes;
                if slab_dead_bytes == 0 {
                    continue;
                }
                let live_ratio = *live_bytes as f64 / *total_bytes as f64;
                if options.force || live_ratio <= options.max_live_ratio {
                    victim_slabs.insert(*slab_id);
                } else {
                    slabs_deferred += 1;
                }
            }
            for (hash, chunk_ref) in index.iter() {
                if live_hashes.contains_key(hash) {
                    continue;
                }
                let entry_bytes = ENTRY_HEADER_LEN + chunk_ref.len as u64;
                if victim_slabs.contains(&chunk_ref.slab_id) {
                    dead_chunks += 1;
                    dead_bytes += entry_bytes;
                } else {
                    deferred_chunks += 1;
                    deferred_bytes += entry_bytes;
                }
            }
        }

        // Only victim slabs are rewritten. Live chunks in clean or deferred
        // slabs keep their immutable placement, making routine GC incremental
        // instead of rewriting the entire volume whenever any garbage exists.
        live_list.retain(|(_, _, slab_id)| victim_slabs.contains(slab_id));
        // Copy in first-seen logical order: worldline name, file path, then
        // offset order for current/base/merge snapshots, followed by journal
        // order for retained historical chunks. Hash order is only the final
        // tie-breaker. Since immutable chunk bytes are copied sequentially
        // into replacement slabs, this physically clusters data agents read
        // together instead of giving every victim slab a random hash shuffle.
        live_list.sort_unstable_by(|left, right| {
            let left_rank = locality.get(&left.0).copied().unwrap_or(u64::MAX);
            let right_rank = locality.get(&right.0).copied().unwrap_or(u64::MAX);
            left_rank
                .cmp(&right_rank)
                .then_with(|| left.0.cmp(&right.0))
        });

        if dead_chunks == 0 {
            return Ok(GcReport {
                index_len_after: self.chunks.read().expect("chunks lock poisoned").len(),
                live_chunks: total_live_chunks,
                copied_chunks: 0,
                copied_bytes: 0,
                dead_chunks,
                dead_bytes,
                deferred_chunks,
                deferred_bytes,
                slabs_deferred,
                slabs_before,
                slabs_after: slabs_before,
            });
        }

        let slab_dir = self.root.join("slabs");
        let victim_active = {
            let active = self.active_slab.lock().expect("slab lock poisoned");
            victim_slabs.contains(&active.id)
        };
        let needs_destination = !live_list.is_empty() || victim_active;
        let mut new_files = BTreeMap::new();
        let mut placements = HashMap::new();
        let mut copied_chunks = 0usize;
        let mut copied_bytes = 0u64;
        let mut current_id = first_new_slab;
        let mut current_file = None;
        let mut current_len = SLAB_HEADER_LEN;
        if needs_destination {
            let file = create_slab(&slab_dir, current_id)?;
            new_files.insert(current_id, file.clone());
            current_file = Some(file);
        }

        for (hash, len, _) in &live_list {
            let data = self.read_chunk(&ChunkDesc {
                hash: *hash,
                len: *len,
            })?;
            let payload = encode_chunk_payload(&data, self.primary_enc_key().as_ref())?;
            let entry_len = ENTRY_HEADER_LEN + payload.len() as u64;
            if current_len + entry_len > MAX_SLAB_BYTES && current_len > SLAB_HEADER_LEN {
                if let Some(file) = &current_file {
                    file.sync_data()?;
                }
                current_id += 1;
                let file = create_slab(&slab_dir, current_id)?;
                current_len = SLAB_HEADER_LEN;
                new_files.insert(current_id, file.clone());
                current_file = Some(file);
            }
            let header = encode_entry_header(hash, payload.len() as u32, ENTRY_VERSION_TAGGED);
            append_vectored_at(
                current_file
                    .as_ref()
                    .expect("non-empty live victim list has a destination slab"),
                &[&header, &payload[..]],
                current_len,
            )?;
            placements.insert(
                *hash,
                ChunkRef {
                    slab_id: current_id,
                    offset: current_len,
                    len: payload.len() as u32,
                    compressed: true,
                },
            );
            current_len += entry_len;
            copied_chunks += 1;
            copied_bytes += *len as u64;
        }
        if let Some(file) = &current_file {
            file.sync_data()?;
        }
        // New slab names must be durable before old names are removed. A crash after
        // this point may leave both old and new slabs (duplicates), but must not leave
        // a state where old data is gone and replacement names never reached storage.
        volume_fault("gc-new-slabs-pre-dirsync");
        File::open(&slab_dir)?.sync_all()?;

        {
            let mut index = self.chunks.write().expect("chunk lock poisoned");
            // Drop dead entries only from victim slabs; deferred slabs keep
            // their dead entries indexed so a later collection can grade them.
            index.retain(|hash, chunk_ref| {
                live_hashes.contains_key(hash) || !victim_slabs.contains(&chunk_ref.slab_id)
            });
            for (hash, chunk_ref) in placements {
                index.insert(hash, chunk_ref);
            }
        }

        let old_ids: Vec<u64> = victim_slabs.iter().copied().collect();
        {
            let mut slabs = self.slabs.write().expect("slab lock poisoned");
            for (id, file) in new_files {
                slabs.insert(id, file);
            }
            for id in &old_ids {
                slabs.remove(id);
            }
        }
        // Every replacement slab is allocated above the highest pre-GC slab.
        // Publishing one therefore seals the old active slab even when the old
        // active file itself was not a victim. This preserves the invariant
        // that the appendable slab is also the highest-numbered slab on disk;
        // otherwise a later rotation could reuse a GC replacement slab id.
        if current_file.is_some() {
            let mut active = self.active_slab.lock().expect("slab lock poisoned");
            active.id = current_id;
            active.len = current_len;
        }

        let mut removed = 0u64;
        for id in old_ids {
            volume_fault_after("gc-mid-delete", removed + 1);
            match std::fs::remove_file(slab_path(&slab_dir, id)) {
                Ok(()) => {
                    removed += 1;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        volume_fault("gc-deletes-pre-dirsync");
        File::open(&slab_dir)?.sync_all()?;
        let slabs_after = self.slabs.read().expect("slab lock poisoned").len();

        Ok(GcReport {
            index_len_after: self.chunks.read().expect("chunks lock poisoned").len(),
            live_chunks: total_live_chunks,
            copied_chunks,
            copied_bytes,
            dead_chunks,
            dead_bytes,
            deferred_chunks,
            deferred_bytes,
            slabs_deferred,
            slabs_before,
            slabs_after,
        })
    }

    pub fn verify(&self) -> Result<VerifyReport> {
        let entries: Vec<(Hash, ChunkRef)> = self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .iter()
            .map(|(hash, chunk)| (*hash, *chunk))
            .collect();
        // Journal-resident payloads are part of stored truth too: verify
        // them exactly like slab entries so a corrupt WAL frame is reported
        // instead of hiding until some later backfill.
        let pending: Vec<(Hash, Arc<Vec<u8>>)> = self
            .pending_payloads
            .read()
            .expect("pending lock poisoned")
            .iter()
            .map(|(hash, payload)| (*hash, payload.bytes.clone()))
            .collect();
        // io_uring batch reads when available (one submission wave per
        // 64 MiB of stored bytes); otherwise the portable parallel path.
        // Batch availability can still degrade mid-verify (ring creation
        // failure under load), so any unprocessed tail falls back below.
        let mut bytes_checked = 0u64;
        let mut bad_chunks = 0usize;
        let mut processed = 0usize;
        if matches!(crate::uring::read_batch(&[]), Ok(Some(_))) {
            let resolved: Vec<(Hash, std::sync::Arc<File>, ChunkRef)> = entries
                .iter()
                .map(|(expected, chunk_ref)| {
                    let file = self
                        .slabs
                        .read()
                        .expect("slab lock poisoned")
                        .get(&chunk_ref.slab_id)
                        .cloned()
                        .ok_or_else(|| Error::MissingChunk(hex32(expected)))?;
                    Ok((*expected, file, *chunk_ref))
                })
                .collect::<Result<_>>()?;
            let mut start = 0usize;
            while start < resolved.len() {
                let mut end = start;
                let mut wave_bytes = 0usize;
                while end < resolved.len() && (end == start || wave_bytes < 64 * 1024 * 1024) {
                    wave_bytes += resolved[end].2.len as usize;
                    end += 1;
                }
                let requests: Vec<(std::sync::Arc<File>, u64, usize)> = resolved[start..end]
                    .iter()
                    .map(|(_, file, chunk_ref)| {
                        (
                            file.clone(),
                            chunk_ref.offset + ENTRY_HEADER_LEN,
                            chunk_ref.len as usize,
                        )
                    })
                    .collect();
                let Some(buffers) = crate::uring::read_batch(&requests)? else {
                    break;
                };
                let results: Vec<(u64, bool)> = resolved[start..end]
                    .par_iter()
                    .zip(buffers.par_iter())
                    .map(|((expected, _, chunk_ref), stored)| {
                        let bytes = if chunk_ref.compressed {
                            match decode_chunk_payload(
                                stored,
                                chunk_ref.slab_id,
                                chunk_ref.offset,
                                &self.enc_keys_snapshot(),
                            ) {
                                Ok(decoded) => decoded,
                                Err(_) => return (stored.len() as u64, true),
                            }
                        } else {
                            stored.clone()
                        };
                        let actual = blake3::hash(&bytes);
                        (bytes.len() as u64, actual.as_bytes() != expected)
                    })
                    .collect();
                for (bytes, bad) in results {
                    bytes_checked += bytes;
                    bad_chunks += usize::from(bad);
                }
                start = end;
            }
            processed = start;
        }
        if processed < entries.len() {
            let results: Vec<Result<(u64, bool)>> = entries[processed..]
                .par_iter()
                .map(|(expected, chunk_ref)| {
                    let file = {
                        self.slabs
                            .read()
                            .expect("slab lock poisoned")
                            .get(&chunk_ref.slab_id)
                            .cloned()
                            .ok_or_else(|| Error::MissingChunk(hex32(expected)))?
                    };
                    let mut stored = vec![0u8; chunk_ref.len as usize];
                    read_exact_at(&file, &mut stored, chunk_ref.offset + ENTRY_HEADER_LEN)?;
                    let bytes = if chunk_ref.compressed {
                        match decode_chunk_payload(
                            &stored,
                            chunk_ref.slab_id,
                            chunk_ref.offset,
                            &self.enc_keys_snapshot(),
                        ) {
                            Ok(decoded) => decoded,
                            Err(_) => return Ok((stored.len() as u64, true)),
                        }
                    } else {
                        stored
                    };
                    let actual = blake3::hash(&bytes);
                    Ok((bytes.len() as u64, actual.as_bytes() != expected))
                })
                .collect();
            for result in results {
                let (bytes, bad) = result?;
                bytes_checked += bytes;
                bad_chunks += usize::from(bad);
            }
        }
        let files_checked = self
            .state
            .read()
            .expect("state lock poisoned")
            .worldlines
            .values()
            .map(|world| world.files.len())
            .sum();
        let enc_keys = self.enc_keys_snapshot();
        for (expected, stored) in &pending {
            match decode_chunk_payload(stored, 0, 0, &enc_keys) {
                Ok(bytes) => {
                    bytes_checked += bytes.len() as u64;
                    if blake3::hash(&bytes).as_bytes() != expected {
                        bad_chunks += 1;
                    }
                }
                Err(_) => bad_chunks += 1,
            }
        }
        Ok(VerifyReport {
            chunks_checked: entries.len() + pending.len(),
            bytes_checked,
            files_checked,
            bad_chunks,
        })
    }

    /// Deep health check over stored truth, plus separately-reported
    /// derived/transient state. Unlike `verify`, this never errors on a
    /// damaged volume: missing slabs, unreadable chunks, dangling
    /// namespace references, journal gaps, and corrupt manifests are
    /// counted in the report so an operator sees every finding at once.
    pub fn doctor(&self) -> Result<DoctorReport> {
        // Snapshot the chunk index once; every check below works from it.
        let entries: Vec<(Hash, ChunkRef)> = self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .iter()
            .map(|(hash, chunk)| (*hash, *chunk))
            .collect();
        let mut indexed: HashSet<Hash> = entries.iter().map(|(hash, _)| *hash).collect();
        // Journal-resident WAL payloads serve reads exactly like slab
        // entries, so namespace/history cross-checks must treat them as
        // resolvable even before backfill.
        indexed.extend(
            self.pending_payloads
                .read()
                .expect("pending lock poisoned")
                .keys()
                .copied(),
        );
        // Journal-resident payloads are part of stored truth too: rehash
        // them exactly like slab entries so a corrupt or undecryptable
        // WAL frame is reported instead of hiding until backfill. This
        // mirrors `verify`; without it a keyless open reports a vacuous
        // `healthy` with `chunks_checked: 0` while encrypted payloads
        // sit invisibly in the pending index.
        let pending: Vec<(Hash, Arc<Vec<u8>>)> = self
            .pending_payloads
            .read()
            .expect("pending lock poisoned")
            .iter()
            .map(|(hash, payload)| (*hash, payload.bytes.clone()))
            .collect();
        let referenced_slabs: BTreeSet<u64> =
            entries.iter().map(|(_, chunk)| chunk.slab_id).collect();

        // Namespace cross-check: every file's chunk descriptors must
        // resolve to indexed chunks and sum to the recorded size.
        let (last_tx, worldlines, files_checked, missing_chunk_refs, size_mismatch_files) = {
            let state = self.state.read().expect("state lock poisoned");
            let mut files_checked = 0usize;
            let mut missing_chunk_refs = 0usize;
            let mut size_mismatch_files = 0usize;
            for world in state.worldlines.values() {
                for meta in world.files.values() {
                    files_checked += 1;
                    let summed: u64 = meta.chunks.iter().map(|desc| desc.len as u64).sum();
                    if summed != meta.size {
                        size_mismatch_files += 1;
                    }
                    for desc in &meta.chunks {
                        if !indexed.contains(&desc.hash) {
                            missing_chunk_refs += 1;
                        }
                    }
                }
            }
            (
                state.last_tx,
                state.worldlines.len(),
                files_checked,
                missing_chunk_refs,
                size_mismatch_files,
            )
        };

        // Slab files on disk vs slab ids the index references.
        let slab_dir = self.root.join("slabs");
        let mut disk_slabs: BTreeMap<u64, u64> = BTreeMap::new();
        if path_present(&slab_dir)? {
            for entry in std::fs::read_dir(&slab_dir)? {
                let path = entry?.path();
                if let Some(id) = slab_id_from_path(&path) {
                    let len = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
                    disk_slabs.insert(id, len);
                }
            }
        }
        let missing_slab_files = referenced_slabs
            .iter()
            .filter(|id| !disk_slabs.contains_key(id))
            .count();
        let (unreferenced_slab_files, unreferenced_slab_bytes) = disk_slabs
            .iter()
            .filter(|(id, _)| !referenced_slabs.contains(id))
            .fold((0usize, 0u64), |(count, bytes), (_, len)| {
                (count + 1, bytes + len)
            });
        let slab_bytes: u64 = disk_slabs.values().sum();

        // Retained journal segments must be numbered contiguously.
        let segments = combined_journal_segments(&self.root.join("journal"))?;
        let journal_gaps = segments
            .windows(2)
            .map(|pair| pair[1].0.saturating_sub(pair[0].0).saturating_sub(1))
            .sum::<u64>() as usize;

        // Every checkpoint manifest must parse, sit at or below head, and
        // describe exactly the transaction its filename names.
        let manifests = manifest_segments(&self.root.join("manifests"))?;
        let corrupt_manifests = manifests
            .iter()
            .filter(|(tx, path)| {
                *tx > last_tx
                    || try_load_manifest(path)
                        .map(|state| state.last_tx != *tx)
                        .unwrap_or(true)
            })
            .count();

        // Retained-history references: chunk hashes named by upserts in
        // retained journal segments and by the newest checkpoint manifest
        // should still resolve (default GC pins exactly this set). Counted
        // separately from head health because an intentional
        // `reclaim_history` GC makes this nonzero by design.
        let mut history_missing_chunk_refs = 0usize;
        let mut count_missing = |meta: &FileMeta| {
            for desc in &meta.chunks {
                if !indexed.contains(&desc.hash) {
                    history_missing_chunk_refs += 1;
                }
            }
        };
        for (_, path) in &segments {
            for_each_journal_event(path, &mut |event| match &event {
                Event::CommitBatch { upserts, .. } => {
                    for (_, meta) in upserts {
                        count_missing(meta);
                    }
                }
                Event::CommitGroup { batches, .. } | Event::CommitGroupV2 { batches, .. } => {
                    for batch in batches {
                        for (_, meta) in &batch.upserts {
                            count_missing(meta);
                        }
                    }
                }
                Event::MergeCommit { upserts, .. } => {
                    for (_, meta) in upserts {
                        count_missing(meta);
                    }
                }
                _ => {}
            })?;
        }
        if let Some((_, path)) = manifests.last() {
            if let Some(manifest_state) = try_load_manifest(path) {
                for world in manifest_state.worldlines.values() {
                    for meta in world.files.values() {
                        count_missing(meta);
                    }
                }
            }
        }

        // Total rehash: missing/unreadable/decode-failing chunks count as
        // bad instead of erroring, mirroring verify's portable path.
        let enc_keys = self.enc_keys_snapshot();
        let results: Vec<(u64, bool)> = entries
            .par_iter()
            .map(|(expected, chunk_ref)| {
                let file = {
                    let slabs = self.slabs.read().expect("slab lock poisoned");
                    match slabs.get(&chunk_ref.slab_id) {
                        Some(file) => file.clone(),
                        None => return (0, true),
                    }
                };
                let mut stored = vec![0u8; chunk_ref.len as usize];
                if read_exact_at(&file, &mut stored, chunk_ref.offset + ENTRY_HEADER_LEN).is_err() {
                    return (0, true);
                }
                let bytes = if chunk_ref.compressed {
                    match decode_chunk_payload(
                        &stored,
                        chunk_ref.slab_id,
                        chunk_ref.offset,
                        &enc_keys,
                    ) {
                        Ok(decoded) => decoded,
                        Err(_) => return (stored.len() as u64, true),
                    }
                } else {
                    stored
                };
                let actual = blake3::hash(&bytes);
                (bytes.len() as u64, actual.as_bytes() != expected)
            })
            .collect();
        let mut bytes_checked = 0u64;
        let mut bad_chunks = 0usize;
        for (bytes, bad) in results {
            bytes_checked += bytes;
            bad_chunks += usize::from(bad);
        }
        for (expected, stored) in &pending {
            match decode_chunk_payload(stored, 0, 0, &enc_keys) {
                Ok(bytes) => {
                    bytes_checked += bytes.len() as u64;
                    if blake3::hash(&bytes).as_bytes() != expected {
                        bad_chunks += 1;
                    }
                }
                Err(_) => bad_chunks += 1,
            }
        }

        // Capability key shape (absent is a legacy plaintext volume and
        // is not penalized in internal mode; a present key must parse —
        // bare 32-byte legacy or CRC-checked 36-byte — at mode 0600).
        // External custody moves those checks to the operator key file and
        // additionally validates the non-secret binding fingerprint.
        let external_key_path = match self
            .key_source
            .read()
            .expect("key source lock poisoned")
            .clone()
        {
            KeySource::External(path) => Some(path),
            KeySource::InVolume => None,
        };
        let key_source = if external_key_path.is_some() {
            "external".to_string()
        } else {
            "internal".to_string()
        };
        let (capability_key_ok, previous_key_present) = if let Some(key_path) = external_key_path {
            use std::os::unix::fs::MetadataExt as _;
            let key_ok = match crate::capability::read_capability_key_file(&key_path) {
                Ok(key) => {
                    let mode_ok = std::fs::metadata(&key_path)
                        .map(|meta| meta.mode() & 0o077 == 0)
                        .unwrap_or(false);
                    let bound = crate::capability::read_key_binding(&self.root)
                        .ok()
                        .flatten()
                        .map(|binding| {
                            binding.external
                                && (crate::capability::key_fingerprint_matches(
                                    &key,
                                    &binding.current,
                                ) || binding
                                    .previous
                                    .map(|previous| {
                                        crate::capability::key_fingerprint_matches(&key, &previous)
                                    })
                                    .unwrap_or(false))
                        })
                        .unwrap_or(false);
                    mode_ok && bound
                }
                Err(_) => false,
            };
            // An unverifiable `.prev` reports as present — the closed
            // direction, since callers treat presence as "rotation
            // possibly in flight" and refuse to disturb it.
            (
                key_ok,
                path_present(&suffixed_path(&key_path, ".prev")).unwrap_or(true),
            )
        } else {
            let key_path = self.root.join("capability.key");
            let key_ok = match std::fs::read(&key_path) {
                Ok(bytes) => {
                    use std::os::unix::fs::MetadataExt as _;
                    let mode_ok = std::fs::metadata(&key_path)
                        .map(|meta| meta.mode() & 0o077 == 0)
                        .unwrap_or(false);
                    mode_ok && crate::capability::parse_capability_key(&bytes).is_some()
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
                Err(_) => false,
            };
            (
                key_ok,
                path_present(&self.root.join("capability.key.prev")).unwrap_or(true),
            )
        };

        let derived_indexes_ok =
            TrigramIndex::file_is_healthy(&self.root) && ComputeCache::file_is_healthy(&self.root);

        let healthy = bad_chunks == 0
            && missing_chunk_refs == 0
            && size_mismatch_files == 0
            && missing_slab_files == 0
            && journal_gaps == 0
            && corrupt_manifests == 0
            && capability_key_ok;

        Ok(DoctorReport {
            healthy,
            chunks_checked: entries.len() + pending.len(),
            bad_chunks,
            bytes_checked,
            last_tx,
            worldlines,
            files_checked,
            missing_chunk_refs,
            history_missing_chunk_refs,
            size_mismatch_files,
            missing_slab_files,
            unreferenced_slab_files,
            unreferenced_slab_bytes,
            slabs: disk_slabs.len(),
            slab_bytes,
            journal_segments: segments.len(),
            journal_gaps,
            manifests: manifests.len(),
            corrupt_manifests,
            derived_indexes_ok,
            key_source,
            capability_key_ok,
            previous_key_present,
            volume_identity: self.volume_identity(),
            state_digest: canonical_state_digest(&self.state.read().expect("state lock poisoned")),
        })
    }

    /// Hashes of indexed chunks that fail to decode or rehash (including
    /// chunks whose slab file is missing from the open slab map or
    /// unreadable). Mirrors the portable branch of `verify`/`doctor`,
    /// but collects identities so callers can target a repair.
    fn bad_chunk_hashes(&self) -> Vec<Hash> {
        let entries: Vec<(Hash, ChunkRef)> = self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .iter()
            .map(|(hash, chunk)| (*hash, *chunk))
            .collect();
        let enc_keys = self.enc_keys_snapshot();
        let results: Vec<Option<Hash>> = entries
            .par_iter()
            .map(|(expected, chunk_ref)| {
                let file = {
                    let slabs = self.slabs.read().expect("slab lock poisoned");
                    match slabs.get(&chunk_ref.slab_id) {
                        Some(file) => file.clone(),
                        None => return Some(*expected),
                    }
                };
                let mut stored = vec![0u8; chunk_ref.len as usize];
                if read_exact_at(&file, &mut stored, chunk_ref.offset + ENTRY_HEADER_LEN).is_err() {
                    return Some(*expected);
                }
                let bytes = if chunk_ref.compressed {
                    match decode_chunk_payload(
                        &stored,
                        chunk_ref.slab_id,
                        chunk_ref.offset,
                        &enc_keys,
                    ) {
                        Ok(decoded) => decoded,
                        Err(_) => return Some(*expected),
                    }
                } else {
                    stored
                };
                let actual = blake3::hash(&bytes);
                if actual.as_bytes() != expected {
                    Some(*expected)
                } else {
                    None
                }
            })
            .collect();
        let mut bad: Vec<Hash> = results.into_iter().flatten().collect();
        // Journal-resident payloads are stored truth exactly like slab
        // entries; an undecryptable or hash-mismatched WAL payload is a
        // repair target too, not an invisible pass.
        let pending: Vec<(Hash, Arc<Vec<u8>>)> = self
            .pending_payloads
            .read()
            .expect("pending lock poisoned")
            .iter()
            .map(|(hash, payload)| (*hash, payload.bytes.clone()))
            .collect();
        for (expected, stored) in &pending {
            match decode_chunk_payload(stored, 0, 0, &enc_keys) {
                Ok(bytes) => {
                    if blake3::hash(&bytes).as_bytes() != expected {
                        bad.push(*expected);
                    }
                }
                Err(_) => bad.push(*expected),
            }
        }
        bad
    }

    /// Verify every chunk in the destination volume, recopied from this
    /// (source) volume where verification fails. Same-size corruption is
    /// invisible to the size-based sync, so bad chunks' slab files (plus
    /// the small root metadata files whose corruption would break
    /// decoding) are removed and recopied atomically, for up to two heal
    /// rounds. Returns the final clean `VerifyReport` and the number of
    /// files recopied. Callers must have pruned obsolete destination
    /// files already, so the destination index contains only source slabs.
    fn heal_destination(&self, destination: &Path) -> Result<(VerifyReport, usize)> {
        let mut healed_files = 0usize;
        let mut heal_attempts = 0usize;
        loop {
            let replica = Volume::open_read_only_with_options(
                destination,
                &self.open_options_for_key_source(),
            )?;
            let bad = replica.bad_chunk_hashes();
            if bad.is_empty() {
                let verified = replica.verify()?;
                return Ok((verified, healed_files));
            }
            if heal_attempts >= 2 {
                return Err(Error::InvalidInput(format!(
                    "verification failed for `{}`: {} bad chunks",
                    destination.display(),
                    bad.len()
                )));
            }
            heal_attempts += 1;
            let slab_ids: BTreeSet<u64> = {
                let chunks = replica.chunks.read().expect("chunk lock poisoned");
                bad.iter()
                    .filter_map(|hash| chunks.get(hash).map(|chunk| chunk.slab_id))
                    .collect()
            };
            drop(replica);

            let (mut copied, mut unchanged, mut bytes) = (0usize, 0usize, 0u64);
            for id in &slab_ids {
                let name = format!("{id:016x}.slab");
                let target = destination.join("slabs").join(&name);
                // The size-based skip in copy_file_atomically cannot see
                // same-size corruption, so remove the corrupt file first
                // to force the recopy.
                let _ = std::fs::remove_file(&target);
                copy_file_atomically(
                    &self.root.join("slabs").join(&name),
                    &target,
                    &mut copied,
                    &mut unchanged,
                    &mut bytes,
                )?;
                healed_files += 1;
            }
            for file in self.backup_root_files() {
                let source = self.root.join(file);
                if path_present(&source)? {
                    let target = destination.join(file);
                    let _ = std::fs::remove_file(&target);
                    copy_file_atomically(
                        &source,
                        &target,
                        &mut copied,
                        &mut unchanged,
                        &mut bytes,
                    )?;
                    healed_files += 1;
                }
            }
            sync_directory(destination)?;
        }
    }

    /// Create or incrementally update a crash-safe raw backup volume.
    ///
    /// The writer mutex and process lock quiesce cooperating writers while immutable
    /// slabs and append-only journals are copied. Changed files are written to a
    /// temporary file, synced, and atomically renamed, so an interrupted backup leaves
    /// the previous backup generation intact. Obsolete slabs intentionally remain in
    /// the backup; extra unreferenced chunks are harmless and avoid destructive
    /// deletion during disaster recovery.
    pub fn backup_to(&self, destination: impl AsRef<Path>) -> Result<BackupReport> {
        self.ensure_writable()?;
        let _write_guard = self.write_lock.lock().expect("write lock poisoned");
        self.backup_quiesced_to(destination)
    }

    fn backup_quiesced_to(&self, destination: impl AsRef<Path>) -> Result<BackupReport> {
        let destination = destination.as_ref();
        let source_display = self.root.display().to_string();
        let dest_display = destination.display().to_string();
        let source_path = std::fs::canonicalize(&self.root)?;
        let destination_path = canonicalize_with_missing_tail(destination)?;
        if destination_path == source_path
            || destination_path.starts_with(&source_path)
            || source_path.starts_with(&destination_path)
        {
            return Err(Error::InvalidInput(
                "backup destination cannot contain or be contained by the source volume".into(),
            ));
        }

        let destination_identity = volume_identity_at(destination)?;
        let source_identity = self.volume_identity();
        match (source_identity.as_deref(), destination_identity.as_deref()) {
            (Some(source), Some(destination)) if source != destination => {
                return Err(Error::InvalidInput(format!(
                    "backup destination `{dest_display}` belongs to volume lineage {destination}, not source lineage {source}"
                )));
            }
            (None, Some(destination)) => {
                return Err(Error::InvalidInput(format!(
                    "backup destination `{dest_display}` has lineage identity {destination}, but the source volume has no identity; run `banyan adopt-volume-id` on the source after reconciling lineage before backing up"
                )));
            }
            _ => {}
        }

        std::fs::create_dir_all(destination)?;
        for directory in ["journal", "manifests", "slabs"] {
            std::fs::create_dir_all(destination.join(directory))?;
        }

        let mut copied = 0usize;
        let mut unchanged = 0usize;
        let mut bytes = 0u64;
        // Copy chunk data before the metadata that can reference it, and copy
        // root key/binding files last. A backup interrupted before those root
        // files are replaced therefore leaves the destination bound to its
        // prior complete generation instead of mixing a new key or journal
        // with old slabs. With the writer quiesced the final result is exact;
        // this ordering is specifically for crash/interruption recovery.
        for directory in ["slabs", "journal", "manifests"] {
            copy_flat_directory(
                &self.root.join(directory),
                &destination.join(directory),
                &mut copied,
                &mut unchanged,
                &mut bytes,
            )?;
        }
        for file in self.backup_root_files() {
            let source = self.root.join(file);
            if path_present(&source)? {
                copy_file_atomically(
                    &source,
                    &destination.join(file),
                    &mut copied,
                    &mut unchanged,
                    &mut bytes,
                )?;
            }
        }
        sync_directory(destination)?;

        // Root metadata must mirror the source generation before the backup
        // is opened for verification. In particular, an internal-mode source
        // must not leave a stale external key binding in the destination, an
        // external-mode source must not retain embedded key material, and a
        // completed rotation must not leave obsolete sidecars behind. This
        // point is reached only after the copy phase has completed; an
        // interrupted sync never reaches it.
        let mut files_pruned = 0usize;
        for name in [
            "VOLUME",
            VOLUME_ID_FILE,
            "capability.key",
            "capability.key.prev",
            "capability.key.next",
            crate::capability::KEY_META_FILE,
            PRUNE_WATERMARK_FILE,
        ] {
            let stale = destination.join(name);
            if path_present(&stale)? && !path_present(&self.root.join(name))? {
                std::fs::remove_file(stale)?;
                files_pruned += 1;
            }
        }
        sync_directory(destination)?;

        let expected = {
            let state = self.state.read().expect("state lock poisoned");
            (
                state.last_tx,
                state
                    .worldlines
                    .values()
                    .map(|world| world.files.len())
                    .sum::<usize>(),
            )
        };
        let verify_destination = |destination: &Path| -> Result<(u64, usize)> {
            let backup = Volume::open_read_only_with_options(
                destination,
                &self.open_options_for_key_source(),
            )?;
            let state = backup.state.read().expect("state lock poisoned");
            Ok((
                state.last_tx,
                state
                    .worldlines
                    .values()
                    .map(|world| world.files.len())
                    .sum::<usize>(),
            ))
        };
        let mut actual = verify_destination(destination);
        // Same-size corruption in destination journal/manifest files is
        // invisible to the size-based sync: a torn journal replays short
        // (tx/files mismatch) and a corrupt manifest is silently bypassed
        // by replay fallback. Byte-compare every source journal/manifest
        // file against its copy (metadata is small next to slab data);
        // any mismatch force-recopies both directories and re-verifies.
        let mut metadata_mismatch = false;
        for file in self.backup_root_files() {
            let source = self.root.join(file);
            if !path_present(&source)? {
                continue;
            }
            let same = matches!(
                (file_blake3(&source), file_blake3(&destination.join(file))),
                (Ok(source_hash), Ok(dest_hash)) if source_hash == dest_hash
            );
            if !same {
                metadata_mismatch = true;
                break;
            }
        }
        for directory in ["journal", "manifests"] {
            if metadata_mismatch {
                break;
            }
            let source_dir = self.root.join(directory);
            if !path_present(&source_dir)? {
                continue;
            }
            for entry in std::fs::read_dir(&source_dir)? {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    continue;
                }
                let dest_path = destination.join(directory).join(entry.file_name());
                let same = matches!(
                    (file_blake3(&entry.path()), file_blake3(&dest_path)),
                    (Ok(source_hash), Ok(dest_hash)) if source_hash == dest_hash
                );
                if !same {
                    metadata_mismatch = true;
                    break;
                }
            }
            if metadata_mismatch {
                break;
            }
        }
        let manifest_bad = manifest_segments(&destination.join("manifests"))
            .map(|segments| {
                segments.iter().any(|(tx, path)| {
                    try_load_manifest(path)
                        .map(|state| state.last_tx != *tx)
                        .unwrap_or(true)
                })
            })
            .unwrap_or(false);
        if metadata_mismatch
            || manifest_bad
            || actual.as_ref().map(|a| *a != expected).unwrap_or(true)
        {
            for file in self.backup_root_files() {
                let source = self.root.join(file);
                if path_present(&source)? {
                    let target = destination.join(file);
                    let _ = std::fs::remove_file(&target);
                    copy_file_atomically(
                        &source,
                        &target,
                        &mut copied,
                        &mut unchanged,
                        &mut bytes,
                    )?;
                }
            }
            for directory in ["journal", "manifests"] {
                let source_dir = self.root.join(directory);
                let dest_dir = destination.join(directory);
                if !path_present(&source_dir)? {
                    continue;
                }
                for entry in std::fs::read_dir(&source_dir)? {
                    let entry = entry?;
                    if !entry.file_type()?.is_file() {
                        continue;
                    }
                    let target = dest_dir.join(entry.file_name());
                    let _ = std::fs::remove_file(&target);
                    copy_file_atomically(
                        &entry.path(),
                        &target,
                        &mut copied,
                        &mut unchanged,
                        &mut bytes,
                    )?;
                }
                sync_directory(&dest_dir)?;
            }
            actual = verify_destination(destination);
        }
        let actual = match actual {
            Ok(actual) if actual == expected => actual,
            Ok(actual) => {
                return Err(Error::InvalidInput(format!(
                    "backup verification failed for `{dest_display}` from `{source_display}`: source tx/files {expected:?}, backup {actual:?}"
                )))
            }
            Err(error) => return Err(error),
        };

        // The destination now mirrors the source generation exactly and the
        // source writer is still quiesced, so obsolete destination files
        // (slabs/journal segments/manifests the source no longer has) can
        // be removed safely. An interrupted sync never reaches this point,
        // preserving the prior usable generation.
        for directory in ["journal", "manifests", "slabs"] {
            let source_names: HashSet<std::ffi::OsString> =
                std::fs::read_dir(self.root.join(directory))?
                    .map(|entry| entry.map(|e| e.file_name()))
                    .collect::<std::result::Result<_, _>>()?;
            let dest_dir = destination.join(directory);
            for entry in std::fs::read_dir(&dest_dir)? {
                let entry = entry?;
                let path = entry.path();
                let recognized = match directory {
                    "slabs" => crate::slab::slab_id_from_path(&path).is_some(),
                    "journal" => {
                        crate::journal::journal_id_from_path(&path).is_some()
                            || crate::journal::journal2_id_from_path(&path).is_some()
                    }
                    "manifests" => manifest_tx_from_path(&path).is_some(),
                    _ => false,
                };
                if recognized && !source_names.contains(&entry.file_name()) {
                    std::fs::remove_file(&path)?;
                    files_pruned += 1;
                }
            }
            sync_directory(&dest_dir)?;
        }

        // Chunk-level verification with self-heal runs after pruning, so
        // the destination index contains only slabs this source has.
        let (_heal_verify, healed_files) = self.heal_destination(destination)?;

        Ok(BackupReport {
            last_tx: actual.0,
            files_copied: copied,
            files_unchanged: unchanged,
            bytes_copied: bytes,
            verified_files: actual.1,
            files_pruned,
            healed_files,
        })
    }

    /// Create a backup while another current-version writer has the volume
    /// open. The source is not quiesced by closing it: writers hold
    /// `snapshot.lock` shared inside mutation critical sections, while this
    /// operation holds it exclusively across the copy. Once acquired, the
    /// on-disk generation is stable even though the writer process and FUSE
    /// mount remain alive; new commits block until the backup finishes.
    pub fn backup_live_to(
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
    ) -> Result<BackupReport> {
        Self::backup_live_to_with_options(source, destination, &VolumeOpenOptions::default())
    }

    pub fn backup_live_to_with_options(
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        options: &VolumeOpenOptions,
    ) -> Result<BackupReport> {
        let source = source.as_ref();
        let volume_file = source.join(VOLUME_FILE);
        if !volume_file.exists() || !volume_marker_matches(&std::fs::read(&volume_file)?) {
            return Err(Error::NotVolume(source.display().to_string()));
        }
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(source.join(SNAPSHOT_LOCK_FILE))?;
        rustix::fs::flock(&lock_file, rustix::fs::FlockOperation::LockExclusive)
            .map_err(std::io::Error::from)?;
        let volume = Volume::open_read_only_with_options(source, options)?;
        let report = volume.backup_quiesced_to(destination)?;
        drop(lock_file);
        Ok(report)
    }

    fn replication_report_from_backup(
        destination: &Path,
        backup: BackupReport,
        options: &VolumeOpenOptions,
    ) -> Result<ReplicationReport> {
        let healed_files = backup.healed_files;
        let replica = Volume::open_read_only_with_options(destination, options)?;
        let verify = replica.verify()?;
        if verify.bad_chunks != 0 {
            return Err(Error::InvalidInput(format!(
                "replication verification failed for `{}`: {} bad chunks",
                destination.display(),
                verify.bad_chunks
            )));
        }
        let last_tx = backup.last_tx;
        let destination_last_tx = replica.head_tx();
        if destination_last_tx != last_tx {
            return Err(Error::InvalidInput(format!(
                "replication verification failed for `{}`: destination head tx {} does not match source head tx {}",
                destination.display(),
                destination_last_tx,
                last_tx
            )));
        }
        Ok(ReplicationReport {
            backup,
            source_last_tx: last_tx,
            destination_last_tx,
            verified_chunks: verify.chunks_checked,
            bad_chunks: verify.bad_chunks,
            healed_files,
        })
    }

    /// Replicate a live source volume using the snapshot-lock protocol,
    /// without requiring the source writer or mount process to close.
    pub fn replicate_live_to(
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
    ) -> Result<ReplicationReport> {
        Self::replicate_live_to_with_options(source, destination, &VolumeOpenOptions::default())
    }

    pub fn replicate_live_to_with_options(
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        options: &VolumeOpenOptions,
    ) -> Result<ReplicationReport> {
        let destination = destination.as_ref();
        let backup = Self::backup_live_to_with_options(source, destination, options)?;
        Self::replication_report_from_backup(destination, backup, options)
    }

    /// Replicate this volume to `destination` and verify the replica.
    ///
    /// Synchronization reuses the crash-safe incremental backup (changed
    /// journal/slab/manifest files copied through synced temporaries), then
    /// opens the destination read-only and rehashes every chunk: the report
    /// is only produced when the destination's transaction head matches the
    /// source and zero chunks fail verification. Sync's unchanged-file
    /// detection is size-based, so same-size replica corruption (which the
    /// size check cannot see) is repaired during the backup phase by a
    /// verification-guided heal (see `heal_destination`). The
    /// destination is a fully openable Banyan volume (including its
    /// `capability.key`, which must be protected like the source) that can
    /// serve reads immediately and be promoted by opening it writable
    /// after the source is quiesced.
    pub fn replicate_to(&self, destination: impl AsRef<Path>) -> Result<ReplicationReport> {
        let destination = destination.as_ref();
        // backup_to syncs, prunes obsolete files, and verifies+heals every
        // destination chunk; its report carries the healed-file count.
        let backup = self.backup_to(destination)?;
        Self::replication_report_from_backup(
            destination,
            backup,
            &self.open_options_for_key_source(),
        )
    }

    /// Promote a verified replica to be the live volume.
    ///
    /// Fails unless the replica verifies cleanly (zero bad chunks) and the
    /// source volume's writer lock is free (the source process is dead or
    /// quiesced). The source lock is held across the promotion checkpoint
    /// so no writer can resume on the source mid-promotion; doing the
    /// final source→replica sync before promotion remains the operator's
    /// responsibility via `replicate_to`.
    pub fn promote_replica(
        source: impl AsRef<Path>,
        replica: impl AsRef<Path>,
    ) -> Result<PromotionReport> {
        Self::promote_replica_with_options(source, replica, &VolumeOpenOptions::default())
    }

    pub fn promote_replica_with_options(
        source: impl AsRef<Path>,
        replica: impl AsRef<Path>,
        options: &VolumeOpenOptions,
    ) -> Result<PromotionReport> {
        let source = source.as_ref();
        let replica = replica.as_ref();
        if source == replica {
            return Err(Error::InvalidInput(
                "promotion source and replica must differ".into(),
            ));
        }
        let read_only = Volume::open_read_only_with_options(replica, options)?;
        let verify = read_only.verify()?;
        if verify.bad_chunks != 0 {
            return Err(Error::InvalidInput(format!(
                "replica verification failed for `{}`: {} bad chunks",
                replica.display(),
                verify.bad_chunks
            )));
        }
        let verified_chunks = verify.chunks_checked;
        let replica_head = read_only.head_tx();
        drop(read_only);

        let lock_path = source.join("writer.lock");
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|_| {
                Error::InvalidInput(format!(
                    "cannot probe writer lock for source `{}`",
                    source.display()
                ))
            })?;
        rustix::fs::flock(
            &lock_file,
            rustix::fs::FlockOperation::NonBlockingLockExclusive,
        )
        .map_err(|_| {
            Error::InvalidInput(format!(
                "source `{}` is still writable by another process; quiesce it before promotion",
                source.display()
            ))
        })?;

        let validate_lineage = |source_identity: Option<String>,
                                replica_identity: Option<String>|
         -> Result<()> {
            match (source_identity.as_deref(), replica_identity.as_deref()) {
                (Some(source_id), Some(replica_id)) if source_id != replica_id => {
                    return Err(Error::InvalidInput(format!(
                        "replica `{}` belongs to volume lineage {replica_id}, not source lineage {source_id}",
                        replica.display()
                    )));
                }
                (Some(_), None) => {
                    return Err(Error::InvalidInput(format!(
                        "replica `{}` has no lineage identity; run a current replicate/backup sync after adopting the source identity before promotion",
                        replica.display()
                    )));
                }
                (None, Some(replica_id)) => {
                    return Err(Error::InvalidInput(format!(
                        "replica `{}` has lineage identity {replica_id}, but the source volume has no identity; reconcile legacy lineage with `banyan adopt-volume-id` before promotion",
                        replica.display()
                    )));
                }
                _ => {}
            }
            Ok(())
        };

        // Check before opening the replica writable so an obvious mismatch does
        // not even perform recovery or rotation-resume writes. Then check the
        // writer-locked handle after open: legacy identity adoption is a
        // mutation, and only the post-open check is serialized against it.
        validate_lineage(volume_identity_at(source)?, volume_identity_at(replica)?)?;

        let source_head = Volume::open_read_only_with_options(source, options)?.head_tx();
        if replica_head != source_head {
            return Err(Error::InvalidInput(format!(
                "replica head tx {} does not match quiesced source head tx {}; run replicate_to immediately before promotion",
                replica_head,
                source_head
            )));
        }

        let promoted = Volume::open_with_options(replica, options)?;
        validate_lineage(volume_identity_at(source)?, promoted.volume_identity())?;

        let tx = promoted.checkpoint()?;
        Ok(PromotionReport {
            tx,
            verified_chunks,
            bad_chunks: 0,
        })
    }

    /// Discard journal segments fully covered by the newest checkpoint at
    /// or before `tx`, bounding on-disk history growth for long-lived
    /// volumes. The durable watermark is written (atomically) *before* any
    /// segment is removed, and opens below the watermark fail loudly rather
    /// than mis-replaying. Returns the number of segments removed.
    ///
    /// This intentionally destroys time-travel and merge-ancestry history
    /// before `tx`; head state and merges with ancestors at/after `tx` are
    /// unaffected.
    pub fn prune_journal_before(&self, tx: u64) -> Result<usize> {
        Ok(self
            .prune_journal_before_report(tx)?
            .journal_segments_removed)
    }

    /// Detailed form of [`Self::prune_journal_before`]. Callers that
    /// maintain garbage-collection skip state need the manifest count too:
    /// deleting below-watermark manifests can unpin chunks even when no
    /// journal segment was removable in this pass (for example while a
    /// covered `.journal2` segment still waits on backfill).
    pub fn prune_journal_before_report(&self, tx: u64) -> Result<PruneReport> {
        self.ensure_writable()?;
        if self
            .replication_coordinator
            .read()
            .expect("replication coordinator lock poisoned")
            .is_some()
        {
            return Err(Error::InvalidInput(
                "journal pruning is unavailable while synchronous replication is installed; lagging replicas may still need the covered segments — prune from a plain writable open when no writer is replicating"
                    .into(),
            ));
        }
        let prior_watermark = prune_watermark(&self.root)?;
        if tx > prior_watermark {
            // The checkpoint precondition guards watermark advancement:
            // replay at the watermark needs a manifest at or after it.
            let manifests = manifest_segments(&self.root.join("manifests"))?;
            let newest_manifest_tx = manifests
                .iter()
                .rev()
                .find(|entry| usable_manifest(entry.0, &entry.1).is_some())
                .map(|entry| entry.0)
                .unwrap_or(0);
            if newest_manifest_tx < tx {
                return Err(Error::InvalidInput(format!(
                    "cannot prune before tx {tx}: newest checkpoint is at tx {newest_manifest_tx}; checkpoint first"
                )));
            }
        }
        let _write_guard = self.mutation_guard()?;
        let prior_watermark = prune_watermark(&self.root)?;

        // 1. Durable watermark first (tmp + rename + dir sync), so a crash
        //    mid-prune can only over-restrict history, never corrupt replay.
        //    Skipped when the watermark already covers tx — but the
        //    deletion pass below still runs: the watermark leads deletion
        //    by design, so a crash or a backfill-pending .journal2 segment
        //    can leave covered segments stranded underneath it, and only a
        //    later call deletes them.
        if tx > prior_watermark {
            let tmp_path = self.root.join(format!("{PRUNE_WATERMARK_FILE}.tmp"));
            {
                let mut file = std::fs::File::create(&tmp_path)?;
                // Second line: CRC32 of the decimal digits, so a flipped digit
                // is detected loudly instead of silently relaxing the prune
                // guard. Readers accept the legacy single-line form.
                let digits = tx.to_string();
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(digits.as_bytes());
                file.write_all(format!("{digits}\n{:08x}\n", hasher.finalize()).as_bytes())?;
                file.sync_data()?;
            }
            std::fs::rename(&tmp_path, self.root.join(PRUNE_WATERMARK_FILE))?;
            volume_fault("prune-watermark-renamed");
            sync_directory(&self.root)?;
        }
        let effective_watermark = tx.max(prior_watermark);

        // 2. Remove covered segments (never the active writer segment).
        //    A `.journal2` segment additionally requires that its payloads
        //    are no longer journal-resident: the durable backfill frontier
        //    must cover it. Pending WAL payloads are the only copy of their
        //    chunks, so dropping their segment would destroy acknowledged
        //    data. Backfill explicitly (`Volume::backfill_journal`) or let a
        //    later open drain them before pruning that far.
        let active_id = self.journal.lock().expect("journal lock poisoned").id;
        let frontier = self
            .wal_backfill_frontier
            .load(std::sync::atomic::Ordering::Acquire);
        let pending_txs: BTreeSet<u64> = self
            .pending_payloads
            .read()
            .expect("pending lock poisoned")
            .values()
            .map(|payload| payload.tx)
            .collect();
        let mut removed = 0usize;
        for (id, path) in combined_journal_segments(&self.root.join("journal"))? {
            if id == active_id {
                break;
            }
            let range = journal_segment_tx_range(&path)?;
            let covered = match range {
                Some((first, last)) => {
                    last <= effective_watermark
                        && (!is_journal2_path(&path)
                            || (last <= frontier
                                && pending_txs.range(first..=last).next().is_none()))
                }
                None => std::fs::metadata(&path)?.len() == 0,
            };
            // Pruning must leave a contiguous suffix (open enforces it), so
            // stop at the first pinned segment instead of deleting a later
            // one and punching a hole.
            if !covered {
                break;
            }
            {
                volume_fault_after("prune-mid-delete", removed as u64 + 1);
                std::fs::remove_file(&path)?;
                removed += 1;
            }
        }
        sync_directory(&self.root.join("journal"))?;
        // Bounded manifests: a checkpoint manifest strictly below the new
        // watermark can never serve head replay, and serving time-travel
        // into the retained window requires only the newest of them — a
        // straddling journal segment can carry its events forward, but an
        // older below-watermark manifest is strictly useless because the
        // newer one is always a better base. Dropping everything older
        // keeps prune/checkpoint cadence from accumulating unbounded
        // manifests, each of which would otherwise pin its namespace
        // snapshot in the collector's live set forever. Removal happens
        // only after the watermark is durable, so a crash can only
        // over-retain, never corrupt.
        let mut manifests_removed = 0usize;
        {
            let mut below: Vec<(u64, PathBuf)> = manifest_segments(&self.root.join("manifests"))?
                .into_iter()
                .filter(|(manifest_tx, _)| *manifest_tx < effective_watermark)
                .collect();
            below.sort_by_key(|(manifest_tx, _)| *manifest_tx);
            if below.len() > 1 {
                for (_, path) in below.iter().take(below.len() - 1) {
                    std::fs::remove_file(path)?;
                    // Manifest removal unpins chunks just like segment
                    // removal, but report it separately: the legacy wrapper
                    // contract remains a journal-segment count while the
                    // daemon uses the detailed report to force collection.
                    manifests_removed += 1;
                }
                sync_directory(&self.root.join("manifests"))?;
            }
        }
        // Retained history changed under the same head tx: drop the cached
        // ancestry index so the next merge rebuilds from retained segments.
        *self.ancestry_cache.lock().expect("ancestry cache poisoned") = None;
        Ok(PruneReport {
            journal_segments_removed: removed,
            manifests_removed,
            watermark: effective_watermark,
        })
    }

    /// Repair rebuildable/derived state that `doctor` reports as damaged.
    ///
    /// Only safe repairs are performed: corrupt derived index files are
    /// deleted (they rebuild lazily), corrupt or future-dated checkpoint
    /// manifests are replaced by a fresh checkpoint and then removed, and
    /// (with `reclaim_slabs`) slab files unreferenced by the chunk index
    /// are reclaimed. Namespace truth is never rewritten, and missing
    /// chunks or dangling namespace references are not "repaired" by
    /// deleting data.
    pub fn repair_derived_state(&self, options: RepairOptions) -> Result<RepairReport> {
        self.ensure_writable()?;
        let needs_checkpoint = {
            let head = self.head_tx();
            manifest_segments(&self.root.join("manifests"))?
                .iter()
                .any(|(tx, path)| {
                    *tx > head
                        || try_load_manifest(path)
                            .map(|state| state.last_tx != *tx)
                            .unwrap_or(true)
                })
        };
        let checkpoint_tx = if needs_checkpoint {
            Some(self.checkpoint()?)
        } else {
            None
        };

        let _write_guard = self.write_lock.lock().expect("write lock poisoned");

        let mut removed_index_files = Vec::new();
        let index_files = [
            (
                "indexes/trigram.bin",
                TrigramIndex::file_is_healthy(&self.root),
            ),
            (
                "indexes/compute.bin",
                ComputeCache::file_is_healthy(&self.root),
            ),
        ];
        for (name, healthy) in index_files {
            if !healthy {
                let path = self.root.join(name);
                std::fs::remove_file(&path)?;
                if let Some(parent) = path.parent() {
                    sync_directory(parent)?;
                }
                removed_index_files.push(name.to_string());
            }
        }

        let head = self.state.read().expect("state lock poisoned").last_tx;
        let mut removed_manifests = 0usize;
        for (tx, path) in manifest_segments(&self.root.join("manifests"))? {
            let mismatched = try_load_manifest(&path)
                .map(|state| state.last_tx != tx)
                .unwrap_or(true);
            if tx > head || mismatched {
                std::fs::remove_file(&path)?;
                removed_manifests += 1;
            }
        }
        sync_directory(&self.root.join("manifests"))?;

        let mut removed_slabs = 0usize;
        let mut reclaimed_bytes = 0u64;
        if options.reclaim_slabs {
            let referenced: HashSet<u64> = self
                .chunks
                .read()
                .expect("chunk lock poisoned")
                .values()
                .map(|chunk| chunk.slab_id)
                .collect();
            let active_id = self.active_slab.lock().expect("slab lock poisoned").id;
            let slab_dir = self.root.join("slabs");
            let mut unreferenced = Vec::new();
            for entry in std::fs::read_dir(&slab_dir)? {
                let path = entry?.path();
                if let Some(id) = slab_id_from_path(&path) {
                    if !referenced.contains(&id) && id != active_id {
                        let len = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
                        unreferenced.push((id, path, len));
                    }
                }
            }
            {
                let mut slabs = self.slabs.write().expect("slab lock poisoned");
                for (id, path, len) in &unreferenced {
                    slabs.remove(id);
                    std::fs::remove_file(path)?;
                    removed_slabs += 1;
                    reclaimed_bytes += len;
                }
            }
            sync_directory(&slab_dir)?;
        }

        // This path holds the write lock directly rather than a
        // `MutationGuard`, so publish the snapshot explicitly: slab
        // removals above must not linger in the lock-free reader view.
        self.publish_snapshot();

        Ok(RepairReport {
            checkpoint_tx,
            removed_index_files,
            removed_manifests,
            removed_slabs,
            reclaimed_bytes,
        })
    }

    pub fn checkpoint(&self) -> Result<u64> {
        self.ensure_writable()?;
        let _write_guard = self.mutation_guard()?;
        let (last_tx, manifest) = {
            let state = self.state.read().expect("state lock poisoned");
            (state.last_tx, manifest_from_state(&state))
        };
        // Physical-ceiling gate for the new manifest file (payload plus
        // its CRC trailer). Re-checkpointing a transaction that already
        // has a manifest adds no net bytes (the `.tmp` duplicate is
        // transient, like backfill copy-forward), so it stays allowed
        // at the ceiling; refusal here never touches the journal.
        if counted_regular_file_len(&manifest_path(&self.root.join("manifests"), last_tx)).is_none()
        {
            let manifest_bytes = bincode::serialize(&manifest)?.len() as u64 + 4;
            self.check_physical_ceiling(manifest_bytes, "volume")?;
        }
        write_manifest(&self.root, last_tx, &manifest)?;

        let mut journal = self.journal.lock().expect("journal lock poisoned");
        // Resolve any deferred durable commits still pending on the
        // outgoing segment before it ceases to be the active writer —
        // the same ordering the size-based rotation in append_journal
        // keeps. No-op when nothing is pending.
        self.sync_flush_pending(&journal)?;
        let next_id = journal.id + 1;
        let journal_dir = self.root.join("journal");
        let next = JournalWriter::open(
            next_id,
            segment_path(&journal_dir, next_id, journal.is_journal2()),
        )?;
        // Record the new highest segment id in the durable anchor; the
        // dir sync below commits this rename and the segment create in
        // one indivisible window.
        write_journal_anchor(&journal_dir, next_id)?;
        volume_fault("journal-rotate-pre-dirsync");
        File::open(&journal_dir)?.sync_all()?;
        volume_fault("journal-rotate-dir-synced");
        *journal = next;
        Ok(last_tx)
    }

    /// Load the derived trigram index on first content/identifier query
    /// rather than during volume open. The index is a rebuildable cache and
    /// can grow linearly with corpus size; CLI operations that never query
    /// content should not pay its deserialize cost.
    fn ensure_trigram_loaded(&self) {
        if self
            .trigram_index
            .read()
            .expect("index lock poisoned")
            .is_some()
        {
            return;
        }
        let loaded = TrigramIndex::load(&self.root);
        let mut slot = self.trigram_index.write().expect("index lock poisoned");
        if slot.is_none() {
            *slot = Some(loaded);
        }
    }

    fn ensure_trigram_indexed(&self, candidates: &[(String, FileMeta)]) -> Result<()> {
        self.ensure_trigram_loaded();
        let mut missing = Vec::new();
        {
            let slot = self.trigram_index.read().expect("index lock poisoned");
            let index = slot.as_ref().expect("trigram index loaded");
            for (_, meta) in candidates {
                let key = content_key(meta.size, &meta.chunks);
                if !index.is_processed(&key) {
                    missing.push((key, meta.clone()));
                }
            }
        }
        if missing.is_empty() {
            return Ok(());
        }

        let indexed: Vec<Result<(Hash, u64, IndexCollection)>> = missing
            .par_iter()
            .map(|(key, meta)| {
                self.stream_index_candidate(meta)
                    .map(|collection| (*key, meta.size, collection))
            })
            .collect();
        let mut slot = self.trigram_index.write().expect("index lock poisoned");
        let index = slot.as_mut().expect("trigram index loaded");
        for item in indexed {
            let (key, size, collection) = item?;
            match collection {
                IndexCollection::Skipped => index.mark_skipped(key),
                IndexCollection::Collected(trigrams, identifiers) => {
                    index.insert_collected(key, size as usize, &trigrams, &identifiers);
                }
            }
        }
        if !self.read_only {
            index.save(&self.root)?;
        }
        Ok(())
    }

    /// Stream one candidate file into distinct trigram and identifier-token
    /// sets for the derived index. Memory is bounded by the read block plus
    /// the posting budget cap; content that would exceed the cap (or whose
    /// samples fail the text heuristic) is `Skipped` and remains subject to
    /// exact fallback scans, preserving query correctness.
    fn stream_index_candidate(&self, meta: &FileMeta) -> Result<IndexCollection> {
        if meta.size > MAX_INDEXED_FILE_BYTES as u64 {
            return Ok(IndexCollection::Skipped);
        }
        // The indexing heuristic only inspects the first 8192 bytes, so an
        // exact-size sample read decides it without materializing the file.
        let sample_len = meta.size.min(8192) as usize;
        let mut sample = vec![0u8; sample_len];
        if sample_len > 0 {
            let mut sample_reader = crate::reader::VolumeReader::new(self, meta.clone());
            sample_reader.read_exact(&mut sample)?;
        }
        if !should_index(&sample) {
            return Ok(IndexCollection::Skipped);
        }

        let mut reader = crate::reader::VolumeReader::new(self, meta.clone());
        let mut trigrams: BTreeSet<[u8; 3]> = BTreeSet::new();
        let mut identifiers: BTreeSet<String> = BTreeSet::new();
        let mut carry: Vec<u8> = Vec::new();
        let mut token: Vec<u8> = Vec::new();
        let mut block = vec![0u8; 64 * 1024];
        loop {
            let n = reader.read(&mut block)?;
            if n == 0 {
                break;
            }
            let chunk = &block[..n];
            let mut combined = std::mem::take(&mut carry);
            combined.extend_from_slice(chunk);
            for window in combined.windows(3) {
                trigrams.insert([window[0], window[1], window[2]]);
                if trigrams.len() > MAX_POSTING_REFERENCES {
                    return Ok(IndexCollection::Skipped);
                }
            }
            let keep = combined.len().min(2);
            carry = combined[combined.len() - keep..].to_vec();
            for byte in chunk {
                if byte.is_ascii_alphanumeric() || *byte == b'_' {
                    token.push(*byte);
                    if token.len() > 1024 {
                        // An over-long token cannot be collected within the
                        // memory bound; fall back to exact scans.
                        return Ok(IndexCollection::Skipped);
                    }
                } else {
                    if token.len() >= 2 {
                        identifiers.insert(String::from_utf8_lossy(&token).into_owned());
                        if identifiers.len() > MAX_POSTING_REFERENCES {
                            return Ok(IndexCollection::Skipped);
                        }
                    }
                    token.clear();
                }
            }
        }
        if token.len() >= 2 {
            identifiers.insert(String::from_utf8_lossy(&token).into_owned());
        }
        Ok(IndexCollection::Collected(trigrams, identifiers))
    }

    pub(crate) fn meta(&self, worldline: &str, path: &str) -> Result<FileMeta> {
        validate_worldline_name(worldline)?;
        let path = normalize_path(path)?;
        let state = self.state.read().expect("state lock poisoned");
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        world
            .files
            .get(&path)
            .cloned()
            .ok_or_else(|| Error::FileNotFound(path, worldline.into()))
    }

    pub(crate) fn meta_snap(
        &self,
        snap: &ReadSnapshot,
        worldline: &str,
        path: &str,
    ) -> Result<FileMeta> {
        Self::borrow_meta(snap, worldline, path).cloned()
    }

    fn borrow_meta<'a>(
        snap: &'a ReadSnapshot,
        worldline: &str,
        path: &str,
    ) -> Result<&'a FileMeta> {
        validate_worldline_name(worldline)?;
        let path = normalize_path_borrowed(path)?;
        let world = snap
            .state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        world
            .files
            .get(path.as_ref())
            .ok_or_else(|| Error::FileNotFound(path.into_owned(), worldline.into()))
    }

    fn enc_keys_snapshot(&self) -> Vec<[u8; 32]> {
        self.enc_keys.read().expect("enc key lock poisoned").clone()
    }

    fn primary_enc_key(&self) -> Option<[u8; 32]> {
        self.enc_keys_snapshot().into_iter().next()
    }

    /// Move the existing master key out of the volume without changing its
    /// bytes. Because the material is unchanged, encrypted chunks and already
    /// issued bearer tokens remain valid across migration.
    pub fn migrate_key_to_external(&self, path: impl AsRef<Path>) -> Result<()> {
        self.ensure_writable()?;
        if self.uses_external_key() {
            return Err(Error::InvalidInput(
                "volume is already bound to an external key".into(),
            ));
        }
        let path = path.as_ref();
        if path_inside(path, &self.root) {
            return Err(Error::InvalidInput(
                "external key file cannot be inside the volume root".into(),
            ));
        }
        if path_present(&self.root.join("capability.key.prev"))?
            || path_present(&self.root.join("capability.key.next"))?
        {
            return Err(Error::InvalidInput(
                "cannot migrate while an interrupted internal key rotation leaves key stages behind".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;
        let key = self.capability_key_material()?;
        if path_present(path)? {
            let existing = crate::capability::read_capability_key_file(path)?;
            if existing != key {
                return Err(Error::InvalidInput(format!(
                    "external key file `{}` already exists with different material",
                    path.display()
                )));
            }
        } else {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            crate::capability::write_exact_capability_key(path, &key)?;
        }
        crate::capability::write_key_binding(
            &self.root,
            &crate::capability::KeyBinding {
                external: true,
                current: crate::capability::key_fingerprint(&key),
                previous: None,
            },
        )?;
        std::fs::remove_file(self.root.join("capability.key"))?;
        sync_directory(&self.root)?;
        *self.key_source.write().expect("key source lock poisoned") =
            KeySource::External(path.to_path_buf());
        Ok(())
    }

    /// Move the current externally supplied master key back into the volume
    /// without changing its bytes. The operator-owned external file is left
    /// untouched; removing it is an explicit operational decision.
    pub fn migrate_key_to_internal(&self) -> Result<()> {
        self.ensure_writable()?;
        if !self.uses_external_key() {
            return Err(Error::InvalidInput(
                "volume is not bound to an external key".into(),
            ));
        }
        let key_path = match self
            .key_source
            .read()
            .expect("key source lock poisoned")
            .clone()
        {
            KeySource::External(path) => path,
            KeySource::InVolume => {
                return Err(Error::InvalidInput(
                    "volume is not bound to an external key".into(),
                ))
            }
        };
        let target = self.root.join("capability.key");
        let _write_guard = self.mutation_guard()?;
        let binding = crate::capability::read_key_binding(&self.root)?.ok_or_else(|| {
            Error::InvalidInput("external-key volume is missing key.meta binding".into())
        })?;
        if !binding.external
            || binding.previous.is_some()
            || path_present(&suffixed_path(&key_path, ".next"))?
            || path_present(&suffixed_path(&key_path, ".prev"))?
        {
            return Err(Error::InvalidInput(
                "cannot migrate while an external key rotation is interrupted; finish or resume rotation first".into(),
            ));
        }
        let key = self.capability_key_material()?;
        if path_present(&target)? {
            let existing = crate::capability::read_capability_key_file(&target)?;
            if existing != key {
                return Err(Error::InvalidInput(
                    "in-volume capability.key already exists with different material".into(),
                ));
            }
        } else {
            crate::capability::write_exact_capability_key(&target, &key)?;
        }
        // Internal custody intentionally remains the legacy no-binding form:
        // internal rotation predates key.meta and rewrites capability.key plus
        // data as one multi-file generation. Keeping key.meta only for external
        // custody avoids a crash window in which a stale internal binding would
        // reject both the old and replacement keys. External custody is the
        // mode that needs fail-closed binding metadata.
        let meta = self.root.join(crate::capability::KEY_META_FILE);
        if path_present(&meta)? {
            std::fs::remove_file(meta)?;
            sync_directory(&self.root)?;
        }
        *self.key_source.write().expect("key source lock poisoned") = KeySource::InVolume;
        Ok(())
    }

    /// Rotate the volume encryption key.
    ///
    /// Internal-key volumes use the original in-volume `.next`/`.prev`
    /// generation swap. External-key volumes use the same slab rewrite but
    /// coordinate the operator-owned key file and its sidecars through the
    /// non-secret `key.meta` binding. In both cases the rewrite covers every
    /// indexed chunk (including retained history), publishes dual decryption
    /// keys before changing placements, and retains the old key until the old
    /// slab generation is durably retired.
    pub fn rotate_encryption_key(&self) -> Result<()> {
        self.ensure_writable()?;
        if self
            .replication_coordinator
            .read()
            .expect("replication coordinator lock poisoned")
            .is_some()
        {
            return Err(Error::InvalidInput(
                "encryption-key rotation is unavailable while synchronous replication is installed; rotate the primary and replicas together offline".into(),
            ));
        }
        let _write_guard = self.mutation_guard()?;
        // WAL payloads are key-wrapped chunk bytes: materialize them into
        // slabs first so the copy-forward rewrite re-encrypts every copy and
        // no journal-resident payload is left under a retired key.
        {
            let mut journal = self.journal.lock().expect("journal lock poisoned");
            self.wal_backfill_locked(u64::MAX, &mut journal)?;
        }
        if self.uses_external_key() {
            self.rotate_external_encryption_key()
        } else {
            self.rotate_internal_encryption_key()
        }
    }

    /// Rewrite every indexed chunk into fresh slabs under `new_key`. The
    /// caller owns key-file staging; this helper owns cleanup of partially
    /// written replacement slabs when the rewrite itself fails.
    fn prepare_rotation_rewrite(&self, new_key: [u8; 32]) -> Result<RotationRewrite> {
        let indexed_chunks: Vec<(Hash, ChunkRef)> = self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .iter()
            .map(|(hash, chunk_ref)| (*hash, *chunk_ref))
            .collect();
        let old_slab_ids: Vec<u64> = self
            .slabs
            .read()
            .expect("slab lock poisoned")
            .keys()
            .copied()
            .collect();
        let mut new_slab_id = old_slab_ids.iter().max().copied().unwrap_or(0) + 1;
        let slab_dir = self.root.join("slabs");
        let mut placements: HashMap<Hash, ChunkRef> = HashMap::new();
        let mut new_files: BTreeMap<u64, Arc<File>> = BTreeMap::new();

        let rewrite_result = (|| {
            let mut current_file: Option<Arc<File>> = None;
            let mut current_id = 0u64;
            let mut current_len = SLAB_HEADER_LEN;
            for (hash, old_ref) in &indexed_chunks {
                let data = self.read_chunk_ref_bytes(hash, old_ref)?;
                let payload = encode_chunk_payload(&data, Some(&new_key))?;
                let entry_len = ENTRY_HEADER_LEN + payload.len() as u64;
                if current_file.is_none()
                    || (current_len + entry_len > MAX_SLAB_BYTES && current_len > SLAB_HEADER_LEN)
                {
                    if let Some(file) = &current_file {
                        file.sync_data()?;
                    }
                    current_id = new_slab_id;
                    new_slab_id += 1;
                    let file = create_slab(&slab_dir, current_id)?;
                    new_files.insert(current_id, file.clone());
                    current_file = Some(file);
                    current_len = SLAB_HEADER_LEN;
                }
                let header = encode_entry_header(hash, payload.len() as u32, ENTRY_VERSION_TAGGED);
                let file = current_file
                    .as_ref()
                    .expect("destination slab created above");
                append_vectored_at(file, &[&header, &payload[..]], current_len)?;
                placements.insert(
                    *hash,
                    ChunkRef {
                        slab_id: current_id,
                        offset: current_len,
                        len: payload.len() as u32,
                        compressed: true,
                    },
                );
                current_len += entry_len;
            }
            if let Some(file) = &current_file {
                file.sync_data()?;
            }
            Ok(())
        })();
        if let Err(error) = rewrite_result {
            for id in new_files.keys() {
                let _ = std::fs::remove_file(slab_path(&slab_dir, *id));
            }
            return Err(error);
        }

        // Empty volumes have no rewritten chunks but still need a fresh
        // active slab before the old slabs are retired.
        if new_files.is_empty() {
            let file = create_slab(&slab_dir, new_slab_id)?;
            new_files.insert(new_slab_id, file);
        }
        let mut new_end_offsets: BTreeMap<u64, u64> = BTreeMap::new();
        for chunk_ref in placements.values() {
            let end = chunk_ref.offset + ENTRY_HEADER_LEN + chunk_ref.len as u64;
            new_end_offsets
                .entry(chunk_ref.slab_id)
                .and_modify(|existing| *existing = (*existing).max(end))
                .or_insert(end);
        }
        File::open(&slab_dir)?.sync_all()?;
        Ok(RotationRewrite {
            placements,
            new_files,
            new_end_offsets,
            old_slab_ids,
        })
    }

    /// Publish a prepared rewrite in memory. Dual decryption keys are
    /// installed before placements change so readers can resolve either slab
    /// generation during the transition.
    fn publish_rotation_rewrite(&self, new_key: [u8; 32], rewrite: &RotationRewrite) {
        {
            let old_keys = self.enc_keys_snapshot();
            let mut keys = self.enc_keys.write().expect("enc key lock poisoned");
            let mut rotated = vec![new_key];
            for old_key in old_keys {
                if !rotated.contains(&old_key) {
                    rotated.push(old_key);
                }
            }
            *keys = rotated;
        }
        {
            let mut index = self.chunks.write().expect("chunk lock poisoned");
            for (hash, chunk_ref) in &rewrite.placements {
                index.insert(*hash, *chunk_ref);
            }
        }
        {
            let mut slabs = self.slabs.write().expect("slab lock poisoned");
            for (id, file) in &rewrite.new_files {
                slabs.insert(*id, file.clone());
            }
            let active_id = *rewrite
                .new_files
                .keys()
                .next_back()
                .expect("rotation always leaves a destination slab");
            let active_len = rewrite
                .new_end_offsets
                .get(&active_id)
                .copied()
                .unwrap_or(SLAB_HEADER_LEN);
            *self.active_slab.lock().expect("slab lock poisoned") = ActiveSlab {
                id: active_id,
                len: active_len,
                max_bytes: MAX_SLAB_BYTES,
            };
        }
    }

    /// Remove the pre-rotation slab generation after replacement key
    /// activation. Directory synchronization happens before callers retire
    /// the previous key, preserving the dual-key crash window until the old
    /// slab names are durablely gone.
    fn retire_rotation_slabs(&self, old_slab_ids: &[u64]) -> Result<()> {
        {
            let mut slabs = self.slabs.write().expect("slab lock poisoned");
            for id in old_slab_ids {
                slabs.remove(id);
            }
        }
        let slab_dir = self.root.join("slabs");
        for id in old_slab_ids {
            std::fs::remove_file(slab_path(&slab_dir, *id))?;
        }
        File::open(&slab_dir)?.sync_all()?;
        Ok(())
    }

    fn finish_rotation_key_material(&self, master_key: [u8; 32]) {
        *self
            .capability_master
            .write()
            .expect("capability key lock poisoned") = Some(master_key);
        let mut keys = self.enc_keys.write().expect("enc key lock poisoned");
        keys.truncate(1);
    }

    fn rotate_internal_encryption_key(&self) -> Result<()> {
        let root = &self.root;
        let key_path = root.join("capability.key");
        let next_path = root.join("capability.key.next");
        let prev_path = root.join("capability.key.prev");

        let canonical_bytes = self
            .capability_master
            .read()
            .expect("capability key lock poisoned")
            .ok_or_else(|| Error::InvalidInput("volume capability key is missing".into()))?;
        let next_exists = path_present(&next_path)?;
        let prev_exists = path_present(&prev_path)?;
        let previous_matches_canonical = prev_exists
            && crate::capability::read_capability_key_file(&prev_path)
                .map(|previous| previous == canonical_bytes)
                .unwrap_or(false);

        // Sidecar presence means an earlier rotation did not finish. Ordinary
        // pre-activation state (`.next`, with `.prev` absent or merely a copy
        // of the still-canonical key) resumes the staged replacement key. A
        // post-activation `.prev`, or a mixed double-interruption in which
        // `.prev` names an older load-bearing key, first normalizes every slab
        // back into the canonical encryption domain and retires the sidecars;
        // only a clean volume starts a fresh rotation below. That avoids
        // overwriting the only copy of a load-bearing `.prev` while
        // scan-preferred old slabs still depend on it.
        let mut normalize_only = false;
        let next_bytes = if next_exists {
            let staged = crate::capability::read_capability_key_file(&next_path)?;
            if prev_exists && !previous_matches_canonical {
                normalize_only = true;
                canonical_bytes
            } else {
                staged
            }
        } else if prev_exists {
            normalize_only = true;
            canonical_bytes
        } else {
            let mut generated = [0u8; 32];
            std::fs::File::open("/dev/urandom")?.read_exact(&mut generated)?;
            write_capability_key_overwrite(&next_path, &generated)?;
            sync_directory(root)?;
            generated
        };
        let new_key = derive_encryption_key(&next_bytes);

        let rewrite = match self.prepare_rotation_rewrite(new_key) {
            Ok(rewrite) => rewrite,
            Err(error) => {
                if !next_exists && !prev_exists {
                    let _ = std::fs::remove_file(&next_path);
                }
                return Err(error);
            }
        };
        self.publish_rotation_rewrite(new_key, &rewrite);

        if normalize_only {
            self.retire_rotation_slabs(&rewrite.old_slab_ids)?;
            let _ = std::fs::remove_file(&next_path);
            let _ = std::fs::remove_file(&prev_path);
            sync_directory(root)?;
            self.finish_rotation_key_material(canonical_bytes);
            return Ok(());
        }

        // Preserve the current key in `.prev` before atomically replacing
        // the canonical file. This avoids the older two-rename window in
        // which `capability.key` was missing even though `.prev` existed;
        // the fail-closed missing-key guard would correctly have refused a
        // writable recovery open in that state. Renaming `.next` over an
        // existing canonical key is atomic on Linux.
        write_capability_key_overwrite(&prev_path, &canonical_bytes)?;
        sync_directory(root)?;

        // Hold the cached-master write lock across activation so token
        // issuance cannot observe the old master after the canonical file
        // already changed.
        let mut master_guard = self
            .capability_master
            .write()
            .expect("capability key lock poisoned");
        std::fs::rename(&next_path, &key_path)?;
        volume_fault("key-activate-pre-dirsync");
        sync_directory(root)?;
        *master_guard = Some(next_bytes);
        drop(master_guard);

        self.retire_rotation_slabs(&rewrite.old_slab_ids)?;
        let _ = std::fs::remove_file(&prev_path);
        sync_directory(root)?;
        self.finish_rotation_key_material(next_bytes);
        Ok(())
    }

    fn rotate_external_encryption_key(&self) -> Result<()> {
        let key_path = match self
            .key_source
            .read()
            .expect("key source lock poisoned")
            .clone()
        {
            KeySource::External(path) => path,
            KeySource::InVolume => {
                return Err(Error::InvalidInput(
                    "external rotation requested for an internal-key volume".into(),
                ))
            }
        };
        let next_path = suffixed_path(&key_path, ".next");
        let prev_path = suffixed_path(&key_path, ".prev");
        let binding = crate::capability::read_key_binding(&self.root)?.ok_or_else(|| {
            Error::InvalidInput("external-key volume is missing key.meta binding".into())
        })?;
        if !binding.external {
            return Err(Error::InvalidInput(
                "key.meta does not describe an external-key volume".into(),
            ));
        }
        let main_key = crate::capability::read_capability_key_file(&key_path)?;
        let main_fp = crate::capability::key_fingerprint(&main_key);
        // A `.next` file can be orphaned only in the tiny window before its
        // fingerprint is published in key.meta; no slab can depend on it yet.
        // Remove that artifact instead of bricking a later retry. Once the
        // binding names a staged key, the file is load-bearing and mismatch
        // remains fail-closed.
        let main_is_bound_current =
            crate::capability::key_fingerprint_matches(&main_key, &binding.current);
        if path_present(&next_path)? && main_is_bound_current && binding.previous.is_none() {
            std::fs::remove_file(&next_path)?;
            sync_key_parent(&key_path)?;
        }
        let mut next_exists = path_present(&next_path)?;
        let prev_exists = path_present(&prev_path)?;
        if next_exists && prev_exists {
            let staged = crate::capability::read_capability_key_file(&next_path)?;
            if crate::capability::key_fingerprint(&staged) == main_fp {
                // Some crash/restore interleavings can leave the activation
                // rename visible while also preserving the source `.next` as a
                // duplicate of the new canonical key. That duplicate is not
                // load-bearing; discard it and use the post-activation resume
                // path below instead of bricking rotation as inconsistent.
                std::fs::remove_file(&next_path)?;
                sync_key_parent(&key_path)?;
                next_exists = false;
            }
        }

        // Reuse an interrupted pre-activation `.next` key instead of
        // generating another one: partial replacement slabs from the earlier
        // attempt may already be encrypted under it. A post-activation crash
        // (`.prev` without `.next`) resumes with the already active main key.
        let (next_bytes, preactivation) = if next_exists {
            let staged = crate::capability::read_capability_key_file(&next_path)?;
            let staged_matches_bound_previous = binding
                .previous
                .map(|previous| crate::capability::key_fingerprint_matches(&staged, &previous))
                .unwrap_or(false);
            if !main_is_bound_current || !staged_matches_bound_previous {
                return Err(Error::InvalidInput(
                    "interrupted external-key rotation has inconsistent key metadata; restore the key sidecars or key.meta before retrying".into(),
                ));
            }
            (staged, true)
        } else if prev_exists {
            let old_fp = if main_is_bound_current {
                binding.previous.ok_or_else(|| {
                    Error::InvalidInput(
                        "interrupted external-key rotation is missing its previous-key fingerprint"
                            .into(),
                    )
                })?
            } else if binding
                .previous
                .map(|previous| crate::capability::key_fingerprint_matches(&main_key, &previous))
                .unwrap_or(false)
            {
                // Crash after activating the new main key but before updating
                // key.meta: the old current fingerprint names the previous key.
                binding.current
            } else {
                return Err(Error::InvalidInput(
                    "external key file does not match the interrupted rotation binding".into(),
                ));
            };
            crate::capability::write_key_binding(
                &self.root,
                &crate::capability::KeyBinding {
                    external: true,
                    current: main_fp,
                    previous: Some(old_fp),
                },
            )?;
            (main_key, false)
        } else {
            if !main_is_bound_current {
                return Err(Error::InvalidInput(
                    "external key file does not match the volume key binding".into(),
                ));
            }
            // A leftover previous fingerprint with no sidecar is harmless
            // after successful old-slab retirement; normalize it before
            // starting the next generation.
            if binding.previous.is_some() {
                crate::capability::write_key_binding(
                    &self.root,
                    &crate::capability::KeyBinding {
                        external: true,
                        current: main_fp,
                        previous: None,
                    },
                )?;
            }
            let mut generated = [0u8; 32];
            std::fs::File::open("/dev/urandom")?.read_exact(&mut generated)?;
            write_capability_key_overwrite(&next_path, &generated)?;
            sync_key_parent(&key_path)?;
            let generated_fp = crate::capability::key_fingerprint(&generated);
            crate::capability::write_key_binding(
                &self.root,
                &crate::capability::KeyBinding {
                    external: true,
                    current: main_fp,
                    previous: Some(generated_fp),
                },
            )?;
            (generated, true)
        };

        let new_key = derive_encryption_key(&next_bytes);
        let rewrite = match self.prepare_rotation_rewrite(new_key) {
            Ok(rewrite) => rewrite,
            Err(error) => {
                if preactivation && !next_exists {
                    let _ = std::fs::remove_file(&next_path);
                }
                return Err(error);
            }
        };
        self.publish_rotation_rewrite(new_key, &rewrite);

        if preactivation {
            // Preserve the old key before atomically replacing the canonical
            // operator file. `.next` present means pre-activation; `.prev`
            // without `.next` means post-activation cleanup remains. Hold the
            // cached-master write lock across canonical activation so token
            // issuance cannot sign with the retired key in between.
            let mut master_guard = self
                .capability_master
                .write()
                .expect("capability key lock poisoned");
            write_capability_key_overwrite(&prev_path, &main_key)?;
            sync_key_parent(&key_path)?;
            std::fs::rename(&next_path, &key_path)?;
            sync_key_parent(&key_path)?;
            crate::capability::write_key_binding(
                &self.root,
                &crate::capability::KeyBinding {
                    external: true,
                    current: crate::capability::key_fingerprint(&next_bytes),
                    previous: Some(main_fp),
                },
            )?;
            *master_guard = Some(next_bytes);
        } else {
            *self
                .capability_master
                .write()
                .expect("capability key lock poisoned") = Some(next_bytes);
        }

        self.retire_rotation_slabs(&rewrite.old_slab_ids)?;
        let _ = std::fs::remove_file(&prev_path);
        sync_key_parent(&key_path)?;
        crate::capability::write_key_binding(
            &self.root,
            &crate::capability::KeyBinding {
                external: true,
                current: crate::capability::key_fingerprint(&next_bytes),
                previous: None,
            },
        )?;
        self.finish_rotation_key_material(next_bytes);
        Ok(())
    }

    /// Resolve a chunk hash to its stored bytes: a slab placement when one
    /// exists, otherwise the journal-resident WAL payload. Re-resolves once
    /// if copy-forward GC raced the first slab lookup.
    fn resolve_chunk(&self, hash: &Hash) -> Result<ResolvedChunk> {
        let chunk_ref = {
            self.chunks
                .read()
                .expect("chunk lock poisoned")
                .get(hash)
                .copied()
        };
        if let Some(chunk_ref) = chunk_ref {
            let file = {
                self.slabs
                    .read()
                    .expect("slab lock poisoned")
                    .get(&chunk_ref.slab_id)
                    .cloned()
            };
            if let Some(file) = file {
                return Ok(ResolvedChunk::Slab(file, chunk_ref));
            }
        }
        let pending = {
            self.pending_payloads
                .read()
                .expect("pending lock poisoned")
                .get(hash)
                .cloned()
        };
        if let Some(pending) = pending {
            return Ok(ResolvedChunk::Pending(pending.bytes));
        }
        let current = self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .get(hash)
            .copied()
            .ok_or_else(|| Error::MissingChunk(hex32(hash)))?;
        let file = self
            .slabs
            .read()
            .expect("slab lock poisoned")
            .get(&current.slab_id)
            .cloned()
            .ok_or_else(|| Error::MissingChunk(hex32(hash)))?;
        Ok(ResolvedChunk::Slab(file, current))
    }

    fn resolve_chunk_snap(snap: &ReadSnapshot, hash: &Hash) -> Result<ResolvedChunk> {
        if let Some(chunk_ref) = snap.chunks.get(hash).copied() {
            if let Some(file) = snap.slabs.get(&chunk_ref.slab_id).cloned() {
                return Ok(ResolvedChunk::Slab(file, chunk_ref));
            }
        }
        if let Some(pending) = snap.pending.get(hash) {
            return Ok(ResolvedChunk::Pending(pending.bytes.clone()));
        }
        Err(Error::MissingChunk(hex32(hash)))
    }

    /// Read many chunks, using batched io_uring reads in 64 MiB waves when
    /// available and dissolving to per-chunk positioned reads otherwise.
    /// Returned buffers are logical (decoded) chunk bytes in input order.
    #[cfg(test)]
    fn read_chunks_batched(&self, descs: &[ChunkDesc]) -> Result<Vec<Vec<u8>>> {
        let mut flat = Vec::with_capacity(descs.iter().map(|desc| desc.len as usize).sum());
        self.read_chunks_batched_into(descs, None, &mut flat)?;
        let mut offset = 0usize;
        let mut parts = Vec::with_capacity(descs.len());
        for desc in descs {
            let len = desc.len as usize;
            parts.push(flat[offset..offset + len].to_vec());
            offset += len;
        }
        Ok(parts)
    }

    fn read_chunks_batched_into(
        &self,
        descs: &[ChunkDesc],
        snap: Option<&ReadSnapshot>,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let timing = read_timing_enabled();
        let enc_keys = self.enc_keys_snapshot();
        let resolve_start = timing.then(Instant::now);
        let mut resolved: Vec<ResolvedChunk> = Vec::with_capacity(descs.len());
        for desc in descs {
            if let Some(cached) = self.verified_chunk_cache_get(&desc.hash) {
                resolved.push(ResolvedChunk::Cached(cached));
                if timing {
                    add_read_count(&READ_CACHE_HITS, 1);
                }
                continue;
            }
            if timing {
                add_read_count(&READ_CACHE_MISSES, 1);
            }
            resolved.push(match snap {
                Some(snap) => Self::resolve_chunk_snap(snap, &desc.hash)?,
                None => self.resolve_chunk(&desc.hash)?,
            });
        }
        add_read_timing(&READ_RESOLVE_NANOS, resolve_start);
        let mut start = 0usize;
        while start < descs.len() {
            match &resolved[start] {
                ResolvedChunk::Cached(cached) => {
                    if cached.len != descs[start].len as usize {
                        return Err(Error::MissingChunk(format!(
                            "{} (cached decoded length mismatch: cached {}, metadata {})",
                            hex32(&descs[start].hash),
                            cached.len,
                            descs[start].len
                        )));
                    }
                    if timing {
                        add_read_count(&READ_CHUNKS, 1);
                        add_read_count(&READ_LOGICAL_BYTES, cached.len);
                    }
                    push_read_output(out, cached.as_slice(), timing);
                    start += 1;
                    continue;
                }
                ResolvedChunk::Pending(_) => {
                    // Journal-resident payloads need no I/O: decode them
                    // through the portable path (in-memory, cheap) and keep
                    // output order.
                    let bytes =
                        self.read_chunk_part_with(&descs[start], 0, descs[start].len as u64, snap)?;
                    push_read_output(out, &bytes, timing);
                    start += 1;
                    continue;
                }
                ResolvedChunk::Slab(_, _) => {}
            }
            // Maximal run of slab-resident chunks, batched in 64 MiB waves.
            let mut end = start;
            let mut wave_bytes = 0usize;
            while end < descs.len() && (end == start || wave_bytes < 64 * 1024 * 1024) {
                let ResolvedChunk::Slab(_, chunk_ref) = &resolved[end] else {
                    break;
                };
                wave_bytes += chunk_ref.len as usize;
                end += 1;
            }
            let requests: Vec<(Arc<File>, u64, usize)> = resolved[start..end]
                .iter()
                .map(|chunk| match chunk {
                    ResolvedChunk::Slab(file, chunk_ref) => (
                        file.clone(),
                        chunk_ref.offset + ENTRY_HEADER_LEN,
                        chunk_ref.len as usize,
                    ),
                    ResolvedChunk::Pending(_) | ResolvedChunk::Cached(_) => {
                        unreachable!("run contains only slab chunks")
                    }
                })
                .collect();
            let io_start = timing.then(Instant::now);
            let batch = crate::uring::read_batch(&requests);
            add_read_timing(&READ_IO_NANOS, io_start);
            match batch? {
                Some(buffers) => {
                    if end - start >= PARALLEL_BATCH_DECODE_CHUNKS {
                        let decoded: Vec<Result<(usize, Vec<u8>)>> = descs[start..end]
                            .par_iter()
                            .zip(resolved[start..end].par_iter())
                            .zip(buffers.par_iter())
                            .map(|((desc, chunk), stored)| {
                                let ResolvedChunk::Slab(_, chunk_ref) = chunk else {
                                    unreachable!("run contains only slab chunks");
                                };
                                decode_stored_chunk_vec(desc, chunk_ref, stored, &enc_keys, timing)
                                    .map(|bytes| (chunk_ref.len as usize, bytes))
                            })
                            .collect();
                        for (desc, result) in descs[start..end].iter().zip(decoded) {
                            let (stored_len, bytes) = result?;
                            push_read_output(out, &bytes, timing);
                            if timing {
                                add_read_count(&READ_CHUNKS, 1);
                                add_read_count(&READ_STORED_BYTES, stored_len);
                                add_read_count(&READ_LOGICAL_BYTES, bytes.len());
                            }
                            self.verified_chunk_cache_insert(desc.hash, Arc::new(bytes));
                        }
                    } else {
                        for ((desc, chunk), stored) in descs[start..end]
                            .iter()
                            .zip(resolved[start..end].iter())
                            .zip(buffers.iter())
                        {
                            let ResolvedChunk::Slab(_, chunk_ref) = chunk else {
                                unreachable!("run contains only slab chunks");
                            };
                            let before = out.len();
                            let logical_len = push_stored_chunk_into(
                                out, desc, chunk_ref, stored, &enc_keys, timing,
                            )?;
                            self.verified_chunk_cache_insert(
                                desc.hash,
                                Arc::new(out[before..].to_vec()),
                            );
                            if timing {
                                add_read_count(&READ_CHUNKS, 1);
                                add_read_count(&READ_STORED_BYTES, chunk_ref.len as usize);
                                add_read_count(&READ_LOGICAL_BYTES, logical_len);
                            }
                        }
                    }
                }
                // io_uring unavailable mid-read: finish everything remaining
                // through the portable per-chunk path.
                None => break,
            }
            start = end;
        }
        for desc in &descs[start..] {
            let bytes = self.read_chunk_part_with(desc, 0, desc.len as u64, snap)?;
            push_read_output(out, &bytes, timing);
        }
        Ok(())
    }

    fn read_file_meta(&self, meta: &FileMeta) -> Result<Vec<u8>> {
        let timing = read_timing_enabled();
        if timing {
            add_read_count(&READ_CALLS, 1);
        }
        let mut out = Vec::with_capacity(meta.size as usize);
        self.read_chunks_batched_into(&meta.chunks, None, &mut out)?;
        if timing {
            print_read_timing();
        }
        Ok(out)
    }

    fn read_file_meta_snap(&self, snap: &ReadSnapshot, meta: &FileMeta) -> Result<Vec<u8>> {
        let timing = read_timing_enabled();
        if timing {
            add_read_count(&READ_CALLS, 1);
        }
        if let [desc] = meta.chunks.as_slice() {
            return self.read_chunk_part_snap(snap, desc, 0, desc.len as u64);
        }
        let mut out = Vec::with_capacity(meta.size as usize);
        self.read_chunks_batched_into(&meta.chunks, Some(snap), &mut out)?;
        if timing {
            print_read_timing();
        }
        Ok(out)
    }

    /// Read and authenticate one complete chunk from a concrete slab
    /// placement without requiring caller-supplied logical metadata. Key
    /// rotation needs this because historical/dead index entries do not have
    /// a current file metadata object from which to recover logical length.
    fn read_chunk_ref_bytes(&self, hash: &Hash, chunk_ref: &ChunkRef) -> Result<Vec<u8>> {
        let timing = read_timing_enabled();
        let file = {
            let slabs = self.slabs.read().expect("slab lock poisoned");
            slabs
                .get(&chunk_ref.slab_id)
                .cloned()
                .ok_or_else(|| Error::MissingChunk(hex32(hash)))?
        };
        let mut stored = vec![0u8; chunk_ref.len as usize];
        let io_start = timing.then(Instant::now);
        read_exact_at(&file, &mut stored, chunk_ref.offset + ENTRY_HEADER_LEN)?;
        add_read_timing(&READ_IO_NANOS, io_start);
        let bytes = if chunk_ref.compressed {
            let decode_start = timing.then(Instant::now);
            let decoded = decode_chunk_payload(
                &stored,
                chunk_ref.slab_id,
                chunk_ref.offset,
                &self.enc_keys_snapshot(),
            );
            add_read_timing(&READ_DECODE_NANOS, decode_start);
            decoded?
        } else {
            stored
        };
        let verify_start = timing.then(Instant::now);
        let verified = blake3::hash(&bytes).as_bytes() == hash;
        add_read_timing(&READ_VERIFY_NANOS, verify_start);
        if !verified {
            return Err(Error::CorruptSlab {
                slab_id: chunk_ref.slab_id,
                offset: chunk_ref.offset,
                reason: format!("{} (chunk hash mismatch after decode)", hex32(hash)),
            });
        }
        self.verified_chunk_cache_insert(*hash, Arc::new(bytes.clone()));
        if timing {
            add_read_count(&READ_CHUNKS, 1);
            add_read_count(&READ_STORED_BYTES, chunk_ref.len as usize);
            add_read_count(&READ_LOGICAL_BYTES, bytes.len());
        }
        Ok(bytes)
    }

    fn read_chunk(&self, desc: &ChunkDesc) -> Result<Vec<u8>> {
        self.read_chunk_part(desc, 0, desc.len as u64)
    }

    pub(crate) fn read_chunk_part(
        &self,
        desc: &ChunkDesc,
        start: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        self.read_chunk_part_with(desc, start, len, None)
    }

    pub(crate) fn read_chunk_part_snap(
        &self,
        snap: &ReadSnapshot,
        desc: &ChunkDesc,
        start: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        self.read_chunk_part_with(desc, start, len, Some(snap))
    }

    fn verified_chunk_cache_get(&self, hash: &Hash) -> Option<VerifiedChunk> {
        self.verified_chunks
            .lock()
            .expect("verified chunk cache lock poisoned")
            .get(hash)
    }

    fn verified_chunk_cache_insert(&self, hash: Hash, bytes: Arc<Vec<u8>>) {
        let len = bytes.len();
        self.verified_chunks
            .lock()
            .expect("verified chunk cache lock poisoned")
            .insert(hash, bytes, 0, len);
    }

    /// Serve a range from plaintext that has already passed whole-chunk
    /// verification. The shared allocation is published in the verified
    /// cache for full and partial reads alike, so a repeated read (including
    /// after reopen) avoids the decode/verify path entirely.
    fn serve_verified_chunk_part(
        &self,
        desc: &ChunkDesc,
        start: u64,
        len: u64,
        decoded: Vec<u8>,
    ) -> Vec<u8> {
        let decoded = Arc::new(decoded);
        self.verified_chunk_cache_insert(desc.hash, decoded.clone());
        if len == desc.len as u64 {
            return (*decoded).clone();
        }
        decoded[start as usize..(start + len) as usize].to_vec()
    }

    fn read_chunk_part_with(
        &self,
        desc: &ChunkDesc,
        start: u64,
        len: u64,
        snap: Option<&ReadSnapshot>,
    ) -> Result<Vec<u8>> {
        let timing = read_timing_enabled();
        if start + len > desc.len as u64 {
            return Err(Error::RangeOutOfBounds {
                offset: start,
                end: start + len,
                len: desc.len as u64,
            });
        }
        if let Some(cached) = self.verified_chunk_cache_get(&desc.hash) {
            if cached.len != desc.len as usize {
                return Err(Error::MissingChunk(format!(
                    "{} (cached decoded length mismatch: cached {}, metadata {})",
                    hex32(&desc.hash),
                    cached.len,
                    desc.len
                )));
            }
            let cached = cached.as_slice();
            if timing {
                add_read_count(&READ_CHUNKS, 1);
                add_read_count(&READ_LOGICAL_BYTES, len as usize);
                add_read_count(&READ_CACHE_HITS, 1);
            }
            return Ok(cached[start as usize..(start + len) as usize].to_vec());
        }
        if timing {
            add_read_count(&READ_CACHE_MISSES, 1);
        }
        let resolve_start = timing.then(Instant::now);
        let resolved = match snap {
            Some(snap) => Self::resolve_chunk_snap(snap, &desc.hash)?,
            None => self.resolve_chunk(&desc.hash)?,
        };
        add_read_timing(&READ_RESOLVE_NANOS, resolve_start);
        let (file, chunk_ref) = match resolved {
            ResolvedChunk::Slab(file, chunk_ref) => (file, chunk_ref),
            ResolvedChunk::Cached(_) => unreachable!("resolved chunks are never cached"),
            ResolvedChunk::Pending(bytes) => {
                // Journal-resident payload: same tagged decode + whole-chunk
                // verification as a slab entry, with no slab placement to
                // name in an error.
                let decode_start = timing.then(Instant::now);
                let decoded = decode_chunk_payload(&bytes, 0, 0, &self.enc_keys_snapshot());
                add_read_timing(&READ_DECODE_NANOS, decode_start);
                let decoded = decoded?;
                if decoded.len() != desc.len as usize {
                    return Err(Error::MissingChunk(format!(
                        "{} (decoded length mismatch: decoded {}, metadata {})",
                        hex32(&desc.hash),
                        decoded.len(),
                        desc.len
                    )));
                }
                let verify_start = timing.then(Instant::now);
                let verified = blake3::hash(&decoded).as_bytes() == &desc.hash;
                add_read_timing(&READ_VERIFY_NANOS, verify_start);
                if !verified {
                    return Err(Error::CorruptJournal(format!(
                        "journal-resident chunk {} does not hash to its descriptor",
                        hex32(&desc.hash)
                    )));
                }
                let out = self.serve_verified_chunk_part(desc, start, len, decoded);
                if timing {
                    add_read_count(&READ_CHUNKS, 1);
                    add_read_count(&READ_LOGICAL_BYTES, out.len());
                }
                return Ok(out);
            }
        };
        if !chunk_ref.compressed {
            if chunk_ref.len != desc.len {
                return Err(Error::MissingChunk(format!(
                    "{} (length mismatch: index {}, metadata {})",
                    hex32(&desc.hash),
                    chunk_ref.len,
                    desc.len
                )));
            }
            // The content hash covers the whole chunk, so a partial read
            // still has to verify the chunk it slices: read the full stored
            // entry and check it before serving any range. Legacy v1
            // entries land here — this was previously the only read path
            // that never verified content at all.
            let mut bytes = bufpool::take(chunk_ref.len as usize);
            // SAFETY: `read_exact_at` overwrites every byte before the
            // buffer is read; on error it is recycled without being read.
            unsafe { bufpool::extend_len(&mut bytes, chunk_ref.len as usize) };
            let io_start = timing.then(Instant::now);
            let io_result = read_exact_at(&file, &mut bytes, chunk_ref.offset + ENTRY_HEADER_LEN);
            add_read_timing(&READ_IO_NANOS, io_start);
            if let Err(error) = io_result {
                bufpool::put(bytes);
                return Err(error.into());
            }
            let verify_start = timing.then(Instant::now);
            let verified = blake3::hash(&bytes).as_bytes() == &desc.hash;
            add_read_timing(&READ_VERIFY_NANOS, verify_start);
            if !verified {
                return Err(Error::CorruptSlab {
                    slab_id: chunk_ref.slab_id,
                    offset: chunk_ref.offset,
                    reason: format!("{} (chunk hash mismatch)", hex32(&desc.hash)),
                });
            }
            let out = self.serve_verified_chunk_part(desc, start, len, bytes);
            if timing {
                add_read_count(&READ_CHUNKS, 1);
                add_read_count(&READ_STORED_BYTES, chunk_ref.len as usize);
                add_read_count(&READ_LOGICAL_BYTES, out.len());
            }
            return Ok(out);
        }
        // Tagged entries decode the whole chunk (at most one maximum-size
        // chunk) and slice out the requested logical range.
        let mut stored = bufpool::take(chunk_ref.len as usize);
        // SAFETY: `read_exact_at` overwrites every byte before the buffer
        // is read; on error the buffer is recycled without being read.
        unsafe { bufpool::extend_len(&mut stored, chunk_ref.len as usize) };
        let io_start = timing.then(Instant::now);
        let io_result = read_exact_at(&file, &mut stored, chunk_ref.offset + ENTRY_HEADER_LEN);
        add_read_timing(&READ_IO_NANOS, io_start);
        if let Err(error) = io_result {
            bufpool::put(stored);
            return Err(error.into());
        }
        let decode_start = timing.then(Instant::now);
        let decoded = decode_chunk_payload(
            &stored,
            chunk_ref.slab_id,
            chunk_ref.offset,
            &self.enc_keys_snapshot(),
        );
        add_read_timing(&READ_DECODE_NANOS, decode_start);
        bufpool::put(stored);
        let decoded = decoded?;
        if decoded.len() != desc.len as usize {
            return Err(Error::MissingChunk(format!(
                "{} (decoded length mismatch: decoded {}, metadata {})",
                hex32(&desc.hash),
                decoded.len(),
                desc.len
            )));
        }
        // The whole chunk is decoded either way, so a partial read verifies
        // the decoded content against its declared hash before slicing.
        let verify_start = timing.then(Instant::now);
        let verified = blake3::hash(&decoded).as_bytes() == &desc.hash;
        add_read_timing(&READ_VERIFY_NANOS, verify_start);
        if !verified {
            return Err(Error::CorruptSlab {
                slab_id: chunk_ref.slab_id,
                offset: chunk_ref.offset,
                reason: format!("{} (chunk hash mismatch after decode)", hex32(&desc.hash)),
            });
        }
        let out = self.serve_verified_chunk_part(desc, start, len, decoded);
        if timing {
            add_read_count(&READ_CHUNKS, 1);
            add_read_count(&READ_STORED_BYTES, chunk_ref.len as usize);
            add_read_count(&READ_LOGICAL_BYTES, out.len());
        }
        Ok(out)
    }

    fn ingest_reader(
        &self,
        reader: &mut dyn Read,
        durability: Durability,
        touched_slabs: &mut BTreeMap<u64, Arc<File>>,
        wal: &mut WalCollector,
        wal_enabled: bool,
    ) -> Result<(u64, Vec<ChunkDesc>)> {
        let mut chunker = StreamingChunker::new();
        let mut chunk_descs = Vec::new();
        let mut size = 0u64;
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let read = reader.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            for chunk in chunker.push(&buffer[..read]) {
                size += chunk.len() as u64;
                chunk_descs.push(self.ingest_stream_chunk(
                    &chunk,
                    durability,
                    touched_slabs,
                    wal,
                    wal_enabled,
                )?);
            }
        }
        if let Some(chunk) = chunker.finish() {
            size += chunk.len() as u64;
            chunk_descs.push(self.ingest_stream_chunk(
                &chunk,
                durability,
                touched_slabs,
                wal,
                wal_enabled,
            )?);
        }
        Ok((size, chunk_descs))
    }

    fn ingest_stream_chunk(
        &self,
        data: &[u8],
        durability: Durability,
        touched_slabs: &mut BTreeMap<u64, Arc<File>>,
        wal: &mut WalCollector,
        wal_enabled: bool,
    ) -> Result<ChunkDesc> {
        let hash = *blake3::hash(data).as_bytes();
        let len = data.len() as u32;
        if self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .contains_key(&hash)
            || self
                .pending_payloads
                .read()
                .expect("pending lock poisoned")
                .contains_key(&hash)
            || wal.contains(&hash)
        {
            return Ok(ChunkDesc { hash, len });
        }

        let payload = encode_chunk_payload(data, self.primary_enc_key().as_ref())?;
        let entry_len = ENTRY_HEADER_LEN + payload.len() as u64;
        let mut payload = payload;
        if wal_enabled && entry_len <= WAL_MAX_INLINE as u64 {
            match wal.try_insert(hash, payload) {
                Ok(()) => return Ok(ChunkDesc { hash, len }),
                Err(returned) => payload = returned,
            }
        }
        let mut active = self.active_slab.lock().expect("slab lock poisoned");
        // Physical-ceiling gate before this entry (and any rotation it
        // forces) is written. Earlier chunks of a streaming file may
        // already be written when a later chunk refuses; they remain
        // indexed-but-unreferenced orphans, counted by `physical_usage`
        // until GC reclaims their slab. See `set_physical_limit`.
        let rotation_bytes = if active.len + entry_len > active.max_bytes {
            SLAB_HEADER_LEN
        } else {
            0
        };
        self.check_physical_ceiling(entry_len + rotation_bytes, "volume")?;
        if active.len + entry_len > active.max_bytes {
            self.rotate_active_slab(&mut active)?;
        }
        let slab_id = active.id;
        let offset = active.len;
        let file = self
            .slabs
            .read()
            .expect("slab lock poisoned")
            .get(&slab_id)
            .cloned()
            .ok_or_else(|| Error::CorruptSlab {
                slab_id,
                offset: 0,
                reason: "active slab missing".into(),
            })?;
        let header = encode_entry_header(&hash, payload.len() as u32, ENTRY_VERSION_TAGGED);
        append_vectored_at(&file, &[&header, &payload[..]], active.len)?;
        active.len += entry_len;
        touched_slabs.insert(slab_id, file);
        self.chunks.write().expect("chunk lock poisoned").insert(
            hash,
            ChunkRef {
                slab_id,
                offset,
                len: payload.len() as u32,
                compressed: true,
            },
        );
        let _ = durability;
        Ok(ChunkDesc { hash, len })
    }

    /// Write every chunk this commit introduces that is neither slab-resident
    /// nor already journal-resident, routing by stored-entry size: entries at
    /// or below `WAL_MAX_INLINE` ride the returned collector into the commit's
    /// `CommitGroupV2` journal record (one fdatasync covers payload + commit),
    /// larger entries keep the slab-first ordering. Bundled chunks are
    /// recorded dirty for the covering sync-group round exactly as before.
    fn append_missing_chunks(
        &self,
        prepared: &[&crate::chunker::PreparedFile],
        route_wal: bool,
    ) -> Result<WalCollector> {
        let wal_enabled = route_wal
            && self
                .journal
                .lock()
                .expect("journal lock poisoned")
                .is_journal2();
        let mut seen = HashSet::new();
        let mut missing: Vec<(&crate::chunker::PreparedFile, &PreparedChunk)> = Vec::new();
        {
            let index = self.chunks.read().expect("chunk lock poisoned");
            let pending = self.pending_payloads.read().expect("pending lock poisoned");
            for file in prepared {
                for chunk in &file.chunks {
                    if seen.insert(chunk.hash)
                        && !index.contains_key(&chunk.hash)
                        && !pending.contains_key(&chunk.hash)
                    {
                        missing.push((*file, chunk));
                    }
                }
            }
        }
        let mut wal = WalCollector::new();
        if missing.is_empty() {
            return Ok(wal);
        }

        // New chunks have already been hashed from plaintext we still own.
        // Publish each chunk in the verified cache before encoding:
        // immediate read-after-write then avoids a redundant
        // decrypt/decompress/hash pass without weakening the whole-chunk
        // verification rule (the hash was computed from these exact bytes).
        // Chunks of small file buffers share the prepared Arc rather than
        // copying slice-by-slice; larger files copy so a single cached slice
        // cannot pin a big buffer outside the cache budget.
        let append_cpu_scan_done = cpu_if(crate::slab::encode_timing_enabled());
        let missing_bytes_for_route = missing
            .iter()
            .map(|(_, chunk)| chunk.len as u64)
            .sum::<u64>();
        // Large chunks cannot fit the WAL even before tagged-payload
        // overhead. Pipeline their independent encryption with bounded slab
        // groups so the cipher and positioned-write phases overlap; small
        // chunks keep the WAL-inline fast path below.
        let pipeline_slabs = missing_bytes_for_route >= 4 * 1024 * 1024
            && missing
                .iter()
                .all(|(_, chunk)| chunk.len as usize > WAL_MAX_INLINE);
        // In the pipelined path producers publish their own cache entries as
        // they encode, so the copies overlap encryption instead of serializing
        // ahead of it. The WAL-inline path keeps the upfront pass below.
        if !pipeline_slabs {
            let prepop_timing = crate::slab::encode_timing_enabled();
            let prepop_cpu0 = prepop_timing.then(thread_cpu_seconds);
            let prepop_start = prepop_timing.then(Instant::now);
            let mut cache = self
                .verified_chunks
                .lock()
                .expect("verified chunk cache lock poisoned");
            for (file, chunk) in &missing {
                if file.data.len() <= SHARED_CACHE_BUFFER_BYTES {
                    cache.insert(
                        chunk.hash,
                        Arc::clone(&file.data),
                        chunk.start,
                        chunk.len as usize,
                    );
                    continue;
                }
                let chunk_bytes = chunk.bytes(file);
                cache.insert(
                    chunk.hash,
                    Arc::new(chunk_bytes.to_vec()),
                    0,
                    chunk_bytes.len(),
                );
            }
            drop(cache);
            if let Some(start) = prepop_start {
                PIPE_PREPOP_NANOS.fetch_add(
                    start.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                eprintln!(
                    "banyan prepop detail: wall={:?} cpu={:.1}ms",
                    start.elapsed(),
                    (thread_cpu_seconds() - prepop_cpu0.unwrap_or(0.0)) * 1000.0,
                );
            }
        }
        let append_cpu_prepop_done = cpu_if(crate::slab::encode_timing_enabled());

        let enc_key = self.primary_enc_key();
        let timing = crate::slab::encode_timing_enabled();
        if pipeline_slabs {
            let pipeline_start = timing.then(Instant::now);
            let pipeline_cpu0 = cpu_if(timing);
            self.append_missing_slabs_pipelined(&missing, enc_key.as_ref())?;
            if timing {
                eprintln!(
                    "banyan append detail: missing={} prepop_cpu={:.1}ms pipeline_cpu={:.1}ms pipeline_wall={:?}",
                    missing.len(),
                    (append_cpu_prepop_done - append_cpu_scan_done) * 1000.0,
                    (cpu_if(timing) - pipeline_cpu0) * 1000.0,
                    pipeline_start
                        .map(|start| start.elapsed())
                        .unwrap_or_default()
                );
            }
            return Ok(wal);
        }

        // Encode tagged payloads once; routing below uses stored
        // (compressed) lengths so placements match bytes actually written.
        // Compression and encryption are CPU-bound and independent per
        // content-addressed chunk. Keep the output order stable while fanning
        // the encoder out; journal byte layout does not depend on completion order.
        let encode_before = crate::slab::encode_timing_snapshot();
        let encode_wall_start = timing.then(Instant::now);
        let encoded: Vec<Result<Vec<u8>>> = missing
            .par_iter()
            .map(|(file, chunk)| encode_chunk_payload(chunk.bytes(file), enc_key.as_ref()))
            .collect();
        let encode_after = crate::slab::encode_timing_snapshot();
        if timing {
            let encode_wall = encode_wall_start.map(|start| start.elapsed());
            let nanos = |after: u64, before: u64| {
                std::time::Duration::from_nanos(after.saturating_sub(before))
            };
            eprintln!(
                "banyan encode detail: calls={} probe={:?} full_compress={:?} random={:?} crypt={:?} setup={:?} total={:?}",
                encode_after.6.saturating_sub(encode_before.6),
                nanos(encode_after.0, encode_before.0),
                nanos(encode_after.1, encode_before.1),
                nanos(encode_after.2, encode_before.2),
                nanos(encode_after.3, encode_before.3),
                nanos(encode_after.4, encode_before.4),
                nanos(encode_after.5, encode_before.5),
            );
            eprintln!(
                "banyan append detail: missing={} encode_wall={:?}",
                encode_after.6.saturating_sub(encode_before.6),
                encode_wall.unwrap_or_default()
            );
        }
        let payloads: Vec<Vec<u8>> = encoded.into_iter().collect::<Result<Vec<_>>>()?;

        let mut slab_entries: Vec<(Hash, Vec<u8>)> = Vec::new();
        for ((_, chunk), payload) in missing.into_iter().zip(payloads) {
            let entry_len = ENTRY_HEADER_LEN as usize + payload.len();
            if wal_enabled && entry_len <= WAL_MAX_INLINE {
                match wal.try_insert(chunk.hash, payload) {
                    Ok(()) => continue,
                    Err(payload) => slab_entries.push((chunk.hash, payload)),
                }
            } else {
                slab_entries.push((chunk.hash, payload));
            }
        }

        let slab_write_start = timing.then(Instant::now);
        if !slab_entries.is_empty() {
            // Physical-ceiling gate before any slab byte is written.
            // WAL-routed payloads are excluded here: they land in the
            // journal frame, whose exact size the journal gate charges.
            // The rotation allowance is a conservative upper bound (one
            // 16-byte slab header per entry; entries are far below the
            // 1 GiB slab cap, so real rotations are rarer).
            let slab_bytes: u64 = slab_entries.iter().fold(0u64, |sum, (_, payload)| {
                sum.saturating_add(ENTRY_HEADER_LEN + payload.len() as u64)
            });
            let rotation_allowance = (slab_entries.len() as u64)
                .saturating_add(1)
                .saturating_mul(SLAB_HEADER_LEN);
            self.check_physical_ceiling(slab_bytes.saturating_add(rotation_allowance), "volume")?;
            let mut active = self.active_slab.lock().expect("slab lock poisoned");
            let mut placements = Vec::with_capacity(slab_entries.len());
            let mut start = 0usize;

            while start < slab_entries.len() {
                let mut end = start;
                let mut group_bytes = 0u64;
                while end < slab_entries.len() {
                    let entry_len = ENTRY_HEADER_LEN + slab_entries[end].1.len() as u64;
                    if active.len + group_bytes + entry_len > active.max_bytes {
                        break;
                    }
                    group_bytes += entry_len;
                    end += 1;
                }

                if end == start {
                    if active.len == SLAB_HEADER_LEN {
                        return Err(Error::CorruptSlab {
                            slab_id: active.id,
                            offset: active.len,
                            reason: "chunk entry exceeds maximum slab capacity".into(),
                        });
                    }
                    self.rotate_active_slab(&mut active)?;
                    continue;
                }

                self.append_chunk_group(
                    active.id,
                    &slab_entries[start..end],
                    active.len,
                    false,
                    &mut placements,
                )?;
                active.len += group_bytes;
                start = end;
            }

            volume_fault("commit-slab-written");

            // Slab fdatasyncs are deferred to the sync-group round covering
            // this commit's journal event: record every touched slab after its
            // writes and before the journal append so the flusher's
            // length-then-dirty snapshot always observes a completed set. This
            // marker still denotes the boundary "slab writes issued, journal
            // not yet appended" — a crash here leaves the commit absent
            // regardless of whether the deferred fsync has landed.
            self.mark_slabs_dirty(placements.iter().map(|(_, r)| r.slab_id));

            volume_fault("commit-slab-synced");

            let mut index = self.chunks.write().expect("chunk lock poisoned");
            for (hash, chunk_ref) in placements {
                index.insert(hash, chunk_ref);
            }
        }
        if timing {
            eprintln!(
                "banyan append detail: slab_wall={:?}",
                slab_write_start
                    .map(|start| start.elapsed())
                    .unwrap_or_default()
            );
        }
        Ok(wal)
    }

    /// Encode large slab-bound chunks on the Rayon pool while a bounded
    /// channel feeds completed payloads into slab groups. Sending whichever
    /// encode finishes first is safe: placements are content-addressed, and
    /// every group independently preserves body-before-magic ordering. The
    /// channel bounds in-memory ciphertext while allowing encryption and I/O
    /// to overlap instead of serializing two full passes.
    fn append_missing_slabs_pipelined(
        &self,
        missing: &[(&crate::chunker::PreparedFile, &PreparedChunk)],
        enc_key: Option<&[u8; 32]>,
    ) -> Result<()> {
        const PIPELINE_GROUP_BYTES: u64 = 16 * 1024 * 1024;
        const PIPELINE_CHANNEL_ENTRIES: usize = 32;

        let mut active = self.active_slab.lock().expect("slab lock poisoned");
        let mut placements = Vec::with_capacity(missing.len());
        let (sender, receiver) =
            std::sync::mpsc::sync_channel::<Result<(Hash, Vec<u8>)>>(PIPELINE_CHANNEL_ENTRIES);
        let mut pipeline_error: Option<Error> = None;

        std::thread::scope(|scope| {
            let worker_cap = std::env::var("BANYAN_PIPELINE_WORKERS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(6);
            let workers = rayon::current_num_threads()
                .min(worker_cap)
                .min(missing.len())
                .max(1);
            let worker_len = missing.len().div_ceil(workers);
            for worker_start in (0..missing.len()).step_by(worker_len) {
                let worker_end = (worker_start + worker_len).min(missing.len());
                let worker = &missing[worker_start..worker_end];
                let worker_sender = sender.clone();
                scope.spawn(move || {
                    for (file, chunk) in worker {
                        let pipe_timing = crate::slab::encode_timing_enabled();
                        let chunk_bytes = chunk.bytes(file);
                        {
                            // Publish verified plaintext for immediate
                            // read-after-write inside the producing thread:
                            // the work overlaps sibling encryptions instead of
                            // serializing ahead of the pipeline. The hash was
                            // computed from these exact bytes, so the cache's
                            // whole-chunk verification rule is unchanged.
                            // When the chunk spans the whole prepared file
                            // buffer, share the existing Arc instead of
                            // copying: physical and accounted memory stay
                            // identical, so the cache bound is undistorted.
                            let mut cache = self
                                .verified_chunks
                                .lock()
                                .expect("verified chunk cache lock poisoned");
                            if file.data.len() <= SHARED_CACHE_BUFFER_BYTES {
                                // Small file buffers are shared with the
                                // cache instead of copied: the pin is bounded
                                // by the file size and every chunk of the
                                // file would be inserted in the same batch
                                // anyway, so copying slice-by-slice would
                                // multiply allocation churn without buying
                                // any memory back.
                                cache.insert(
                                    chunk.hash,
                                    Arc::clone(&file.data),
                                    chunk.start,
                                    chunk.len as usize,
                                );
                            } else {
                                let cached_len = chunk_bytes.len();
                                cache.insert(
                                    chunk.hash,
                                    Arc::new(chunk_bytes.to_vec()),
                                    0,
                                    cached_len,
                                );
                            }
                        }
                        let encode_cpu0 = pipe_timing.then(thread_cpu_seconds);
                        let encoded = encode_chunk_payload(chunk_bytes, enc_key)
                            .map(|payload| (chunk.hash, payload));
                        if let Some(cpu0) = encode_cpu0 {
                            PIPE_ENCODE_NANOS.fetch_add(
                                ((thread_cpu_seconds() - cpu0) * 1e9) as u64,
                                std::sync::atomic::Ordering::Relaxed,
                            );
                        }
                        let send_start = pipe_timing.then(Instant::now);
                        let _ = worker_sender.send(encoded);
                        if let Some(start) = send_start {
                            PIPE_SEND_NANOS.fetch_add(
                                start.elapsed().as_nanos() as u64,
                                std::sync::atomic::Ordering::Relaxed,
                            );
                        }
                    }
                });
            }
            drop(sender);

            let pipe_timing = crate::slab::encode_timing_enabled();
            let mut group: Vec<(Hash, Vec<u8>)> = Vec::new();
            let mut group_bytes = 0u64;
            // Groups write concurrently: placement (slab choice and offset
            // allocation) is serialized here in the receiver, but the
            // positioned writes of disjoint groups are independent, so the
            // write itself is handed to a scoped worker. The crash-ordering
            // invariant is internal to each group — its magics publish only
            // after its own bodies complete — and groups never share a byte
            // range, so overlapping them cannot interleave body and magic
            // bytes within an entry. Inflight writes are bounded so payload
            // memory stays within a few group sizes.
            let inflight_writes = std::env::var("BANYAN_INFLIGHT_WRITES")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(3)
                .max(1);
            type WriteTask<'a> = std::thread::ScopedJoinHandle<'a, Result<Vec<(Hash, ChunkRef)>>>;
            let mut write_tasks: Vec<WriteTask<'_>> = Vec::new();
            // A macro rather than a closure: scoped-thread lifetimes are
            // lexical, so the spawn must expand inline at the flush sites.
            macro_rules! flush_group {
                ($active:ident, $group:ident, $write_tasks:ident, $placements:ident, $pipeline_error:ident, $scope:ident) => {{
                    if $group.is_empty() || $pipeline_error.is_some() {
                        $group.clear();
                    } else {
                        let bytes = $group.iter().fold(0u64, |sum, (_, payload)| {
                            sum + ENTRY_HEADER_LEN + payload.len() as u64
                        });
                        match self.place_slab_group(&mut $active, bytes) {
                            Ok((slab_id, start_offset)) => {
                                while $write_tasks.len() >= inflight_writes {
                                    let oldest = $write_tasks.remove(0);
                                    match oldest.join() {
                                        Ok(Ok(mut task_placements)) => {
                                            $placements.append(&mut task_placements)
                                        }
                                        Ok(Err(error)) => {
                                            if $pipeline_error.is_none() {
                                                $pipeline_error = Some(error);
                                            }
                                        }
                                        Err(_) => {
                                            if $pipeline_error.is_none() {
                                                $pipeline_error = Some(Error::InvalidInput(
                                                    "slab writer task panicked".into(),
                                                ));
                                            }
                                        }
                                    }
                                }
                                let entries = std::mem::take(&mut $group);
                                let pipe_timing = crate::slab::encode_timing_enabled();
                                $write_tasks.push($scope.spawn(move || {
                                    let write_cpu0 = pipe_timing.then(thread_cpu_seconds);
                                    let mut task_placements = Vec::with_capacity(entries.len());
                                    let result = self.append_chunk_group(
                                        slab_id,
                                        &entries,
                                        start_offset,
                                        false,
                                        &mut task_placements,
                                    );
                                    if let Some(cpu0) = write_cpu0 {
                                        PIPE_WRITE_NANOS.fetch_add(
                                            ((thread_cpu_seconds() - cpu0) * 1e9) as u64,
                                            std::sync::atomic::Ordering::Relaxed,
                                        );
                                    }
                                    result.map(|()| task_placements)
                                }));
                            }
                            Err(error) => {
                                $pipeline_error = Some(error);
                                $group.clear();
                            }
                        }
                    }
                }};
            }
            loop {
                let recv_start = pipe_timing.then(Instant::now);
                let received = receiver.recv();
                if let Some(start) = recv_start {
                    PIPE_RECV_NANOS.fetch_add(
                        start.elapsed().as_nanos() as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                }
                let Ok(result) = received else { break };
                if pipeline_error.is_some() {
                    continue;
                }
                let (hash, payload) = match result {
                    Ok(entry) => entry,
                    Err(error) => {
                        pipeline_error = Some(error);
                        continue;
                    }
                };
                let entry_len = ENTRY_HEADER_LEN + payload.len() as u64;
                if !group.is_empty() && group_bytes + entry_len > PIPELINE_GROUP_BYTES {
                    flush_group!(
                        active,
                        group,
                        write_tasks,
                        placements,
                        pipeline_error,
                        scope
                    );
                    group_bytes = 0;
                }
                group.push((hash, payload));
                group_bytes += entry_len;
                if group_bytes >= PIPELINE_GROUP_BYTES {
                    flush_group!(
                        active,
                        group,
                        write_tasks,
                        placements,
                        pipeline_error,
                        scope
                    );
                    group_bytes = 0;
                }
            }
            flush_group!(
                active,
                group,
                write_tasks,
                placements,
                pipeline_error,
                scope
            );
            for task in write_tasks {
                match task.join() {
                    Ok(Ok(mut task_placements)) => placements.append(&mut task_placements),
                    Ok(Err(error)) => {
                        if pipeline_error.is_none() {
                            pipeline_error = Some(error);
                        }
                    }
                    Err(_) => {
                        if pipeline_error.is_none() {
                            pipeline_error =
                                Some(Error::InvalidInput("slab writer task panicked".into()));
                        }
                    }
                }
            }
        });
        if let Some(error) = pipeline_error {
            return Err(error);
        }

        volume_fault("commit-slab-written");

        if crate::slab::encode_timing_enabled() {
            use std::sync::atomic::Ordering::Relaxed;
            {
                let snap = crate::slab::encode_timing_snapshot();
                eprintln!(
                    "banyan encode breakdown: probe={:?} compress={:?} random={:?} crypt={:?} setup={:?} total={:?} calls={}",
                    std::time::Duration::from_nanos(snap.0),
                    std::time::Duration::from_nanos(snap.1),
                    std::time::Duration::from_nanos(snap.2),
                    std::time::Duration::from_nanos(snap.3),
                    std::time::Duration::from_nanos(snap.4),
                    std::time::Duration::from_nanos(snap.5),
                    snap.6,
                );
            }
            eprintln!(
                "banyan pipeline detail: encode={:?} send={:?} recvwait={:?} groupwrite={:?}",
                std::time::Duration::from_nanos(PIPE_ENCODE_NANOS.swap(0, Relaxed)),
                std::time::Duration::from_nanos(PIPE_SEND_NANOS.swap(0, Relaxed)),
                std::time::Duration::from_nanos(PIPE_RECV_NANOS.swap(0, Relaxed)),
                std::time::Duration::from_nanos(PIPE_WRITE_NANOS.swap(0, Relaxed)),
            );
        }

        // Slab fdatasyncs are deferred to the sync-group round covering this
        // commit's journal event, exactly as in the non-pipelined path.
        self.mark_slabs_dirty(placements.iter().map(|(_, r)| r.slab_id));

        volume_fault("commit-slab-synced");

        let mut index = self.chunks.write().expect("chunk lock poisoned");
        for (hash, chunk_ref) in placements {
            index.insert(hash, chunk_ref);
        }
        Ok(())
    }

    /// Reserve slab space for a group serially (rotating the active slab
    /// when it cannot fit) and return the target slab and start offset.
    /// Splitting placement from writing lets the receiver hand the write
    /// itself to a worker task: placements must be serialized against slab
    /// rotation, but the positioned writes of disjoint groups are
    /// independent and overlap.
    fn place_slab_group(&self, active: &mut ActiveSlab, group_bytes: u64) -> Result<(u64, u64)> {
        while active.len + group_bytes > active.max_bytes {
            if active.len == SLAB_HEADER_LEN {
                return Err(Error::CorruptSlab {
                    slab_id: active.id,
                    offset: active.len,
                    reason: "chunk entry exceeds maximum slab capacity".into(),
                });
            }
            self.rotate_active_slab(active)?;
        }
        let placement = (active.id, active.len);
        active.len += group_bytes;
        Ok(placement)
    }

    fn rotate_active_slab(&self, active: &mut ActiveSlab) -> Result<()> {
        let slab_dir = self.root.join("slabs");
        let next_id = self
            .slabs
            .read()
            .expect("slab lock poisoned")
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            + 1;
        if next_id <= active.id {
            return Err(Error::CorruptSlab {
                slab_id: active.id,
                offset: 0,
                reason: format!("slab rotation id {next_id} would not advance the active slab"),
            });
        }
        if slab_path(&slab_dir, next_id).symlink_metadata().is_ok() {
            return Err(Error::CorruptSlab {
                slab_id: next_id,
                offset: 0,
                reason: "slab rotation destination already exists".into(),
            });
        }
        let file = create_slab(&slab_dir, next_id)?;
        self.slabs
            .write()
            .expect("slab lock poisoned")
            .insert(next_id, file);
        active.id = next_id;
        active.len = SLAB_HEADER_LEN;
        Ok(())
    }

    fn append_chunk_group(
        &self,
        slab_id: u64,
        entries: &[(Hash, Vec<u8>)],
        start_offset: u64,
        sync: bool,
        placements: &mut Vec<(Hash, ChunkRef)>,
    ) -> Result<()> {
        let file = self
            .slabs
            .read()
            .expect("slab lock poisoned")
            .get(&slab_id)
            .cloned()
            .ok_or_else(|| Error::CorruptSlab {
                slab_id,
                offset: 0,
                reason: "active slab missing".into(),
            })?;

        let mut headers = Vec::with_capacity(entries.len());
        for (hash, payload) in entries {
            headers.push(encode_entry_header(
                hash,
                payload.len() as u32,
                ENTRY_VERSION_TAGGED,
            ));
        }
        let total_entry_bytes = entries.iter().fold(0u64, |sum, (_, payload)| {
            sum + ENTRY_HEADER_LEN + payload.len() as u64
        });
        if entries.len() > 1 && total_entry_bytes >= 1024 * 1024 {
            use std::os::unix::fs::FileExt;

            let mut offsets = Vec::with_capacity(entries.len());
            let mut offset = start_offset;
            for (_, payload) in entries {
                offsets.push(offset);
                offset += ENTRY_HEADER_LEN + payload.len() as u64;
            }
            // Reserve the group's blocks up front: parallel positioned
            // writes into an extending ext4 region otherwise serialize on
            // block allocation inside the kernel (measured 6-8x slower than
            // writes to preallocated extents on the benchmark host).
            // KEEP_SIZE leaves the logical file length untouched, so the
            // length-based recovery scan is unaffected; unsupported
            // filesystems simply skip the optimization.
            {
                use std::os::unix::io::AsRawFd;
                const FALLOC_FL_KEEP_SIZE: libc::c_int = 1;
                unsafe {
                    libc::fallocate(
                        file.as_raw_fd(),
                        FALLOC_FL_KEEP_SIZE,
                        start_offset as libc::off_t,
                        total_entry_bytes as libc::off_t,
                    );
                }
            }
            let timing = crate::slab::encode_timing_enabled();
            let invalid_magic = [0u8; 4];
            // Invalidate every target magic before any body bytes are
            // submitted. The grouped write below is one contiguous vectored
            // operation; unlike the per-entry submission it replaced, a
            // partial kernel write is not required to preserve per-entry
            // prefix ordering. This neutralization pass is what keeps stale
            // magics from becoming valid beside an out-of-order body write.
            let zero_write_start = timing.then(Instant::now);
            // Serial on purpose: these are 4-byte positioned writes of
            // about a microsecond each. Fanning them across the rayon pool
            // costs more in task dispatch and wakeups than the writes
            // themselves, and the ordering requirement is unchanged.
            for offset in &offsets {
                file.write_all_at(&invalid_magic, *offset)?;
            }
            let zero_write_elapsed = zero_write_start.map(|start| start.elapsed());

            let body_write_start = timing.then(Instant::now);
            // Entry bodies are independent positioned writes; the crash
            // ordering invariant is carried entirely by the magic protocol
            // (neutralized above, republished only after every body write
            // completes), so bodies may reach the kernel in any order.
            // Writing them in parallel lets the kernel copy pages
            // concurrently instead of serializing the whole group behind
            // one vectored syscall on the receiving thread.
            let body_results: Vec<std::io::Result<()>> = entries
                .par_iter()
                .enumerate()
                .map(|(index, (_, payload))| {
                    let pieces: [&[u8]; 3] =
                        [&invalid_magic[..], &headers[index][4..], &payload[..]];
                    append_vectored_at(&file, &pieces, offsets[index])
                })
                .collect();
            for result in body_results {
                result?;
            }
            let body_write_elapsed = body_write_start.map(|start| start.elapsed());
            let magic_write_start = timing.then(Instant::now);
            // Payloads and header tails reach the kernel before the entry
            // magic. A valid magic therefore means the whole entry body was
            // written; residue without it is ignored and truncated as a tail.
            volume_fault("commit-parallel-slab-body-written");
            for (index, offset) in offsets.iter().enumerate() {
                file.write_all_at(&headers[index][..4], *offset)?;
            }
            if timing {
                eprintln!(
                    "banyan slab detail: entries={} bytes={} zero_wall={:?} body_wall={:?} magic_wall={:?}",
                    entries.len(),
                    total_entry_bytes,
                    zero_write_elapsed.unwrap_or_default(),
                    body_write_elapsed.unwrap_or_default(),
                    magic_write_start
                        .map(|start| start.elapsed())
                        .unwrap_or_default()
                );
            }
        } else {
            let mut pieces: Vec<&[u8]> = Vec::with_capacity(entries.len() * 2);
            for (index, (_, payload)) in entries.iter().enumerate() {
                pieces.push(&headers[index][..]);
                pieces.push(&payload[..]);
            }
            append_vectored_at(&file, &pieces, start_offset)?;
        }
        if sync {
            file.sync_data()?;
        }

        let mut offset = start_offset;
        for (hash, payload) in entries {
            placements.push((
                *hash,
                ChunkRef {
                    slab_id,
                    offset,
                    len: payload.len() as u32,
                    compressed: true,
                },
            ));
            offset += ENTRY_HEADER_LEN + payload.len() as u64;
        }
        Ok(())
    }

    /// Drain journal-resident payloads at or below `through` into slabs and
    /// record a durably synced `Backfill` frontier marker. Crash ordering:
    /// slab bytes are fdatasynced (idempotent, content-addressed) before the
    /// marker can claim them durable, and the in-memory index/pending swap
    /// happens only after the marker is synced. A crash in between leaves
    /// duplicate slab entries plus a pending replay entry; the next open
    /// resolves that by preferring the slab copy.
    fn wal_backfill_locked(&self, through: u64, journal: &mut JournalWriter) -> Result<u64> {
        let mut frontier = self.wal_backfill_frontier.load(Ordering::Acquire);
        if !journal.is_journal2() {
            return Ok(frontier);
        }
        let entries: Vec<(Hash, PendingPayload)> = {
            let pending = self.pending_payloads.read().expect("pending lock poisoned");
            pending
                .iter()
                .filter(|(_, payload)| payload.tx <= through)
                .map(|(hash, payload)| (*hash, payload.clone()))
                .collect()
        };
        if entries.is_empty() {
            return Ok(frontier);
        }
        let marker_tx = entries
            .iter()
            .map(|(_, payload)| payload.tx)
            .max()
            .expect("entries nonempty");
        let mut placements = Vec::with_capacity(entries.len());
        let mut touched = BTreeSet::new();
        {
            let mut active = self.active_slab.lock().expect("slab lock poisoned");
            for (hash, payload) in &entries {
                let entry_len = ENTRY_HEADER_LEN + payload.bytes.len() as u64;
                if active.len + entry_len > active.max_bytes {
                    self.rotate_active_slab(&mut active)?;
                }
                let file = self
                    .slabs
                    .read()
                    .expect("slab lock poisoned")
                    .get(&active.id)
                    .cloned()
                    .ok_or_else(|| Error::CorruptSlab {
                        slab_id: active.id,
                        offset: 0,
                        reason: "active slab missing".into(),
                    })?;
                let header =
                    encode_entry_header(hash, payload.bytes.len() as u32, ENTRY_VERSION_TAGGED);
                append_vectored_at(&file, &[&header, &payload.bytes[..]], active.len)?;
                placements.push((
                    *hash,
                    ChunkRef {
                        slab_id: active.id,
                        offset: active.len,
                        len: payload.bytes.len() as u32,
                        compressed: true,
                    },
                ));
                active.len += entry_len;
                touched.insert(active.id);
            }
        }
        for slab_id in &touched {
            let file = self
                .slabs
                .read()
                .expect("slab lock poisoned")
                .get(slab_id)
                .cloned()
                .ok_or_else(|| Error::CorruptSlab {
                    slab_id: *slab_id,
                    offset: 0,
                    reason: "backfill destination slab missing".into(),
                })?;
            match injected_sync_fault("slab", &SLAB_SYNC_FAULT_COUNT) {
                Some(error) => return Err(Error::Io(error)),
                None => file.sync_data()?,
            }
        }
        volume_fault("wal-backfill-slabs-synced");
        let marker = Event::Backfill {
            tx: marker_tx,
            through_tx: marker_tx,
        };
        journal.append(&marker)?;
        volume_fault("wal-backfill-marker-written");
        match injected_sync_fault("journal2", &JOURNAL2_SYNC_FAULT_COUNT) {
            Some(error) => return Err(Error::Io(error)),
            None => journal.sync().map_err(Error::Io)?,
        }
        volume_fault("wal-backfill-marker-synced");
        {
            let mut index = self.chunks.write().expect("chunk lock poisoned");
            for (hash, chunk_ref) in placements {
                index.insert(hash, chunk_ref);
            }
        }
        {
            let mut pending = self
                .pending_payloads
                .write()
                .expect("pending lock poisoned");
            for (hash, _) in &entries {
                pending.remove(hash);
            }
        }
        if marker_tx > frontier {
            frontier = marker_tx;
            self.wal_backfill_frontier
                .store(frontier, Ordering::Release);
        }
        Ok(frontier)
    }

    /// Explicitly drain every pending journal-resident payload to slabs,
    /// advancing the durable backfill frontier. Returns the frontier.
    pub fn backfill_journal(&self) -> Result<u64> {
        self.ensure_writable()?;
        let _write_guard = self.mutation_guard()?;
        let mut journal = self.journal.lock().expect("journal lock poisoned");
        self.wal_backfill_locked(u64::MAX, &mut journal)
    }

    /// Install or clear the synchronous replication coordinator. This is
    /// protocol plumbing rather than fencing: the coordinator implementation
    /// remains responsible for replica membership, leases, and recovery.
    pub fn set_replication_coordinator(
        &self,
        coordinator: Option<Arc<dyn ReplicationCoordinator>>,
    ) {
        *self
            .replication_coordinator
            .write()
            .expect("replication coordinator lock poisoned") = coordinator;
        self.replication_commit_poisoned
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Best-effort release of the coordinator's writer leases on clean
    /// shutdown (unmount). Crashed writers leave leases that expire.
    pub fn release_replication_coordinator(&self) {
        let coordinator = self
            .replication_coordinator
            .read()
            .expect("replication coordinator lock poisoned")
            .clone();
        if let Some(coordinator) = coordinator {
            coordinator.release();
        }
    }

    /// Journal one event after giving the synchronous replication coordinator
    /// a durable prepare opportunity. The caller supplies the state guard
    /// used to construct the event, avoiding a nested state-lock deadlock and
    /// ensuring the frame digest describes exactly the pre-commit state.
    ///
    /// Callers must hold a `MutationGuard` for the whole call (every
    /// current caller does): the in-memory apply and `last_tx` update
    /// that follow the journal append stay inside the serialized
    /// section, and the durability join below therefore runs while
    /// the guard — and the `write_lock` it carries — is still held.
    fn append_journal_replicated(
        &self,
        state: &mut State,
        event: &Event,
        durability: Durability,
    ) -> Result<()> {
        let sync = self.append_journal_replicated_deferred(state, event, durability)?;
        // Callers keep holding the write lock across the apply that
        // follows, so durability completes inline — identical ordering
        // to one fdatasync pair per commit, minus the linger: queued
        // sections cannot append until this caller drops the guard,
        // so there is no concurrent append for a round to fold in.
        self.join_commit_sync_holding_guard(sync)
    }

    /// `append_journal_replicated` variant returning the deferred
    /// durable-commit rendezvous so the caller can release the write lock
    /// before joining the flush round (the batching win). Replicated
    /// commits still complete the local fsync inside — before
    /// `coordinator.commit` — so they always return `CommitSync::Done`.
    fn append_journal_replicated_deferred(
        &self,
        state: &mut State,
        event: &Event,
        durability: Durability,
    ) -> Result<CommitSync> {
        // Physical-ceiling gate, before branch limits and before any
        // coordinator prepare: a refused event never reaches a replica
        // or the journal. The frame size is the exact growth this append
        // would add (WAL payloads included — their bytes land here, not
        // in slabs). Pure-delete events are exempt so an over-limit
        // volume can still shrink its namespace; see `set_physical_limit`.
        if self.physical_limit().is_some() && !event_is_pure_delete(event) {
            let frame_bytes = bincode::serialize(event)?.len() as u64 + 8;
            self.check_physical_ceiling(frame_bytes, &event_scope(event))?;
        }
        self.limits
            .lock()
            .expect("limits poisoned")
            .check(state, event)?;
        let coordinator = self
            .replication_coordinator
            .read()
            .expect("replication coordinator lock poisoned")
            .clone();
        if let Some(coordinator) = coordinator {
            if self
                .replication_commit_poisoned
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::InvalidInput(
                    "synchronous replication commit previously failed after the local journal append; this handle is fenced and refuses further replicated writes — reopen and rejoin through the normal startup reconciliation"
                        .into(),
                ));
            }
            let frame = self.frame_for_event_in_state(state, event)?;
            coordinator.prepare(&frame)?;
            let sync = self.append_journal(event, durability)?;
            // Record journal-resident payloads as soon as the frame exists:
            // the replication failure path below still applies the event to
            // memory (diverged-but-committed head), so its chunks must be
            // resolvable even though the caller sees an error.
            self.record_pending_payloads(event);
            // The local journal — and the slab bytes its frames
            // reference — must be durable before the remote commit may
            // proceed. The caller still holds its `MutationGuard`
            // (write lock) across the coordinator commit and the
            // apply that follows, so no concurrent section can append
            // meanwhile: join without the linger.
            self.join_commit_sync_holding_guard(sync)?;
            if let Err(error) = coordinator.commit(event.tx()) {
                self.replication_commit_poisoned
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                // The local journal may already be durable. Even though the
                // caller will see a replication error, this handle must not
                // continue with stale in-memory state and allocate the same
                // transaction again. Apply the committed event before
                // surfacing the remote-commit ambiguity.
                apply_event(state, event)?;
                return Err(error);
            }
            Ok(CommitSync::Done)
        } else {
            let sync = self.append_journal(event, durability)?;
            Ok(sync)
        }
    }

    /// Move a locally generated WAL commit's payload vectors into the
    /// pending index after their journal frame has been appended. The event
    /// remains valid for namespace application, whose match arms never read
    /// `payloads`; this avoids a full payload-sized clone on every fast-path
    /// commit while preserving the rule that pending entries appear only
    /// after the corresponding frame exists.
    fn record_pending_payloads_owned(&self, event: &mut Event) {
        let Event::CommitGroupV2 { tx, payloads, .. } = event else {
            return;
        };
        let index = self.chunks.read().expect("chunk lock poisoned");
        let mut pending = self
            .pending_payloads
            .write()
            .expect("pending lock poisoned");
        for (hash, bytes) in payloads {
            if index.contains_key(hash) {
                continue;
            }
            let bytes = std::mem::take(bytes);
            pending.insert(
                *hash,
                PendingPayload {
                    bytes: Arc::new(bytes),
                    tx: *tx,
                },
            );
        }
    }

    /// Publish a WAL commit's inline payloads into the pending index. Called
    /// only after the journal frame append succeeded, so the index can never
    /// claim payloads that were not written (a later commit would then skip
    /// carrying them and replay could lose them).
    fn record_pending_payloads(&self, event: &Event) {
        let Event::CommitGroupV2 { tx, payloads, .. } = event else {
            return;
        };
        let index = self.chunks.read().expect("chunk lock poisoned");
        let mut pending = self
            .pending_payloads
            .write()
            .expect("pending lock poisoned");
        for (hash, bytes) in payloads {
            // A slab copy already serves this hash (replica apply, or a
            // concurrent backfill): the pending index would only add a
            // duplicate to drain later.
            if index.contains_key(hash) {
                continue;
            }
            pending.insert(
                *hash,
                PendingPayload {
                    bytes: Arc::new(bytes.clone()),
                    tx: *tx,
                },
            );
        }
    }

    fn append_journal(&self, event: &Event, durability: Durability) -> Result<CommitSync> {
        let mut journal = self.journal.lock().expect("journal lock poisoned");
        journal.append(event)?;
        volume_fault("commit-journal-written");
        let sync = if durability == Durability::Relaxed {
            CommitSync::Done
        } else {
            // Queue the durable-completion waiter before the rotation
            // check: a rotation triggered by this very event fsyncs the
            // outgoing segment inline and resolves it.
            let (result, rx) = std::sync::mpsc::channel();
            self.sync_group
                .lock()
                .expect("sync group lock poisoned")
                .pending
                .push_back(SyncWaiter {
                    seg_id: journal.id,
                    journal_end: journal.len,
                    result,
                });
            CommitSync::Pending(rx)
        };
        if journal.len > journal_segment_max_bytes() {
            // Rotate: the outgoing segment is fsynced (resolving its
            // pending waiters) before the writer switches — the same
            // ordering the pre-batching code got from syncing every
            // commit before this check. The new segment stays in the same
            // stream (`.journal` before the N8 upgrade, `.journal2` after),
            // and its directory entry is synced before the writer switches,
            // mirroring checkpoint rotation. A crash here leaves either the
            // old segment (complete) or an empty new one.
            self.sync_flush_pending(&journal)?;
            let next_id = journal.id + 1;
            let journal_dir = self.root.join("journal");
            let next = JournalWriter::open(
                next_id,
                segment_path(&journal_dir, next_id, journal.is_journal2()),
            )?;
            // Record the new highest segment id in the durable anchor;
            // the dir sync below commits this rename and the segment
            // create in one indivisible window.
            write_journal_anchor(&journal_dir, next_id)?;
            volume_fault("journal-rotate-pre-dirsync");
            File::open(&journal_dir)?.sync_all()?;
            volume_fault("journal-rotate-dir-synced");
            *journal = next;
        }
        Ok(sync)
    }

    /// Record slabs that received appended chunk bytes so a later
    /// sync-group round fdatasyncs them before any journal event
    /// referencing them can become durable. Always called after the slab
    /// writes and before the journal append (mutation-section program
    /// order) and unconditionally: marking is cheap, and a later durable
    /// round then also covers bytes `Relaxed` commits left un-synced
    /// (e.g. deduplicated chunks a durable commit references).
    fn mark_slabs_dirty(&self, slab_ids: impl IntoIterator<Item = u64>) {
        let mut dirty = self.dirty_slabs.lock().expect("dirty slabs lock poisoned");
        dirty.extend(slab_ids);
    }

    /// Fsync the outgoing journal segment plus every queued dirty slab and
    /// resolve all covered waiters before a writer swap (size rotation in
    /// `append_journal`, checkpoint rotation), so no durable commit is
    /// stranded on a segment that stops being the active writer. No-op
    /// when nothing is pending: the only un-synced events possible then
    /// belong to `Relaxed` commits, which promise nothing.
    fn sync_flush_pending(&self, journal: &JournalWriter) -> Result<()> {
        if self
            .sync_group
            .lock()
            .expect("sync group lock poisoned")
            .pending
            .is_empty()
        {
            return Ok(());
        }
        self.sync_flush_round(journal)
    }

    /// One group-commit flush round, run while the caller holds the
    /// journal lock for the whole round. Holding that lock is required
    /// for correctness: fdatasync publishes whatever bytes exist at sync
    /// time, so an event appended mid-round whose slab writes postdate
    /// the dirty snapshot would otherwise become durable without its
    /// chunks.
    ///
    /// Snapshot order is the invariant's other half: a waiter's
    /// dirty-slab insert always precedes its journal append (mutation
    /// program order), so every event with `journal_end <= len_j` has all
    /// of its slab ids inside `dirty` here — or already fdatasynced by an
    /// earlier round. The journal fdatasync then makes those events
    /// durable only after their slab bytes are durable.
    ///
    /// On success, waiters with `seg_id == journal.id && journal_end <=
    /// len_j` are resolved `Ok`. On failure every pending waiter gets the
    /// error — nobody's bytes are provably durable — the dirty slab ids
    /// are re-queued so a later round retries, and the error propagates.
    fn sync_flush_round(&self, journal: &JournalWriter) -> Result<()> {
        let len_j = journal.len;
        let seg_id = journal.id;
        let dirty: BTreeSet<u64> =
            std::mem::take(&mut *self.dirty_slabs.lock().expect("dirty slabs lock poisoned"));
        let files: Vec<Arc<File>> = {
            let slabs = self.slabs.read().expect("slab lock poisoned");
            dirty
                .iter()
                .filter_map(|slab_id| slabs.get(slab_id).cloned())
                .collect()
            // A dirty id absent from the slab map was retired (GC/repair)
            // after its contents became durable — nothing to sync.
        };
        let mut result: Result<()> = Ok(());
        for file in &files {
            let synced = match injected_sync_fault("slab", &SLAB_SYNC_FAULT_COUNT) {
                Some(error) => Err(error),
                None => file.sync_data(),
            };
            if let Err(error) = synced {
                result = Err(Error::Io(error));
                break;
            }
        }
        if result.is_ok() {
            // A `.journal2` writer reports its syncs under the journal2 fault
            // kind so tests can inject a failure at exactly the WAL payload
            // sync (the durable-acknowledgement point of the one-sync path).
            let (kind, counter) = if journal.is_journal2() {
                ("journal2", &JOURNAL2_SYNC_FAULT_COUNT)
            } else {
                ("journal", &JOURNAL_SYNC_FAULT_COUNT)
            };
            result = match injected_sync_fault(kind, counter) {
                Some(error) => Err(Error::Io(error)),
                None => journal.sync().map_err(Error::Io),
            };
            // The durable-acknowledgement boundary: the journal frames of
            // every covered waiter are on stable storage from here on.
            if result.is_ok() {
                volume_fault("commit-journal-synced");
            }
        }
        let mut group = self.sync_group.lock().expect("sync group lock poisoned");
        match result {
            Ok(()) => {
                let mut remaining = VecDeque::new();
                for waiter in group.pending.drain(..) {
                    if waiter.seg_id == seg_id && waiter.journal_end <= len_j {
                        let _ = waiter.result.send(Ok(()));
                    } else {
                        remaining.push_back(waiter);
                    }
                }
                group.pending = remaining;
                Ok(())
            }
            Err(error) => {
                self.dirty_slabs
                    .lock()
                    .expect("dirty slabs lock poisoned")
                    .extend(dirty);
                for waiter in group.pending.drain(..) {
                    let _ = waiter.result.send(Err(clone_sync_error(&error)));
                }
                Err(error)
            }
        }
    }

    /// Resolve a deferred durable commit whose caller has already
    /// released its `MutationGuard` (the hot commit paths): join the
    /// sync group, becoming the flusher when none is active, and
    /// return once this commit's journal frame (and every slab byte
    /// preceding it) is durable — or the covering round's fsync
    /// failed. As flusher, linger boundedly for still-pre-append
    /// sections so their appends fold into this round.
    fn join_commit_sync(&self, sync: CommitSync) -> Result<()> {
        self.join_commit_sync_inner(sync, false)
    }

    /// Resolve a durable commit while the caller still holds its
    /// `MutationGuard`. Holding the guard means holding `write_lock`,
    /// so no other mutation section can complete an append before
    /// this caller drops the guard: queued sections are already
    /// counted in `inflight_mutations` but are blocked on
    /// `write_lock`, and the only running section is the caller's
    /// own, whose append has landed. The deferred join's linger
    /// would therefore always burn its full 2 ms cap on the caller's
    /// own count — a count that can only fall after this join
    /// returns — and could never fold a concurrent append. Skipping
    /// it loses no batching: waiters already queued are covered by
    /// the round's journal-length snapshot, and later appends lead
    /// their own round. `sync_flush_round` is unchanged, so crash
    /// ordering (slab bytes before journal) is preserved.
    ///
    /// Misclassifying a caller that dropped its guard as holding it
    /// would only forfeit folding (extra rounds), never durability:
    /// a waiter is resolved only by a round whose length snapshot
    /// covers its `journal_end`.
    fn join_commit_sync_holding_guard(&self, sync: CommitSync) -> Result<()> {
        self.join_commit_sync_inner(sync, true)
    }

    fn join_commit_sync_inner(&self, sync: CommitSync, holding_guard: bool) -> Result<()> {
        let CommitSync::Pending(rx) = sync else {
            return Ok(());
        };
        // Fast path: a rotation/checkpoint flush or a concurrent leader's
        // round may already have covered this waiter — return without
        // claiming leadership (and without a stray empty round).
        if let Ok(result) = rx.try_recv() {
            return result;
        }
        let lead = {
            let mut group = self.sync_group.lock().expect("sync group lock poisoned");
            !std::mem::replace(&mut group.flushing, true)
        };
        if lead {
            // Each round covers every event appended before its
            // journal-length snapshot, so waiters that arrived mid-round
            // fall through to the next one. The loop ends only when the
            // queue drains — required for liveness, since waiters already
            // queued have nobody else left to resolve them — or when a
            // round fails (the failure already reached every waiter).
            loop {
                // Bounded linger before the length snapshot: during the
                // previous round, other commits sat blocked on the
                // journal lock mid-append, and their waiters only post
                // once it frees. Snapshotting immediately races the
                // leader's own re-lock against those appends and keeps
                // rounds ~1 commit deep; waiting for in-flight sections
                // to drain (2 ms cap) folds them into this round. A lone
                // deferred writer's section already ended before it
                // joined, so the count reads zero and nothing is
                // delayed. Held-guard joins skip this entirely: the
                // caller still holds `write_lock`, so every other
                // counted section is queued on it and cannot append
                // until this join returns (see
                // `join_commit_sync_holding_guard`).
                if !holding_guard {
                    let linger_deadline = Instant::now() + std::time::Duration::from_millis(2);
                    while self.inflight_mutations.load(Ordering::Acquire) != 0
                        && Instant::now() < linger_deadline
                    {
                        std::thread::sleep(std::time::Duration::from_micros(200));
                    }
                }
                let failed = {
                    let journal = self.journal.lock().expect("journal lock poisoned");
                    self.sync_flush_round(&journal).is_err()
                };
                let mut group = self.sync_group.lock().expect("sync group lock poisoned");
                if failed || group.pending.is_empty() {
                    group.flushing = false;
                    break;
                }
            }
        }
        match rx.recv() {
            Ok(result) => result,
            Err(_) => Err(Error::Io(std::io::Error::other(
                "sync group flusher exited without resolving the commit",
            ))),
        }
    }
}

/// Normalize a path while borrowing the common already-canonical form.
/// `normalize_path` is correct but always builds a `Vec` of components and a
/// joined String; hot read paths cannot afford that allocation per lookup.
fn normalize_path_borrowed(path: &str) -> Result<std::borrow::Cow<'_, str>> {
    let mut canonical = true;
    let mut components = 0usize;
    for component in path.split('/') {
        if component.is_empty() {
            canonical = false;
            break;
        }
        if component == "." || component == ".." || component.contains('\0') {
            return Err(Error::InvalidPath(path.into()));
        }
        components += 1;
    }
    if canonical && components != 0 {
        return Ok(std::borrow::Cow::Borrowed(path));
    }
    normalize_path(path).map(std::borrow::Cow::Owned)
}

pub(crate) fn normalize_path(path: &str) -> Result<String> {
    let mut parts = Vec::new();
    for component in path.split('/') {
        if component.is_empty() {
            continue;
        }
        if component == "." || component == ".." || component.contains('\0') {
            return Err(Error::InvalidPath(path.into()));
        }
        parts.push(component);
    }
    if parts.is_empty() {
        return Err(Error::InvalidPath(path.into()));
    }
    Ok(parts.join("/"))
}

pub(crate) fn validate_worldline_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('/') || name.chars().any(|ch| ch.is_control()) {
        return Err(Error::InvalidName(name.into()));
    }
    Ok(())
}

fn fresh_state() -> State {
    let mut worldlines = im::OrdMap::new();
    worldlines.insert(
        "main".to_string(),
        Worldline {
            files: OrdMap::new(),
            object_refs: im::HashMap::new(),
            base: OrdMap::new(),
            forked_from: None,
            generation: 0,
            merge_bases: im::OrdMap::new(),
        },
    );
    State {
        last_tx: 0,
        next_object: 1,
        worldlines,
        revoked_tokens: im::OrdSet::new(),
    }
}

fn copy_flat_directory(
    source: &Path,
    destination: &Path,
    copied: &mut usize,
    unchanged: &mut usize,
    bytes: &mut u64,
) -> Result<()> {
    std::fs::create_dir_all(destination)?;
    if !path_present(source)? {
        return Ok(());
    }
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            entries.push(entry.path());
        }
    }
    entries.sort();
    for source_file in entries {
        let Some(name) = source_file.file_name() else {
            continue;
        };
        copy_file_atomically(
            &source_file,
            &destination.join(name),
            copied,
            unchanged,
            bytes,
        )?;
    }
    sync_directory(destination)?;
    Ok(())
}

fn file_blake3(path: &Path) -> Result<[u8; 32]> {
    let mut file = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(&mut file)?;
    Ok(*hasher.finalize().as_bytes())
}

fn copy_file_atomically(
    source: &Path,
    destination: &Path,
    copied: &mut usize,
    unchanged: &mut usize,
    bytes: &mut u64,
) -> Result<()> {
    let source_meta = std::fs::metadata(source)?;
    if std::fs::metadata(destination)
        .map(|meta| meta.len() == source_meta.len())
        .unwrap_or(false)
    {
        *unchanged += 1;
        return Ok(());
    }
    let Some(name) = destination.file_name() else {
        return Err(Error::InvalidInput(format!(
            "backup destination `{}` has no file name",
            destination.display()
        )));
    };
    let parent = destination.parent().ok_or_else(|| {
        Error::InvalidInput(format!(
            "backup destination `{}` has no parent",
            destination.display()
        ))
    })?;
    let tmp = parent.join(format!(".{}.backup-tmp", name.to_string_lossy()));
    {
        let mut input = File::open(source)?;
        let mut output = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        std::io::copy(&mut input, &mut output)?;
        output.sync_data()?;
        std::fs::set_permissions(&tmp, source_meta.permissions())?;
    }
    std::fs::rename(&tmp, destination)?;
    sync_directory(parent)?;
    *copied += 1;
    *bytes += source_meta.len();
    Ok(())
}

fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

fn object_ref_inc(refs: &mut im::HashMap<u64, usize>, object: u64) {
    let count = refs.get(&object).copied().unwrap_or(0) + 1;
    refs.insert(object, count);
}

fn object_ref_dec(refs: &mut im::HashMap<u64, usize>, object: u64) {
    let count = refs.get(&object).copied().unwrap_or(0);
    if count <= 1 {
        refs.remove(&object);
    } else {
        refs.insert(object, count - 1);
    }
}

fn object_refs_of(files: &OrdMap<String, FileMeta>) -> im::HashMap<u64, usize> {
    let mut refs = im::HashMap::new();
    for meta in files.values() {
        object_ref_inc(&mut refs, meta.object);
    }
    refs
}

/// Move one locally generated commit into namespace state. The common
/// no-hardlink commit moves path strings and metadata directly into the
/// persistent file map instead of cloning every vector and allocation a
/// second time. Commits that can affect shared object numbers use the exact
/// historical borrowing path (including its propagation scan), preserving
/// hardlink copy-on-write semantics.
fn apply_commit_parts_owned(
    state: &mut State,
    worldline: &str,
    upserts: Vec<(String, FileMeta)>,
    deletes: Vec<String>,
) -> Result<()> {
    let mut seen_objects = std::collections::HashSet::new();
    let needs_hardlink_path = {
        let world = state
            .worldlines
            .get(worldline)
            .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
        upserts.iter().any(|(_, meta)| {
            world.object_refs.contains_key(&meta.object) || !seen_objects.insert(meta.object)
        })
    };
    if needs_hardlink_path {
        return apply_commit_parts(state, worldline, &upserts, &deletes);
    }

    let world = state
        .worldlines
        .get_mut(worldline)
        .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
    let mut files = world.files.clone();
    for (path, meta) in upserts {
        state.next_object = state.next_object.max(meta.object + 1);
        match files.get(&path) {
            Some(old) if old.object != meta.object => {
                object_ref_dec(&mut world.object_refs, old.object);
                object_ref_inc(&mut world.object_refs, meta.object);
            }
            None => object_ref_inc(&mut world.object_refs, meta.object),
            _ => {}
        }
        files.insert(path, meta);
    }
    for path in deletes {
        let old_object = files.get(&path).map(|meta| meta.object);
        files.remove(&path);
        if let Some(object) = old_object {
            object_ref_dec(&mut world.object_refs, object);
        }
    }
    world.files = files;
    world.generation += 1;
    Ok(())
}

fn apply_commit_parts(
    state: &mut State,
    worldline: &str,
    upserts: &[(String, FileMeta)],
    deletes: &[String],
) -> Result<()> {
    let world = state
        .worldlines
        .get_mut(worldline)
        .ok_or_else(|| Error::WorldlineNotFound(worldline.into()))?;
    let mut files = world.files.clone();
    for (path, meta) in upserts {
        state.next_object = state.next_object.max(meta.object + 1);
        match files.get(path) {
            // An upsert that rebinds a path to a different object (exchange,
            // merge) releases the old binding before taking the new one.
            Some(old) if old.object != meta.object => {
                object_ref_dec(&mut world.object_refs, old.object);
                object_ref_inc(&mut world.object_refs, meta.object);
            }
            None => object_ref_inc(&mut world.object_refs, meta.object),
            _ => {}
        }
        files.insert(path.clone(), meta.clone());
    }
    for path in deletes {
        // Capture the binding from the evolving map before removing it, so
        // an upsert-then-delete (or duplicate delete) in one batch stays
        // consistent with the final files map.
        let old_object = files.get(path).map(|meta| meta.object);
        files.remove(path);
        if let Some(object) = old_object {
            object_ref_dec(&mut world.object_refs, object);
        }
    }

    // Paths sharing an object number are hard links to one logical inode. Chunks
    // themselves never mutate; instead, any copy-on-write update through one link
    // is propagated to every other link in the same worldline as part of the same
    // atomic namespace transaction. The maintained `object_refs` index decides
    // sharing per upsert, so only commits that actually touch a shared object
    // pay for the namespace scan that locates sibling links.
    let mut propagated = Vec::new();
    for (updated_path, meta) in upserts {
        if world.object_refs.get(&meta.object).copied().unwrap_or(0) <= 1 {
            continue;
        }
        for (linked_path, linked_meta) in files.iter() {
            if linked_path != updated_path
                && linked_meta.object == meta.object
                && linked_meta != meta
            {
                propagated.push((linked_path.clone(), meta.clone()));
            }
        }
    }
    for (path, meta) in propagated {
        files.insert(path, meta);
    }

    world.files = files;
    world.generation += 1;
    Ok(())
}

/// Replay journal state at transaction `tx` (manifest-accelerated, exactly
/// like a historical open). Used to reconstruct merge-base snapshots.
fn state_at_tx(root: &Path, tx: u64) -> Result<State> {
    let watermark = prune_watermark(root)?;
    if tx < watermark {
        return Err(Error::InvalidInput(format!(
            "transaction {tx} has been pruned (watermark {watermark})"
        )));
    }
    let mut state = load_manifest_at_or_before(root, tx)?.unwrap_or_else(fresh_state);
    let base_tx = state.last_tx;
    let segments = combined_journal_segments(&root.join("journal"))?;
    verify_segment_contiguity(&segments)?;
    for (_, path) in &segments {
        // Skip segments the base manifest already covers, and stop at the
        // first segment past the target (tx order increases with segment
        // id), mirroring historical-open replay.
        if let Some((first_tx, last_tx)) = journal_segment_tx_range(path)? {
            if last_tx <= base_tx {
                continue;
            }
            if first_tx > tx {
                break;
            }
        }
        let mut apply_error: Option<Error> = None;
        for_each_journal_event(path, &mut |event| {
            if apply_error.is_some() {
                return;
            }
            // Maintenance markers carry no namespace transaction: skip them
            // before the contiguity check (their tx mirrors a past commit).
            if matches!(event, Event::Backfill { .. }) {
                return;
            }
            if event.tx() <= tx && event.tx() > state.last_tx + 1 {
                apply_error = Some(Error::CorruptJournal(format!(
                    "journal transaction gap at tx {}: expected tx {}",
                    event.tx(),
                    state.last_tx + 1
                )));
                return;
            }
            if event.tx() <= tx && event.tx() > state.last_tx {
                if let Err(error) = apply_event(&mut state, &event) {
                    apply_error = Some(error);
                }
            }
        })?;
        if let Some(error) = apply_error {
            return Err(error);
        }
    }
    if state.last_tx != tx {
        return Err(Error::InvalidInput(format!(
            "transaction {tx} is not reconstructible (replayed head {})",
            state.last_tx
        )));
    }
    Ok(state)
}

/// Parent/tip index derived from one journal scan. Nodes are
/// `(worldline, tx)` snapshots; edges are same-worldline tip chains plus
/// fork/merge parent edges recorded by the events themselves.
struct AncestryIndex {
    tips: BTreeMap<String, Vec<u64>>,
    parents: BTreeMap<(String, u64), Vec<(String, u64)>>,
}

fn tip_at_or_before(tips: &[u64], tx: u64) -> Option<u64> {
    tips.iter().rev().find(|t| **t <= tx).copied()
}

fn build_ancestry(root: &Path) -> Result<AncestryIndex> {
    let mut index = AncestryIndex {
        tips: BTreeMap::new(),
        parents: BTreeMap::new(),
    };
    let note_tip = |index: &mut AncestryIndex, worldline: &str, tx: u64| {
        let tips = index.tips.entry(worldline.to_string()).or_default();
        if tips.last() != Some(&tx) {
            tips.push(tx);
        }
    };
    for (_, path) in combined_journal_segments(&root.join("journal"))? {
        for_each_journal_event(&path, &mut |event| {
            match &event {
                Event::CommitBatch { tx, worldline, .. } => note_tip(&mut index, worldline, *tx),
                Event::CommitGroup { tx, batches } | Event::CommitGroupV2 { tx, batches, .. } => {
                    for batch in batches {
                        note_tip(&mut index, &batch.worldline, *tx);
                    }
                }
                Event::Fork { tx, source, target } => {
                    note_tip(&mut index, target, *tx);
                    if let Some(source_tip) = tip_at_or_before(
                        index.tips.get(source).map(Vec::as_slice).unwrap_or(&[]),
                        *tx,
                    ) {
                        index
                            .parents
                            .entry((target.clone(), *tx))
                            .or_default()
                            .push((source.clone(), source_tip));
                    }
                }
                Event::MergeCommit {
                    tx, source, target, ..
                } => {
                    // Source tip strictly before this merge transaction.
                    let source_tip = tip_at_or_before(
                        index.tips.get(source).map(Vec::as_slice).unwrap_or(&[]),
                        tx - 1,
                    );
                    note_tip(&mut index, target, *tx);
                    note_tip(&mut index, source, *tx);
                    if let Some(source_tip) = source_tip {
                        index
                            .parents
                            .entry((target.clone(), *tx))
                            .or_default()
                            .push((source.clone(), source_tip));
                        // Sync edge: the source at this transaction has
                        // converged with the target post-merge snapshot.
                        index
                            .parents
                            .entry((source.clone(), *tx))
                            .or_default()
                            .push((target.clone(), *tx));
                    }
                }
                Event::DagExecution { .. }
                | Event::RevokeCapability { .. }
                | Event::Backfill { .. } => {}
            }
        })?;
    }
    Ok(index)
}

fn ancestry_reachable(index: &AncestryIndex, start: (String, u64)) -> HashSet<(String, u64)> {
    let mut visited: HashSet<(String, u64)> = HashSet::new();
    let mut stack = vec![start];
    while let Some((worldline, tx)) = stack.pop() {
        if !visited.insert((worldline.clone(), tx)) {
            continue;
        }
        if let Some(tips) = index.tips.get(&worldline) {
            if tx > 0 {
                if let Some(prev) = tips.iter().rev().find(|t| **t < tx) {
                    stack.push((worldline.clone(), *prev));
                }
            }
        }
        if let Some(parents) = index.parents.get(&(worldline, tx)) {
            for parent in parents {
                stack.push(parent.clone());
            }
        }
    }
    visited
}

fn apply_event(state: &mut State, event: &Event) -> Result<()> {
    match event {
        Event::CommitBatch {
            worldline,
            upserts,
            deletes,
            ..
        } => apply_commit_parts(state, worldline, upserts, deletes)?,
        Event::CommitGroup { batches, .. } | Event::CommitGroupV2 { batches, .. } => {
            for batch in batches {
                apply_commit_parts(state, &batch.worldline, &batch.upserts, &batch.deletes)?;
            }
        }
        Event::MergeCommit {
            source,
            target,
            upserts,
            deletes,
            ..
        } => {
            apply_commit_parts(state, target, upserts, deletes)?;
            // Record the source snapshot at merge time as the common
            // ancestor for the next merge of this pair. The source files
            // are unchanged by the merge itself.
            let snapshot = state
                .worldlines
                .get(source)
                .ok_or_else(|| Error::WorldlineNotFound(source.clone()))?
                .files
                .clone();
            let source_world = state
                .worldlines
                .get_mut(source)
                .ok_or_else(|| Error::WorldlineNotFound(source.clone()))?;
            source_world.merge_bases.insert(target.clone(), snapshot);
        }
        Event::DagExecution { .. } => {}
        Event::Backfill { .. } => return Ok(()),
        Event::RevokeCapability { token_id, .. } => {
            state.revoked_tokens.insert(*token_id);
        }
        Event::Fork { tx, source, target } => {
            if state.worldlines.contains_key(target) {
                return Err(Error::WorldlineExists(target.clone()));
            }
            let source_world = state
                .worldlines
                .get(source)
                .ok_or_else(|| Error::WorldlineNotFound(source.clone()))?
                .clone();
            let files = source_world.files.clone();
            state.worldlines.insert(
                target.clone(),
                Worldline {
                    files: files.clone(),
                    object_refs: source_world.object_refs.clone(),
                    base: files,
                    forked_from: Some(ForkPoint {
                        source: source.clone(),
                        tx: *tx,
                    }),
                    generation: 0,
                    merge_bases: im::OrdMap::new(),
                },
            );
        }
    }
    state.last_tx = state.last_tx.max(event.tx());
    Ok(())
}

fn file_info(path: String, meta: &FileMeta) -> FileInfo {
    FileInfo {
        path,
        object: meta.object,
        size: meta.size,
        chunk_count: meta.chunks.len(),
        attrs: meta.attrs.clone(),
        provenance: meta.provenance.clone(),
        created_tx: meta.created_tx,
        modified_tx: meta.modified_tx,
    }
}

fn same_payload(a: &FileMeta, b: &FileMeta) -> bool {
    a.size == b.size && a.chunks == b.chunks && a.attrs == b.attrs
}

fn same_entry(a: Option<&FileMeta>, b: Option<&FileMeta>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => same_payload(a, b),
        _ => false,
    }
}

fn hex32(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[derive(Serialize, Deserialize)]
struct WorldlineSerde {
    name: String,
    generation: u64,
    forked_from: Option<ForkPoint>,
    files: Vec<(String, FileMeta)>,
    base: Vec<(String, FileMeta)>,
    merge_bases: Vec<(String, Vec<(String, FileMeta)>)>,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    magic: u64,
    version: u64,
    last_tx: u64,
    next_object: u64,
    worldlines: Vec<WorldlineSerde>,
    revoked_tokens: BTreeSet<u64>,
}

fn manifest_from_state(state: &State) -> Manifest {
    Manifest {
        magic: MANIFEST_MAGIC,
        version: MANIFEST_VERSION,
        last_tx: state.last_tx,
        next_object: state.next_object,
        revoked_tokens: state.revoked_tokens.iter().copied().collect(),
        worldlines: state
            .worldlines
            .iter()
            .map(|(name, world)| WorldlineSerde {
                name: name.clone(),
                generation: world.generation,
                forked_from: world.forked_from.clone(),
                files: world
                    .files
                    .iter()
                    .map(|(path, meta)| (path.clone(), meta.clone()))
                    .collect(),
                base: world
                    .base
                    .iter()
                    .map(|(path, meta)| (path.clone(), meta.clone()))
                    .collect(),
                merge_bases: world
                    .merge_bases
                    .iter()
                    .map(|(target, entries)| {
                        (
                            target.clone(),
                            entries
                                .iter()
                                .map(|(path, meta)| (path.clone(), meta.clone()))
                                .collect(),
                        )
                    })
                    .collect(),
            })
            .collect(),
    }
}

fn state_from_manifest(manifest: Manifest) -> Result<State> {
    if manifest.magic != MANIFEST_MAGIC || manifest.version != MANIFEST_VERSION {
        return Err(Error::CorruptManifest(format!(
            "bad magic/version {:x}/{}",
            manifest.magic, manifest.version
        )));
    }
    let mut worldlines = im::OrdMap::new();
    for world in manifest.worldlines {
        let mut files = OrdMap::new();
        for (path, meta) in world.files {
            files.insert(path, meta);
        }
        let object_refs = object_refs_of(&files);
        let mut base = OrdMap::new();
        for (path, meta) in world.base {
            base.insert(path, meta);
        }
        let mut merge_bases: im::OrdMap<String, OrdMap<String, FileMeta>> = im::OrdMap::new();
        for (target, entries) in world.merge_bases {
            merge_bases.insert(target, entries.into_iter().collect());
        }
        worldlines.insert(
            world.name,
            Worldline {
                files,
                object_refs,
                base,
                forked_from: world.forked_from,
                generation: world.generation,
                merge_bases,
            },
        );
    }
    Ok(State {
        last_tx: manifest.last_tx,
        next_object: manifest.next_object,
        worldlines,
        revoked_tokens: manifest.revoked_tokens.into_iter().collect(),
    })
}

/// `Path::exists()` cannot distinguish "absent" from "cannot stat" —
/// a permission failure on any parent component (a directory with +r
/// but no +x lists fine yet fails every stat inside it) reads as
/// absent, which would silently skip copies, prune real content, or
/// ignore staged key material. Decisions that differ on absent vs
/// present go through this instead.
fn path_present(path: &Path) -> Result<bool> {
    match std::fs::metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Canonicalize a path whose final one or more components may not exist.
/// Existing parents are resolved through symlinks, and `.`/`..` are folded
/// before the missing suffix is appended. Backup overlap checks use this so
/// path aliases cannot make a source volume appear to be a separate target.
fn canonicalize_with_missing_tail(path: &Path) -> std::io::Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    canonicalize_with_missing_tail_depth(&absolute, 0)
}

fn canonicalize_with_missing_tail_depth(
    absolute: &Path,
    symlink_depth: usize,
) -> std::io::Result<PathBuf> {
    match std::fs::canonicalize(absolute) {
        Ok(path) => return Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if symlink_depth >= 40 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "too many symlink expansions while resolving backup path",
        ));
    }

    let mut normalized = PathBuf::new();
    let components: Vec<_> = absolute.components().collect();
    let mut missing = Vec::new();
    for (index, component) in components.iter().enumerate() {
        match component {
            std::path::Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            std::path::Component::RootDir => normalized.push(component.as_os_str()),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if missing.pop().is_none() {
                    normalized = std::fs::canonicalize(normalized.join(".."))?;
                }
            }
            std::path::Component::Normal(name) => {
                if !missing.is_empty() {
                    missing.push(name.to_os_string());
                    continue;
                }
                let candidate = normalized.join(name);
                match std::fs::symlink_metadata(&candidate) {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        let target = std::fs::read_link(&candidate)?;
                        let mut expanded = if target.is_absolute() {
                            target
                        } else {
                            normalized.join(target)
                        };
                        for rest in components.iter().skip(index + 1) {
                            expanded.push(rest.as_os_str());
                        }
                        return canonicalize_with_missing_tail_depth(&expanded, symlink_depth + 1);
                    }
                    Ok(_) => normalized = std::fs::canonicalize(candidate)?,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        missing.push(name.to_os_string());
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    }
    for component in missing {
        normalized.push(component);
    }
    Ok(normalized)
}

/// Length of one regular (non-symlink) file, or `None` when absent or
/// not a regular file. Byte accounting only ever charges files the volume
/// itself owns; a symlink's target is never counted as volume bytes.
fn counted_regular_file_len(path: &Path) -> Option<u64> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    metadata.file_type().is_file().then_some(metadata.len())
}

/// Root-level file names the volume itself creates and owns. Anything
/// else at the root is unrecognized here: counted as an entry, never
/// charged bytes, because its ownership is ambiguous.
const PHYSICAL_METADATA_FILES: &[&str] = &[
    VOLUME_FILE,
    VOLUME_ID_FILE,
    "capability.key",
    "capability.key.prev",
    "capability.key.next",
    "capability.key.tmp",
    "capability.key.prev.tmp",
    "capability.key.next.tmp",
    crate::capability::KEY_META_FILE,
    "key.meta.tmp",
    PRUNE_WATERMARK_FILE,
    "prune.watermark.tmp",
    "writer.lock",
    SNAPSHOT_LOCK_FILE,
    REPLICATION_FENCED_FILE,
    "replication.prepare",
    "replication.prepare.tmp",
];

/// Scan `root` for `scan_physical_usage`. Directories the volume owns
/// (`slabs`, `journal`, `manifests`, `indexes`) and recognized metadata
/// files are accounted; every other entry increments
/// `unrecognized_entries`. Like the other directory scans, an
/// unreadable directory (other than absent) is a loud error, never a
/// silent zero.
fn scan_physical_usage(
    root: &Path,
    indexed_slabs: &BTreeSet<u64>,
    pending_wal_payload_bytes: u64,
) -> Result<PhysicalUsage> {
    let mut usage = PhysicalUsage {
        pending_wal_payload_bytes,
        ..Default::default()
    };

    // Slabs: every recognized slab file on disk, split by whether the
    // chunk index names its slab id. Unindexed files are real disk use
    // (crash leftovers, retired-but-not-deleted slabs) that the logical
    // namespace cannot see, so they are charged here.
    if let Some(entries) = read_dir_if_present(&root.join("slabs"))? {
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            match slab_id_from_path(&path) {
                Some(id) if entry.file_type()?.is_file() => {
                    let len = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
                    usage.slab_bytes = usage.slab_bytes.saturating_add(len);
                    usage.slab_files += 1;
                    if indexed_slabs.contains(&id) {
                        usage.indexed_slab_bytes = usage.indexed_slab_bytes.saturating_add(len);
                    } else {
                        usage.unindexed_slab_bytes = usage.unindexed_slab_bytes.saturating_add(len);
                    }
                }
                _ => usage.unrecognized_entries += 1,
            }
        }
    }

    // Journal: segment files plus the anchor (and its transient tmp).
    if let Some(entries) = read_dir_if_present(&root.join("journal"))? {
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type()?.is_file() {
                usage.unrecognized_entries += 1;
                continue;
            }
            let len = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            if crate::journal::journal_id_from_path(&path).is_some()
                || crate::journal::journal2_id_from_path(&path).is_some()
            {
                usage.journal_bytes = usage.journal_bytes.saturating_add(len);
                usage.journal_files += 1;
            } else if matches!(
                path.file_name().and_then(|name| name.to_str()),
                Some("journal.anchor" | "journal.anchor.tmp")
            ) {
                usage.journal_anchor_bytes = usage.journal_anchor_bytes.saturating_add(len);
            } else {
                usage.unrecognized_entries += 1;
            }
        }
    }

    // Manifests: checkpoint files and their transient `.manifest.tmp`.
    if let Some(entries) = read_dir_if_present(&root.join("manifests"))? {
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let is_manifest_tmp = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_suffix(".manifest.tmp"))
                .is_some_and(|stem| u64::from_str_radix(stem, 16).is_ok());
            if entry.file_type()?.is_file()
                && (manifest_tx_from_path(&path).is_some() || is_manifest_tmp)
            {
                let len = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
                usage.manifest_bytes = usage.manifest_bytes.saturating_add(len);
                usage.manifest_files += 1;
            } else {
                usage.unrecognized_entries += 1;
            }
        }
    }

    // Derived indexes: exactly the files the indexers save (plus their
    // transient tmps). Unknown files here are not charged.
    if let Some(entries) = read_dir_if_present(&root.join("indexes"))? {
        for entry in entries {
            let entry = entry?;
            let counted = entry.file_type()?.is_file()
                && matches!(
                    entry.file_name().to_str(),
                    Some("trigram.bin" | "compute.bin" | "trigram.tmp" | "compute.tmp")
                );
            if counted {
                let len = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
                usage.index_bytes = usage.index_bytes.saturating_add(len);
                usage.index_files += 1;
            } else {
                usage.unrecognized_entries += 1;
            }
        }
    }

    // Root metadata by exact known name (plus the volume-identity tmp
    // prefix and the owned subdirectory names themselves).
    let metadata_names: std::collections::HashSet<&str> =
        PHYSICAL_METADATA_FILES.iter().copied().collect();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_str();
        if matches!(
            name_str,
            Some("slabs" | "journal" | "manifests" | "indexes")
        ) {
            if entry.file_type()?.is_dir() {
                continue;
            }
            // A symlink or non-directory squatting on an owned directory
            // name is not scanned as volume-owned content, but the entry
            // itself is still visible as unrecognized root state.
            usage.unrecognized_entries += 1;
            continue;
        }
        let is_identity_tmp = name_str.is_some_and(|value| value.starts_with(".volume.id.tmp-"));
        if entry.file_type()?.is_file()
            && (is_identity_tmp || name_str.is_some_and(|value| metadata_names.contains(value)))
        {
            let len = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            usage.metadata_bytes = usage.metadata_bytes.saturating_add(len);
            usage.metadata_files += 1;
        } else {
            usage.unrecognized_entries += 1;
        }
    }

    usage.total_bytes = usage
        .slab_bytes
        .saturating_add(usage.journal_bytes)
        .saturating_add(usage.journal_anchor_bytes)
        .saturating_add(usage.manifest_bytes)
        .saturating_add(usage.index_bytes)
        .saturating_add(usage.metadata_bytes);
    Ok(usage)
}

/// `read_dir` that treats an absent directory as an empty scan (fresh or
/// legacy volumes may not have created every subdirectory yet) while
/// propagating every other failure loudly.
fn read_dir_if_present(dir: &Path) -> Result<Option<std::fs::ReadDir>> {
    match std::fs::symlink_metadata(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
        Ok(metadata) if metadata.file_type().is_dir() => Ok(Some(std::fs::read_dir(dir)?)),
        // A symlink or non-directory at an owned subdirectory name is not a
        // volume-owned directory scan target. The root scan still counts the
        // entry itself as unrecognized; never follow it outside the volume.
        Ok(_) => Ok(None),
    }
}

/// Whether an event only deletes namespace entries (or is empty). Pure
/// deletes are exempt from the physical ceiling's journal gate so an
/// over-limit volume can still shrink; their journal frame growth is
/// real and remains visible in `physical_usage`.
fn event_is_pure_delete(event: &Event) -> bool {
    match event {
        Event::CommitBatch {
            upserts, deletes, ..
        } => upserts.is_empty() && !deletes.is_empty(),
        Event::CommitGroup { batches, .. } => {
            batches.iter().all(|batch| batch.upserts.is_empty())
                && batches.iter().any(|batch| !batch.deletes.is_empty())
        }
        Event::CommitGroupV2 {
            batches, payloads, ..
        } => {
            payloads.is_empty()
                && batches.iter().all(|batch| batch.upserts.is_empty())
                && batches.iter().any(|batch| !batch.deletes.is_empty())
        }
        Event::MergeCommit {
            upserts, deletes, ..
        } => upserts.is_empty() && !deletes.is_empty(),
        _ => false,
    }
}

/// Worldline a commit event targets (for error scope), or `volume` for
/// events with no branch attribution (forks, DAG records, revocations).
fn event_scope(event: &Event) -> String {
    match event {
        Event::CommitBatch { worldline, .. } => worldline.clone(),
        Event::MergeCommit { target, .. } => target.clone(),
        Event::CommitGroup { batches, .. } | Event::CommitGroupV2 { batches, .. } => batches
            .first()
            .map(|batch| batch.worldline.clone())
            .unwrap_or_else(|| "volume".to_string()),
        _ => "volume".to_string(),
    }
}

fn manifest_path(dir: &Path, tx: u64) -> PathBuf {
    dir.join(format!("{tx:016x}.manifest"))
}

fn manifest_tx_from_path(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".manifest")?;
    u64::from_str_radix(stem, 16).ok()
}

fn manifest_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut segments = Vec::new();
    // `exists()` cannot distinguish "no manifests dir" from "cannot
    // stat it" — scanning zero manifests when the directory is merely
    // unreachable would replay state without its anchors silently.
    match std::fs::metadata(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => {
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if let Some(tx) = manifest_tx_from_path(&path) {
                    segments.push((tx, path));
                }
            }
        }
    }
    segments.sort_by_key(|(tx, _)| *tx);
    Ok(segments)
}

fn write_manifest(root: &Path, tx: u64, manifest: &Manifest) -> Result<()> {
    let dir = root.join("manifests");
    std::fs::create_dir_all(&dir)?;
    let final_path = manifest_path(&dir, tx);
    let tmp_path = dir.join(format!("{tx:016x}.manifest.tmp"));
    let mut payload = bincode::serialize(manifest)?;
    // CRC32 trailer: without it, a flipped byte in e.g. `last_tx` would
    // deserialize into a plausible-but-wrong replay base. Readers fall
    // back to the journal when the checksum does not verify.
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&payload);
    payload.extend_from_slice(&hasher.finalize().to_le_bytes());
    {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&payload)?;
        file.sync_data()?;
    }
    volume_fault("manifest-tmp-synced");
    std::fs::rename(tmp_path, final_path)?;
    volume_fault("manifest-renamed");
    File::open(&dir)?.sync_all()?;
    Ok(())
}

/// Derive the at-rest chunk encryption key from the volume's capability
/// key file (32 random bytes, mode 0600, created on first writable open).
/// Domain-separated via BLAKE3 KDF so token-signing and chunk-encryption
/// keys are independent. Returns `None` when no usable key file exists
/// (legacy/plaintext volumes remain readable; encrypted chunks then fail
/// loudly on decode instead of returning garbage).
fn suffixed_path(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn sync_key_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_directory(parent)
}

fn write_capability_key_overwrite(path: &Path, key: &[u8; 32]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    // Sidecars can be load-bearing during interrupted rotations. Never expose
    // a truncated destination: write a private temporary file, sync it, then
    // atomically rename it over the prior sidecar and sync the parent entry.
    let tmp_path = suffixed_path(path, ".tmp");
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp_path)?;
        file.write_all(&crate::capability::serialize_capability_key(key))?;
        file.sync_data()?;
    }
    volume_fault("key-overwrite-pre-rename");
    std::fs::rename(&tmp_path, path)?;
    volume_fault("key-overwrite-pre-dirsync");
    sync_key_parent(path)?;
    Ok(())
}

fn path_inside(path: &Path, root: &Path) -> bool {
    fn normalized_absolute(path: &Path) -> PathBuf {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(path)
        };
        let mut normalized = PathBuf::new();
        for component in absolute.components() {
            match component {
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir => {
                    normalized.pop();
                }
                other => normalized.push(other.as_os_str()),
            }
        }
        normalized
    }
    normalized_absolute(path).starts_with(normalized_absolute(root))
}

/// True when any retained WAL commit carries an encrypted chunk payload.
/// The slab-only custody check cannot see those, and minting a fresh key
/// over them would make acknowledged data permanently undecodable.
fn journal2_has_encrypted_payloads(dir: &Path) -> Result<bool> {
    let mut found = false;
    for (_, path) in combined_journal_segments(dir)? {
        if found {
            break;
        }
        for_each_journal_event(&path, &mut |event| {
            if let Event::CommitGroupV2 { payloads, .. } = &event {
                if payloads
                    .iter()
                    .any(|(_, bytes)| bytes.first() == Some(&crate::slab::TAG_ENCRYPTED))
                {
                    found = true;
                }
            }
        })?;
    }
    Ok(found)
}

fn encrypted_chunks_present(
    slab_files: &BTreeMap<u64, Arc<File>>,
    chunks: &im::HashMap<Hash, ChunkRef>,
) -> Result<bool> {
    for chunk in chunks.values().filter(|chunk| chunk.compressed) {
        let Some(file) = slab_files.get(&chunk.slab_id) else {
            continue;
        };
        let mut tag = [0u8; 1];
        read_exact_at(file, &mut tag, chunk.offset + ENTRY_HEADER_LEN)?;
        if tag[0] == crate::slab::TAG_ENCRYPTED {
            return Ok(true);
        }
    }
    Ok(false)
}

fn derive_encryption_key(capability_key: &[u8; 32]) -> [u8; 32] {
    // On-disk key-derivation domain: FROZEN. It predates the Banyan
    // rename and must never follow the product name, or every existing
    // encrypted volume (and the compatibility fixtures) becomes unreadable.
    blake3::derive_key("agentfs volume chunk encryption v1", capability_key)
}

fn load_encryption_keys(root: &Path, strict_sidecars: bool) -> Result<Vec<[u8; 32]>> {
    let mut keys = Vec::new();
    if let Ok(bytes) = std::fs::read(root.join("capability.key")) {
        if let Some(key) = crate::capability::parse_capability_key(&bytes) {
            keys.push(derive_encryption_key(&key));
        }
    }
    // Both sidecars are decryption-only recovery material. `.next` is never
    // the primary domain, but loading a valid staged key lets normalization
    // recover chunks when a pre-activation replacement copy is the only
    // scan-visible copy after unrelated slab damage. A corrupt sidecar fails
    // writable opens: silently ignoring it can leave scan-preferred data
    // undecryptable while new writes continue.
    for name in ["capability.key.next", "capability.key.prev"] {
        let path = root.join(name);
        if !path_present(&path)? {
            continue;
        }
        match crate::capability::read_capability_key_file(&path) {
            Ok(key) => {
                let derived = derive_encryption_key(&key);
                if !keys.contains(&derived) {
                    keys.push(derived);
                }
            }
            Err(error) if strict_sidecars => return Err(error),
            Err(_) => {}
        }
    }
    Ok(keys)
}

/// Manifests are replay accelerators, never truth: an unreadable or
/// older-version manifest yields `None` and the caller replays the journal
/// from genesis instead of failing the open.
fn try_load_manifest(path: &Path) -> Option<State> {
    let bytes = std::fs::read(path).ok()?;
    // Current format: bincode payload + CRC32 trailer. A checksum mismatch
    // means corruption: fall through to the legacy decode below, which
    // rejects new-format files (trailing CRC bytes) but still accepts
    // genuine pre-CRC manifests written by older versions.
    if bytes.len() > 4 {
        let (payload, crc_bytes) = bytes.split_at(bytes.len() - 4);
        let expected = u32::from_le_bytes(crc_bytes.try_into().expect("slice len"));
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(payload);
        if hasher.finalize() == expected {
            if let Ok(manifest) = bincode::deserialize(payload) {
                return state_from_manifest(manifest).ok();
            }
        }
    }
    // Legacy pre-CRC format: strict decode (reject trailing bytes) so a
    // corrupted current-format file — payload plus CRC trailer — can
    // never slip through this path with its damage undetected.
    let manifest: Manifest = bincode::options()
        .with_fixint_encoding()
        .deserialize(&bytes)
        .ok()?;
    state_from_manifest(manifest).ok()
}

/// Durable prune watermark: journal segments (and therefore historical
/// states) before this transaction have been intentionally discarded.
/// `0` means nothing was pruned.
fn prune_watermark(root: &Path) -> Result<u64> {
    let path = root.join(PRUNE_WATERMARK_FILE);
    let corrupt = |root: &Path| {
        Error::CorruptJournal(format!(
            "unreadable prune watermark at {}",
            root.join(PRUNE_WATERMARK_FILE).display()
        ))
    };
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let mut lines = text.lines();
            let digits = lines.next().ok_or_else(|| corrupt(root))?;
            let watermark: u64 = digits.trim().parse().map_err(|_| corrupt(root))?;
            if let Some(crc_line) = lines.next() {
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(digits.trim().as_bytes());
                let expected = format!("{:08x}", hasher.finalize());
                if crc_line.trim() != expected {
                    return Err(corrupt(root));
                }
            }
            Ok(watermark)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error.into()),
    }
}

/// A manifest is only usable when the transaction embedded in its payload
/// equals the transaction in its filename. A renamed or misplaced manifest
/// would otherwise seed replay at the wrong base (possibly ahead of the
/// requested historical target), so mismatches are skipped and reported by
/// `doctor` instead.
fn usable_manifest(tx: u64, path: &Path) -> Option<State> {
    try_load_manifest(path).filter(|state| state.last_tx == tx)
}

fn load_manifest_at_or_before(root: &Path, limit: u64) -> Result<Option<State>> {
    let segments = manifest_segments(&root.join("manifests"))?;
    for (tx, path) in segments.iter().rev().filter(|(tx, _)| *tx <= limit) {
        if let Some(state) = usable_manifest(*tx, path) {
            return Ok(Some(state));
        }
    }
    Ok(None)
}

fn load_latest_manifest(root: &Path) -> Result<Option<State>> {
    let segments = manifest_segments(&root.join("manifests"))?;
    for (tx, path) in segments.iter().rev() {
        if let Some(state) = usable_manifest(*tx, path) {
            return Ok(Some(state));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta_with_object(object: u64) -> FileMeta {
        FileMeta {
            object,
            size: 1,
            chunks: Vec::new(),
            attrs: BTreeMap::new(),
            provenance: Vec::new(),
            created_tx: 1,
            modified_tx: 1,
        }
    }

    /// Object-qualified mutations are compare-and-swap: the caller proves
    /// which object it validated, and the volume refuses to land the
    /// mutation when a concurrent unlink/recreate has swapped the object at
    /// that path. Without the expectation the same write would silently
    /// mutate the replacement object — the validate-then-mutate race.
    #[test]
    fn object_qualified_write_rejects_swapped_and_vacated_objects() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        volume
            .put("main", "a.txt", incompressible_bytes(1, 64))
            .expect("seed write");
        let original = volume
            .list("main", "")
            .expect("list")
            .into_iter()
            .find(|f| f.path == "a.txt")
            .expect("a.txt present")
            .object;

        // Correct expectation commits.
        volume
            .write_range_object_qualified(
                "main",
                "a.txt",
                0,
                b"AA",
                WriteOptions::default(),
                original,
            )
            .expect("matching expectation commits");

        // Unlink + recreate swaps the object identity at the path.
        volume
            .delete_batch("main", &["a.txt".to_string()])
            .expect("delete");
        volume
            .put("main", "a.txt", incompressible_bytes(2, 64))
            .expect("recreate");
        let replacement = volume
            .list("main", "")
            .expect("list")
            .into_iter()
            .find(|f| f.path == "a.txt")
            .expect("a.txt present")
            .object;
        assert_ne!(
            original, replacement,
            "recreate must allocate a fresh object"
        );

        // The stale expectation must reject with StaleObject naming both ids.
        let err = volume
            .write_range_object_qualified(
                "main",
                "a.txt",
                0,
                b"BB",
                WriteOptions::default(),
                original,
            )
            .expect_err("stale expectation must reject");
        match err {
            Error::StaleObject {
                path,
                expected,
                actual,
            } => {
                assert_eq!(path, "a.txt");
                assert_eq!(expected, original);
                assert_eq!(actual, Some(replacement));
            }
            other => panic!("expected StaleObject, got {other:?}"),
        }

        // A vacated path rejects too: the validated object no longer exists
        // anywhere at that path.
        volume
            .delete_batch("main", &["a.txt".to_string()])
            .expect("delete again");
        let err = volume
            .write_range_object_qualified(
                "main",
                "a.txt",
                0,
                b"CC",
                WriteOptions::default(),
                replacement,
            )
            .expect_err("vacated path must reject");
        assert!(
            matches!(err, Error::StaleObject { actual: None, .. }),
            "expected StaleObject with actual None, got {err:?}"
        );

        // And the correct expectation still commits against the recreation,
        // proving the check is not just a blanket refusal.
        volume
            .put("main", "a.txt", incompressible_bytes(3, 64))
            .expect("recreate again");
        let current = volume
            .list("main", "")
            .expect("list")
            .into_iter()
            .find(|f| f.path == "a.txt")
            .expect("a.txt present")
            .object;
        volume
            .write_range_object_qualified(
                "main",
                "a.txt",
                0,
                b"DD",
                WriteOptions::default(),
                current,
            )
            .expect("correct expectation commits after recreation");
    }

    /// A version-1 (raw) entry serves bytes under whatever hash its header
    /// declares — the on-disk shape of a corrupted legacy entry. Every read
    /// must verify the payload against that declared hash; this branch
    /// previously returned bytes with no check at all.
    #[test]
    fn read_chunk_part_verifies_uncompressed_v1_payload() {
        use std::os::unix::fs::FileExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        volume
            .put("main", "seed.bin", incompressible_bytes(1, 128))
            .expect("seed write");

        // Forge a well-formed version-1 entry whose header declares a hash
        // its payload does not satisfy.
        let forged_payload = incompressible_bytes(9, 96);
        let forged_hash = [0x5au8; 32];
        let slab_file = volume
            .slabs
            .read()
            .unwrap()
            .get(&1)
            .cloned()
            .expect("slab 1 open");
        let at = slab_file.metadata().expect("slab meta").len();
        let header = encode_entry_header(&forged_hash, forged_payload.len() as u32, ENTRY_VERSION);
        slab_file
            .write_all_at(&header, at)
            .and_then(|()| slab_file.write_all_at(&forged_payload, at + ENTRY_HEADER_LEN))
            .expect("append forged v1 entry");
        drop(slab_file);
        drop(volume);

        let reopened = Volume::open(&root).expect("reopen scans forged entry");
        let desc = ChunkDesc {
            hash: forged_hash,
            len: forged_payload.len() as u32,
        };
        for (start, len) in [(0u64, forged_payload.len() as u64), (8u64, 32u64)] {
            let outcome = reopened.read_chunk_part(&desc, start, len);
            assert!(
                matches!(outcome, Err(Error::CorruptSlab { .. })),
                "corrupt v1 entry served through read_chunk_part({start}, {len}): {outcome:?}"
            );
        }
        // The io_uring batched path backs read_file_meta — the forged entry
        // must be refused there too.
        let batched = reopened.read_chunks_batched(&[desc]);
        assert!(
            matches!(batched, Err(Error::CorruptSlab { .. })),
            "corrupt v1 entry served through read_chunks_batched: {batched:?}"
        );
    }

    /// A tagged v2 entry whose payload no longer satisfies its declared hash
    /// must be refused by partial reads too: the whole chunk is decoded
    /// either way, so only verifying on full-length reads let corrupted
    /// bytes through every ranged read.
    #[test]
    fn read_chunk_part_verifies_partial_decoded_chunk() {
        use std::os::unix::fs::FileExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        volume
            .put("main", "seed.bin", incompressible_bytes(1, 128))
            .expect("seed write");

        // Forge a version-2 tagged entry: header declares the hash of the
        // ORIGINAL content while the stored payload carries corrupted bytes
        // — the on-disk shape of a bit-rotted chunk under a valid header.
        // Inner payload: TAG_RAW (0) + u32 logical len + data.
        let mut corrupt = incompressible_bytes(7, 48);
        corrupt[32] ^= 0xFF;
        let declared_hash = *blake3::hash(&incompressible_bytes(7, 48)).as_bytes();
        let mut payload = vec![0u8];
        payload.extend_from_slice(&(corrupt.len() as u32).to_le_bytes());
        payload.extend_from_slice(&corrupt);
        let slab_file = volume
            .slabs
            .read()
            .unwrap()
            .get(&1)
            .cloned()
            .expect("slab 1 open");
        let at = slab_file.metadata().expect("slab meta").len();
        let header =
            encode_entry_header(&declared_hash, payload.len() as u32, ENTRY_VERSION_TAGGED);
        slab_file
            .write_all_at(&header, at)
            .and_then(|()| slab_file.write_all_at(&payload, at + ENTRY_HEADER_LEN))
            .expect("append forged tagged entry");
        drop(slab_file);
        drop(volume);

        let reopened = Volume::open(&root).expect("reopen scans forged entry");
        let desc = ChunkDesc {
            hash: declared_hash,
            len: corrupt.len() as u32,
        };
        for (start, len) in [(0u64, 40u64), (16u64, 24u64)] {
            let outcome = reopened.read_chunk_part(&desc, start, len);
            assert!(
                matches!(outcome, Err(Error::CorruptSlab { .. })),
                "corrupt tagged chunk served through partial read ({start}, {len}): {outcome:?}"
            );
        }
    }

    #[test]
    fn repeated_partial_reads_reuse_verified_decoded_chunk() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        let data = incompressible_bytes(17, 4096);
        volume
            .put("main", "cached.bin", data.clone())
            .expect("write");
        // Writes now seed the verified cache for whole-file chunks. Clear it
        // here so this regression continues to exercise the slab/pending
        // decode-and-publish path rather than the write-time cache entry.
        {
            let mut cache = volume.verified_chunks.lock().expect("cache lock");
            cache.entries.clear();
            cache.order.clear();
            cache.backings.clear();
            cache.bytes = 0;
        }
        let desc = ChunkDesc {
            hash: *blake3::hash(&data).as_bytes(),
            len: data.len() as u32,
        };

        assert_eq!(
            volume
                .read_chunk_part(&desc, 0, 128)
                .expect("first partial"),
            data[..128]
        );
        assert_eq!(
            volume
                .verified_chunks
                .lock()
                .expect("cache lock")
                .entries
                .len(),
            1
        );
        assert_eq!(
            volume
                .read_chunk_part(&desc, 128, 256)
                .expect("cached partial"),
            data[128..384]
        );
    }

    #[test]
    fn verified_cache_backing_transfer_keeps_physical_accounting() {
        // Slices of one shared allocation must cost the allocation once,
        // never per-slice; eviction of the accounting carrier moves its
        // share to a survivor so `bytes` mirrors the physical pin exactly.
        let mut cache = VerifiedChunkCache::new(4096);
        let backing = Arc::new(vec![7u8; 700]);
        let h1 = [1u8; 32];
        let h2 = [2u8; 32];
        let h3 = [3u8; 32];
        cache.insert(h1, Arc::clone(&backing), 0, 100);
        assert_eq!(cache.bytes, 700);
        cache.insert(h2, Arc::clone(&backing), 100, 100);
        cache.insert(h3, Arc::clone(&backing), 200, 100);
        assert_eq!(cache.bytes, 700);
        // The carrier (h1) leaves first: pin survives in h2/h3, so the
        // accounted bytes must not move.
        cache.remove_entry(&h1);
        assert_eq!(cache.bytes, 700);
        cache.remove_entry(&h2);
        assert_eq!(cache.bytes, 700);
        cache.remove_entry(&h3);
        assert_eq!(cache.bytes, 0);
        assert!(cache.backings.is_empty());
        // Unshared entries behave exactly as before: cost is their length.
        cache.insert(h1, Arc::new(vec![3u8; 250]), 0, 250);
        assert_eq!(cache.bytes, 250);
        cache.remove_entry(&h1);
        assert_eq!(cache.bytes, 0);
    }

    #[test]
    fn repeated_full_reads_populate_verified_cache() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        let data = incompressible_bytes(23, 4096);
        volume.put("main", "full.bin", data.clone()).expect("write");
        {
            let mut cache = volume.verified_chunks.lock().expect("cache lock");
            cache.entries.clear();
            cache.order.clear();
            cache.backings.clear();
            cache.bytes = 0;
        }
        let desc = ChunkDesc {
            hash: *blake3::hash(&data).as_bytes(),
            len: data.len() as u32,
        };
        assert_eq!(
            volume
                .read_chunk_part(&desc, 0, desc.len as u64)
                .expect("first full"),
            data
        );
        assert_eq!(
            volume
                .verified_chunks
                .lock()
                .expect("cache lock")
                .entries
                .len(),
            1,
            "verified full read must populate the cache for repeats"
        );
        assert_eq!(
            volume
                .read_chunk_part(&desc, 0, desc.len as u64)
                .expect("cached full"),
            data
        );
    }

    #[test]
    fn verified_chunk_cache_evicts_oldest_bytes() {
        let mut cache = VerifiedChunkCache::new(1024);
        let a = Arc::new(vec![1u8; 700]);
        let b = Arc::new(vec![2u8; 700]);
        let hash_a = [1u8; 32];
        let hash_b = [2u8; 32];
        cache.insert(hash_a, a, 0, 700);
        cache.insert(hash_b, b, 0, 700);
        assert!(cache.get(&hash_a).is_none());
        assert!(cache.get(&hash_b).is_some());
        assert!(cache.bytes <= 1024);
    }

    #[test]
    fn verified_chunk_cache_pure_hits_do_not_grow_order_unbounded() {
        let mut cache = VerifiedChunkCache::new(4096);
        let hash = [7u8; 32];
        cache.insert(hash, Arc::new(vec![3u8; 128]), 0, 128);
        for _ in 0..2048 {
            assert!(cache.get(&hash).is_some());
        }
        assert!(
            cache.order.len() <= cache.entries.len() * 4 + 64,
            "hit-only order queue grew to {} records",
            cache.order.len()
        );
    }

    /// Regression: duplicate/conflicting paths within one replayed batch
    /// must keep `object_refs` identical to a recount of the final files
    /// map. Live commit constructors validate disjointness, but a crafted
    /// journal/replication event must not be able to desync the index
    /// (which would silently skip hard-link copy-on-write propagation).
    #[test]
    fn apply_commit_parts_object_refs_survive_duplicate_paths() {
        fn seeded_state() -> State {
            let mut state = fresh_state();
            let world = state.worldlines.get_mut("main").unwrap();
            world.files.insert("p".to_string(), meta_with_object(1));
            world.object_refs.insert(1, 1);
            state
        }

        // Duplicate upsert of one path, rebinding twice.
        let mut state = seeded_state();
        apply_commit_parts(
            &mut state,
            "main",
            &[
                ("p".to_string(), meta_with_object(2)),
                ("p".to_string(), meta_with_object(3)),
            ],
            &[],
        )
        .unwrap();
        let world = state.worldlines.get("main").unwrap();
        assert_eq!(world.files.get("p").unwrap().object, 3);
        assert_eq!(world.object_refs, object_refs_of(&world.files));

        // Upsert then delete of the same path in one batch.
        let mut state = seeded_state();
        apply_commit_parts(
            &mut state,
            "main",
            &[("p".to_string(), meta_with_object(2))],
            &["p".to_string()],
        )
        .unwrap();
        let world = state.worldlines.get("main").unwrap();
        assert!(world.files.is_empty());
        assert_eq!(world.object_refs, object_refs_of(&world.files));

        // Duplicate delete of the same path.
        let mut state = seeded_state();
        apply_commit_parts(&mut state, "main", &[], &["p".to_string(), "p".to_string()]).unwrap();
        let world = state.worldlines.get("main").unwrap();
        assert!(world.files.is_empty());
        assert_eq!(world.object_refs, object_refs_of(&world.files));
    }

    fn incompressible_bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(len);
        let mut counter = seed;
        while bytes.len() < len {
            bytes.extend_from_slice(blake3::hash(&counter.to_le_bytes()).as_bytes());
            counter = counter.wrapping_add(1);
        }
        bytes.truncate(len);
        bytes
    }

    #[test]
    fn gc_replacement_raises_active_slab_even_when_active_was_not_victim() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");

        volume
            .put("main", "keep.bin", incompressible_bytes(1, 512))
            .expect("write keep");
        volume
            .put("main", "dead.bin", incompressible_bytes(2, 512))
            .expect("write dead");
        // WAL commits keep content journal-resident; materialize so the slab
        // layout this test exercises is real.
        volume.backfill_journal().expect("materialize");
        assert_eq!(volume.active_slab.lock().unwrap().id, 1);

        // Force the next write into slab 2 without needing a 1 GiB fixture.
        // Slab 1 then contains both live (`keep`) and dead victim content while
        // the active slab is not itself a GC victim. Make the spill chunk
        // too large for WAL inline carrying so streaming keeps the slab-first
        // path and this is a real slab rotation.
        let slab1_len = volume.active_slab.lock().unwrap().len;
        volume.active_slab.lock().unwrap().max_bytes = slab1_len;
        let mut spill = std::io::Cursor::new(incompressible_bytes(3, WAL_MAX_INLINE + 1));
        volume
            .commit_streaming_group_with_options(
                vec![StreamingWorldlineBatch::new(
                    "main",
                    vec![StreamingWrite::new("spill.bin", &mut spill)],
                    Vec::new(),
                )],
                WriteOptions::default(),
            )
            .expect("write spill");
        assert_eq!(volume.active_slab.lock().unwrap().id, 2);

        volume
            .delete_batch("main", &["dead.bin".to_string()])
            .expect("delete dead");
        let report = volume
            .collect_garbage_with_options(GcOptions {
                force: true,
                reclaim_history: true,
                ..Default::default()
            })
            .expect("gc");
        assert!(report.copied_chunks >= 1);

        // The replacement slab is above every pre-GC slab and must become the
        // active append target. Otherwise the next rotation can collide with
        // the GC replacement and corrupt placements.
        let active_id = volume.active_slab.lock().unwrap().id;
        assert_eq!(active_id, 3, "GC did not seal the non-victim active slab");
        let max_slab_id = volume
            .slabs
            .read()
            .unwrap()
            .keys()
            .next_back()
            .copied()
            .unwrap();
        assert_eq!(active_id, max_slab_id);

        // Exercise the rotation path that previously reused the GC slab id.
        let len = volume.active_slab.lock().unwrap().len;
        volume.active_slab.lock().unwrap().max_bytes = len;
        let mut post_gc = std::io::Cursor::new(incompressible_bytes(4, WAL_MAX_INLINE + 1));
        volume
            .commit_streaming_group_with_options(
                vec![StreamingWorldlineBatch::new(
                    "main",
                    vec![StreamingWrite::new("post-gc.bin", &mut post_gc)],
                    Vec::new(),
                )],
                WriteOptions::default(),
            )
            .expect("post-gc write");
        assert_eq!(volume.active_slab.lock().unwrap().id, 4);
        assert_eq!(volume.verify().expect("verify").bad_chunks, 0);
        assert_eq!(
            volume.get("main", "keep.bin").unwrap(),
            incompressible_bytes(1, 512)
        );
        assert_eq!(
            volume.get("main", "spill.bin").unwrap(),
            incompressible_bytes(3, WAL_MAX_INLINE + 1)
        );
        assert_eq!(
            volume.get("main", "post-gc.bin").unwrap(),
            incompressible_bytes(4, WAL_MAX_INLINE + 1)
        );

        drop(volume);
        let reopened = Volume::open(&root).expect("reopen");
        assert_eq!(reopened.verify().expect("reopened verify").bad_chunks, 0);
        assert_eq!(
            reopened.get("main", "post-gc.bin").unwrap(),
            incompressible_bytes(4, WAL_MAX_INLINE + 1)
        );
    }

    #[test]
    fn parallel_slab_group_writes_roundtrip() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        let payloads: Vec<Vec<u8>> = (0..8)
            .map(|seed| incompressible_bytes(seed, WAL_MAX_INLINE + 32 * 1024))
            .collect();
        let writes: Vec<WriteFile> = payloads
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, data)| WriteFile::new(format!("large-{index}.bin"), data))
            .collect();
        volume
            .put_batch_with_options(
                "main",
                writes,
                WriteOptions {
                    durability: Durability::Relaxed,
                },
            )
            .expect("write large batch");
        assert_eq!(volume.verify().expect("verify").bad_chunks, 0);
        for (index, expected) in payloads.iter().enumerate() {
            assert_eq!(
                volume
                    .get("main", &format!("large-{index}.bin"))
                    .expect("read large file"),
                *expected
            );
        }
        drop(volume);
        let reopened = Volume::open(&root).expect("reopen");
        assert_eq!(reopened.verify().expect("reopened verify").bad_chunks, 0);
        for (index, expected) in payloads.iter().enumerate() {
            assert_eq!(
                reopened
                    .get("main", &format!("large-{index}.bin"))
                    .expect("reopened read large file"),
                *expected
            );
        }
    }

    #[test]
    fn parallel_slab_body_without_magic_recovers_as_tail() {
        parallel_slab_body_without_magic_recovers_as_tail_case(
            "volume::tests::parallel_slab_body_without_magic_recovers_as_tail",
        );
    }

    #[test]
    fn pipelined_slab_body_without_magic_recovers_as_tail() {
        parallel_slab_body_without_magic_recovers_as_tail_case(
            "volume::tests::pipelined_slab_body_without_magic_recovers_as_tail",
        );
    }

    fn parallel_slab_body_without_magic_recovers_as_tail_case(test_name: &str) {
        let pipelined = test_name.contains("pipelined");
        let payload_len = if pipelined {
            1024 * 1024
        } else {
            WAL_MAX_INLINE + 32 * 1024
        };
        let file_count = if pipelined { 5 } else { 8 };
        if std::env::var_os("BANYAN_PARALLEL_FAULT_CHILD").is_some() {
            let root = PathBuf::from(
                std::env::var("BANYAN_PARALLEL_FAULT_ROOT").expect("parallel fault root"),
            );
            let volume = Volume::open(&root).expect("child open");
            let writes: Vec<WriteFile> = (0..file_count)
                .map(|seed| {
                    WriteFile::new(
                        format!("parallel-{seed}.bin"),
                        incompressible_bytes(seed, payload_len),
                    )
                })
                .collect();
            volume
                .put_batch_with_options(
                    "main",
                    writes,
                    WriteOptions {
                        durability: Durability::Relaxed,
                    },
                )
                .expect("child parallel commit");
            std::process::exit(42);
        }

        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        {
            let volume = Volume::create(&root).expect("create volume");
            volume
                .put("main", "committed.bin", b"acknowledged".to_vec())
                .expect("acknowledged commit");
        }

        let output = std::process::Command::new(std::env::current_exe().expect("current exe"))
            .args([test_name, "--exact", "--nocapture"])
            .env("BANYAN_PARALLEL_FAULT_CHILD", "1")
            .env("BANYAN_PARALLEL_FAULT_ROOT", &root)
            .env("BANYAN_VOLUME_FAULT", "commit-parallel-slab-body-written")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .expect("spawn parallel fault child");
        assert_eq!(
            output.status.code(),
            Some(137),
            "child must die after parallel slab bodies and before entry magic: {:?}",
            output.status
        );

        let volume = Volume::open(&root).expect("reopen after parallel body crash");
        assert_eq!(
            volume.get("main", "committed.bin").expect("committed read"),
            b"acknowledged"
        );
        assert!(volume.get("main", "parallel-0.bin").is_err());
        assert_eq!(volume.verify().expect("verify").bad_chunks, 0);

        let payloads: Vec<Vec<u8>> = (0..file_count)
            .map(|seed| incompressible_bytes(seed, payload_len))
            .collect();
        let writes: Vec<WriteFile> = payloads
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, data)| WriteFile::new(format!("parallel-{index}.bin"), data))
            .collect();
        volume
            .put_batch_with_options(
                "main",
                writes,
                WriteOptions {
                    durability: Durability::Relaxed,
                },
            )
            .expect("retry parallel batch");
        assert_eq!(volume.verify().expect("verify retry").bad_chunks, 0);
        for (index, expected) in payloads.iter().enumerate() {
            assert_eq!(
                volume
                    .get("main", &format!("parallel-{index}.bin"))
                    .expect("retry read"),
                *expected
            );
        }
    }

    #[test]
    fn writable_open_participates_in_snapshot_lock_protocol() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        drop(Volume::create(&root).expect("create volume"));

        let snapshot = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(SNAPSHOT_LOCK_FILE))
            .expect("open snapshot lock");
        rustix::fs::flock(&snapshot, rustix::fs::FlockOperation::LockExclusive)
            .expect("exclusive snapshot lock");

        let (tx, rx) = std::sync::mpsc::channel();
        let thread_root = root.clone();
        let opener = std::thread::spawn(move || {
            let result = Volume::open(&thread_root);
            let _ = tx.send(result.map(|_| ()).map_err(|error| error.to_string()));
        });
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(250))
                .is_err(),
            "writable open proceeded while a snapshot held the lock exclusively"
        );
        rustix::fs::flock(&snapshot, rustix::fs::FlockOperation::Unlock).expect("unlock snapshot");
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .expect("writable open did not finish after snapshot release")
            .expect("writable open");
        opener.join().expect("join opener");
    }

    #[test]
    fn qualified_ops_report_stale_for_vacated_paths_and_pinned_reads() {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        let volume = Volume::create(&root).expect("create volume");
        volume
            .put_batch(
                "main",
                vec![WriteFile::new("file", b"hello world".to_vec())],
            )
            .expect("seed file");
        let object = volume.stat("main", "file").expect("stat").object;

        // Pinned reads: matching object reads the bytes; a wrong object
        // surfaces StaleObject rather than reading anything.
        assert_eq!(
            volume
                .read_range_object_qualified("main", "file", 0, 5, object)
                .expect("qualified read"),
            b"hello"
        );
        let stale = volume
            .read_range_object_qualified("main", "file", 0, 5, object + 1)
            .expect_err("mismatched object must fail");
        assert!(
            matches!(stale, Error::StaleObject { actual: Some(actual), .. } if actual == object),
            "wrong object reports the actual identity: {stale:?}"
        );

        // Replacement at the same path (delete + recreate, the shape a
        // broker swap takes): reads pinned to the pre-replacement object
        // fail rather than returning replacement bytes.
        volume
            .delete_batch("main", &["file".to_string()])
            .expect("delete for replacement");
        volume
            .put_batch(
                "main",
                vec![WriteFile::new("file", b"replacement!".to_vec())],
            )
            .expect("replace file");
        let replacement = volume.stat("main", "file").expect("stat").object;
        assert_ne!(object, replacement, "replacement must change identity");
        let stale = volume
            .read_range_object_qualified("main", "file", 0, 5, object)
            .expect_err("read pinned to the pre-replacement object must fail");
        assert!(
            matches!(stale, Error::StaleObject { actual: Some(actual), .. } if actual == replacement),
            "replacement surfaces its own identity: {stale:?}"
        );
        assert_eq!(
            volume
                .read_range_object_qualified("main", "file", 0, 5, replacement)
                .expect("read pinned to the replacement object"),
            b"repla"
        );

        // Vacated paths: qualified truncate and attr updates report
        // StaleObject(actual: None), not FileNotFound; unqualified callers
        // still see FileNotFound.
        volume
            .delete_batch("main", &["file".to_string()])
            .expect("delete file");
        let stale = volume
            .read_range_object_qualified("main", "file", 0, 5, object)
            .expect_err("read pinned to a vacated path must fail");
        assert!(
            matches!(stale, Error::StaleObject { expected: seen, actual: None, .. } if seen == object),
            "vacated pinned read reports StaleObject with no actual: {stale:?}"
        );
        let stale = volume
            .truncate_file_object_qualified(
                "main",
                "file",
                4,
                WriteOptions::default(),
                Some(object),
            )
            .expect_err("truncate of a vacated path with an expectation must fail");
        assert!(
            matches!(stale, Error::StaleObject { expected, actual: None, .. } if expected == object),
            "vacated truncate reports StaleObject with no actual: {stale:?}"
        );
        let missing = volume
            .truncate_file_object_qualified("main", "file", 4, WriteOptions::default(), None)
            .expect_err("unqualified truncate of a vacated path must fail");
        assert!(
            matches!(missing, Error::FileNotFound(..)),
            "unqualified vacated truncate reports FileNotFound: {missing:?}"
        );
        let stale = volume
            .update_file_attrs_object_qualified(
                "main",
                "file",
                [("k".to_string(), Some("v".to_string()))]
                    .into_iter()
                    .collect(),
                Some(object),
            )
            .expect_err("attr update of a vacated path with an expectation must fail");
        assert!(
            matches!(stale, Error::StaleObject { actual: None, .. }),
            "vacated attr update reports StaleObject with no actual: {stale:?}"
        );

        // Qualified batch deletes: an expectation on an absent path
        // surfaces StaleObject even when the delete target is missing —
        // expectations validate before the per-path existence lookups.
        let stale = volume
            .delete_batch_object_qualified(
                "main",
                &["file".to_string()],
                WriteOptions::default(),
                &[crate::types::ObjectExpectation {
                    worldline: "main".to_string(),
                    path: "file".to_string(),
                    object,
                }],
            )
            .expect_err("delete with an expectation on the absent path must fail");
        assert!(
            matches!(stale, Error::StaleObject { actual: None, .. }),
            "batch delete reports StaleObject, not FileNotFound: {stale:?}"
        );
        let missing = volume
            .delete_batch("main", &["file".to_string()])
            .expect_err("unqualified delete of an absent path must fail");
        assert!(
            matches!(missing, Error::FileNotFound(..)),
            "unqualified batch delete still reports FileNotFound: {missing:?}"
        );

        // The streaming single-batch commit path validates expectations
        // before its delete-existence lookups, too.
        let stale = volume
            .commit_streaming_batch_object_qualified(
                "main",
                Vec::new(),
                vec!["file".to_string()],
                WriteOptions::default(),
                &[crate::types::ObjectExpectation {
                    worldline: "main".to_string(),
                    path: "file".to_string(),
                    object,
                }],
            )
            .expect_err("streaming delete with an expectation on the absent path must fail");
        assert!(
            matches!(stale, Error::StaleObject { actual: None, .. }),
            "streaming batch delete reports StaleObject, not FileNotFound: {stale:?}"
        );
    }
}
