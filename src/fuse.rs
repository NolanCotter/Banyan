mod cache;

use crate::{FileInfo, Result, Volume, WriteFile};
use cache::{is_native_cache_key, NativeCacheRoot};
use fuser::{
    consts, FileAttr, FileType, Filesystem, KernelConfig, MountOption, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyLseek, ReplyOpen,
    ReplyStatfs, ReplyWrite, ReplyXattr, Request, TimeOrNow,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::{CString, OsStr};
use std::fs::OpenOptions;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TTL: Duration = Duration::from_millis(250);
const ROOT_INO: u64 = 1;
const POSIX_DIR_ATTR: &str = "banyan.posix.type";
const POSIX_MODE_ATTR: &str = "banyan.posix.mode";
const POSIX_UID_ATTR: &str = "banyan.posix.uid";
const POSIX_GID_ATTR: &str = "banyan.posix.gid";
const POSIX_ATIME_ATTR: &str = "banyan.posix.atime";
const POSIX_MTIME_ATTR: &str = "banyan.posix.mtime";
const POSIX_CTIME_ATTR: &str = "banyan.posix.ctime";
const POSIX_BTIME_ATTR: &str = "banyan.posix.btime";
const POSIX_RDEV_ATTR: &str = "banyan.posix.rdev";
const XATTR_ATTR_PREFIX: &str = "banyan.xattr.";
/// User xattrs written by AgentFS v0.1.x releases use the pre-rename
/// namespace. Those entries are committed user data and are never rewritten
/// in place, so projection accepts both namespaces; writes always use the
/// current `banyan.xattr.` keys.
const LEGACY_XATTR_ATTR_PREFIX: &str = "agentfs.xattr.";
const ORPHAN_PREFIX: &str = "\u{1}banyan/orphan";
/// Open-unlinked objects written by AgentFS v0.1.x mounts live in the
/// pre-rename internal namespace. Those keys are committed volume entries,
/// so projection and crash cleanup must recognize both prefixes; newly
/// allocated orphans always use `ORPHAN_PREFIX`.
const LEGACY_ORPHAN_PREFIX: &str = "\u{1}agentfs/orphan";
const MAX_DIRTY_BYTES: usize = 64 * 1024 * 1024;

fn is_orphan_key(key: &str) -> bool {
    key.starts_with(ORPHAN_PREFIX) || key.starts_with(LEGACY_ORPHAN_PREFIX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeKind {
    Directory,
    File,
    Symlink,
    Fifo,
    Socket,
    BlockDevice,
    CharDevice,
}

#[derive(Debug)]
struct FuseNode {
    ino: u64,
    parent: u64,
    kind: NodeKind,
    object: u64,
    size: u64,
    modified_tx: u64,
    mtime: SystemTime,
    key: String,
    attrs: Arc<BTreeMap<String, String>>,
    children: BTreeMap<String, usize>,
    /// Host hardlink count for native-cache entries (0 for volume
    /// objects, which derive nlink from object sharing instead). The
    /// kernel decrements its cached nlink on unlink; under-reporting
    /// drives the count to zero and the kernel kills the shared inode
    /// while other hard links still reference it.
    host_nlink: u32,
    /// Parsed POSIX mode/uid/gid from `attrs` (`None` = absent or
    /// unparsable, i.e. "use the default"). Valid only when
    /// `posix_parsed`; `attr()` falls back to parsing the strings
    /// directly when it is false, so a cache miss can only cost time,
    /// never correctness. Refreshed by `refresh_posix_cache` at index
    /// rebuilds, node construction, and attr mutations.
    posix_mode: Option<u32>,
    posix_uid: Option<u32>,
    posix_gid: Option<u32>,
    posix_parsed: bool,
}

/// Reads one posix projection attribute with fallback to the pre-rename
/// `agentfs.posix.*` namespace. Files written by AgentFS v0.1.x releases
/// carry the legacy keys and namespace entries are never rewritten in
/// place, so both namespaces must project; writes always use the current
/// `banyan.posix.*` keys.
fn posix_attr_get<'a>(attrs: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    if let Some(value) = attrs.get(key) {
        return Some(value.as_str());
    }
    let legacy = key
        .strip_prefix("banyan.")
        .map(|rest| format!("agentfs.{rest}"))?;
    attrs.get(&legacy).map(String::as_str)
}

fn parse_posix_attr(attrs: &BTreeMap<String, String>, key: &str, radix: u32) -> Option<u32> {
    posix_attr_get(attrs, key).and_then(|value| u32::from_str_radix(value, radix).ok())
}

impl FuseNode {
    fn directory(ino: u64, parent: u64, key: String) -> Self {
        Self {
            ino,
            parent,
            kind: NodeKind::Directory,
            object: 0,
            size: 0,
            modified_tx: 0,
            mtime: SystemTime::now(),
            key,
            attrs: Arc::default(),
            children: BTreeMap::new(),
            host_nlink: 0,
            posix_mode: None,
            posix_uid: None,
            posix_gid: None,
            // Callers assign `attrs` after construction (explicit dir
            // markers, native nodes); do not claim the empty map parsed.
            posix_parsed: false,
        }
    }

    fn file(
        ino: u64,
        parent: u64,
        object: u64,
        size: u64,
        modified_tx: u64,
        path: String,
        attrs: impl Into<Arc<BTreeMap<String, String>>>,
    ) -> Self {
        let attrs: Arc<BTreeMap<String, String>> = attrs.into();
        let posix = (
            parse_posix_attr(&attrs, POSIX_MODE_ATTR, 8),
            parse_posix_attr(&attrs, POSIX_UID_ATTR, 10),
            parse_posix_attr(&attrs, POSIX_GID_ATTR, 10),
        );
        Self::file_with_posix(ino, parent, object, size, modified_tx, path, attrs, posix)
    }

    /// File node with the POSIX parse precomputed by the caller.
    /// Batch materialization parses each distinct attrs map once and
    /// reuses the result for every node sharing that map.
    #[allow(clippy::too_many_arguments)]
    fn file_with_posix(
        ino: u64,
        parent: u64,
        object: u64,
        size: u64,
        modified_tx: u64,
        path: String,
        attrs: Arc<BTreeMap<String, String>>,
        posix: (Option<u32>, Option<u32>, Option<u32>),
    ) -> Self {
        Self {
            ino,
            parent,
            kind: NodeKind::File,
            object,
            size,
            modified_tx,
            mtime: SystemTime::now(),
            key: path,
            attrs,
            children: BTreeMap::new(),
            host_nlink: 0,
            posix_mode: posix.0,
            posix_uid: posix.1,
            posix_gid: posix.2,
            posix_parsed: true,
        }
    }

    fn refresh_posix_cache(&mut self) {
        self.posix_mode = parse_posix_attr(&self.attrs, POSIX_MODE_ATTR, 8);
        self.posix_uid = parse_posix_attr(&self.attrs, POSIX_UID_ATTR, 10);
        self.posix_gid = parse_posix_attr(&self.attrs, POSIX_GID_ATTR, 10);
        self.posix_parsed = true;
    }
}

#[derive(Debug)]
struct DirtyWrite {
    offset: u64,
    data: Vec<u8>,
}

impl DirtyWrite {
    fn end(&self) -> u64 {
        self.offset + self.data.len() as u64
    }
}

/// A namespace mutation staged in userspace instead of committed to
/// the volume at CREATE / `open(O_TRUNC)` time. It is merged into the
/// first durable commit for the file (the first writeback flush, or
/// the flush at fsync/flush/release/destroy when no write intervenes),
/// so create+write+fsync and trunc+write+fsync cost one durable commit
/// instead of two. Until that commit lands the mutation is visible
/// only through this mount's projection (its local nodes and dirty
/// overlay); other mounts and the volume still show the old state.
#[derive(Debug, Clone)]
enum PendingNamespace {
    /// File does not exist in the volume yet. `attrs` are the exact
    /// attrs the synchronous CREATE commit used to store (POSIX
    /// mode/uid/gid), applied by the merged commit.
    Create { attrs: BTreeMap<String, String> },
    /// Existing file logically truncated to zero; volume content is
    /// discarded by the merged commit.
    TruncateZero,
}

impl PendingNamespace {
    /// Draft attrs for the merged fresh write: create attrs for a
    /// pending create, empty (preserve existing attrs) for a truncate.
    fn fresh_attrs(&self) -> BTreeMap<String, String> {
        match self {
            PendingNamespace::Create { attrs } => attrs.clone(),
            PendingNamespace::TruncateZero => BTreeMap::new(),
        }
    }
}

#[derive(Debug, Default)]
struct DirtyFile {
    writes: VecDeque<DirtyWrite>,
    bytes: usize,
    /// Object identity the staged writes were validated against, captured
    /// at first staging. Flushes compare-and-swap against it: bytes belong
    /// to the generation that wrote them, never to a replacement object.
    object: Option<u64>,
    /// Staged CREATE/O_TRUNC namespace mutation awaiting its merged
    /// durable commit (see `PendingNamespace`). Present even when
    /// `writes` is empty, which is why this entry can be the only
    /// reason the file is in the dirty map at all.
    pending: Option<PendingNamespace>,
}

#[derive(Debug)]
struct OpenHandle {
    key: String,
    /// Object identity the handle was opened on, captured at allocation.
    /// Writes through the handle are compare-and-swap qualified against it:
    /// an unlink+recreate at the same path (visible only from another
    /// writer -- this daemon retargets its own unlinks to orphan keys)
    /// then rejects with ESTALE instead of silently mutating the
    /// replacement object.
    object: Option<u64>,
    readable: bool,
    writable: bool,
    /// Host file backing a native-cache open. Native-cache files are
    /// written straight to the host (positional `pwrite`), never queued
    /// in the volume writeback map, so an open handle is the file.
    native_file: Option<std::fs::File>,
}

/// POSIX projection of one worldline.
///
/// Banyan object paths are flat keys. This adapter projects slash-separated keys
/// into a POSIX directory tree. Keys that cannot coexist in POSIX (for example
/// both `a` as a file and `a/b` as a descendant) are deterministically omitted
/// rather than silently aliased.
pub struct AgentFuse {
    volume: std::sync::Arc<Volume>,
    worldline: String,
    nodes: Vec<FuseNode>,
    ino_index: HashMap<u64, usize>,
    /// Derived indexes over `nodes`, rebuilt wholesale by
    /// `rebuild_indexes` whenever the vec is replaced/shifted and
    /// updated incrementally at push/replace sites. `key_index` lookups
    /// verify the indexed node's key and fall back to a linear scan on
    /// mismatch. The object/link/inode indexes rely on the audited
    /// maintenance invariant; their scan fallbacks cover missing or
    /// wholly mismatched entries, not incomplete sibling lists or counts.
    /// `key_index` keeps the first node per key (matching `iter().find`
    /// semantics); `object_nodes` lists every node sharing a non-zero
    /// object (hard-link siblings, any kind); `object_link_counts` counts
    /// only linkable (File/Fifo/device) siblings, matching the `attr()`
    /// nlink scan; `ino_nodes` lists every node sharing an inode (native hard
    /// links).
    key_index: HashMap<String, usize>,
    object_nodes: HashMap<u64, Vec<usize>>,
    object_link_counts: HashMap<u64, u32>,
    ino_nodes: HashMap<u64, Vec<usize>>,
    inodes: InodeAllocator,
    omitted_conflicts: usize,
    writable: bool,
    dirty: BTreeMap<String, DirtyFile>,
    dirty_bytes: usize,
    next_fh: u64,
    next_orphan: u64,
    handles: HashMap<u64, OpenHandle>,
    directories: HashMap<u64, Vec<String>>,
    detached: BTreeMap<String, u64>,
    inode_overrides: HashMap<String, u64>,
    /// Opt-in native disposable caches (`target`, `node_modules`,
    /// `.venv` subtrees served from the host instead of the volume).
    /// `None` on every pre-existing construction path.
    native_caches: Option<NativeCacheRoot>,
    /// Lazy snapshot: only the root node exists at construction;
    /// directory children materialize on first access to that
    /// directory. False for `from_files` and native-cache mounts.
    lazy: bool,
    /// Inodes of directory nodes whose immediate children are fully
    /// materialized from the volume. Meaningful only when `lazy`.
    materialized_dirs: HashSet<u64>,
    /// True while some directory may still be undiscovered below
    /// unmaterialized placeholders (file nlink then comes from the
    /// volume object index instead of the partial node indexes).
    lazy_incomplete: bool,
    /// Writable mounts owe one crash-orphan cleanup pass, deferred
    /// from construction to INIT/first materialization.
    orphan_cleanup_pending: bool,
}

#[derive(Debug, Default)]
struct InodeAllocator {
    next: u64,
    current: HashMap<String, u64>,
    object_inodes: HashMap<u64, u64>,
}

impl InodeAllocator {
    fn new() -> Self {
        Self {
            next: ROOT_INO + 1,
            current: HashMap::new(),
            object_inodes: HashMap::new(),
        }
    }

    fn inode_for(&mut self, key: &str, object: u64) -> u64 {
        if let Some(ino) = self.current.get(key) {
            let ino = *ino;
            if object != 0 {
                self.object_inodes.insert(object, ino);
            }
            return ino;
        }
        if object != 0 {
            if let Some(ino) = self.object_inodes.get(&object) {
                self.current.insert(key.to_string(), *ino);
                return *ino;
            }
        }
        let ino = self.next;
        self.next += 1;
        self.current.insert(key.to_string(), ino);
        if object != 0 {
            self.object_inodes.insert(object, ino);
        }
        ino
    }

    /// Owned-key variant of `inode_for` for batch materialization:
    /// identical allocation/inode semantics, but returns the caller's
    /// key string for reuse as the node key instead of forcing a
    /// second clone for it (the allocator map still takes its own
    /// copy on insert paths, exactly as `inode_for` does).
    fn inode_for_owned(&mut self, key: String, object: u64) -> (u64, String) {
        if let Some(ino) = self.current.get(&key) {
            let ino = *ino;
            if object != 0 {
                self.object_inodes.insert(object, ino);
            }
            return (ino, key);
        }
        if object != 0 {
            if let Some(ino) = self.object_inodes.get(&object) {
                let ino = *ino;
                self.current.insert(key.clone(), ino);
                return (ino, key);
            }
        }
        let ino = self.next;
        self.next += 1;
        self.current.insert(key.clone(), ino);
        if object != 0 {
            self.object_inodes.insert(object, ino);
        }
        (ino, key)
    }

    fn retain_nodes(&mut self, nodes: &[FuseNode]) {
        let keys: HashSet<&str> = nodes.iter().map(|node| node.key.as_str()).collect();
        self.current.retain(|key, _| keys.contains(key.as_str()));
        let objects: HashSet<u64> = nodes
            .iter()
            .map(|node| node.object)
            .filter(|object| *object != 0)
            .collect();
        self.object_inodes
            .retain(|object, _| objects.contains(object));
    }
}

fn build_nodes(
    files: &[FileInfo],
    inodes: &mut InodeAllocator,
    skip_native_caches: bool,
) -> (Vec<FuseNode>, usize, HashMap<u64, usize>) {
    let mut nodes = vec![FuseNode::directory(ROOT_INO, ROOT_INO, String::new())];
    let mut omitted_conflicts = 0usize;
    let mut sorted: Vec<&FileInfo> = files.iter().collect();
    sorted.sort_by(|a, b| a.path.cmp(&b.path));

    // Adjacent files in a checkout usually share mode, uid and gid. Keep
    // one immutable map per run, with no unbounded interning table.
    let mut attrs = Arc::new(BTreeMap::new());
    for file in sorted {
        // With native caches opted in, volume copies under a cache
        // subtree are shadowed by the host directory of the same path.
        if skip_native_caches && is_native_cache_key(&file.path) {
            continue;
        }
        let parts: Vec<&str> = file
            .path
            .split('/')
            .filter(|part| !part.is_empty())
            .collect();
        if parts.is_empty() || is_orphan_key(&file.path) {
            continue;
        }
        let mut directory = 0usize;
        let mut conflict = false;
        for part in &parts[..parts.len() - 1] {
            let next = nodes[directory].children.get(*part).copied();
            let next = match next {
                Some(index) if nodes[index].kind == NodeKind::Directory => index,
                Some(_) => {
                    conflict = true;
                    break;
                }
                None => {
                    let parent_key = nodes[directory].key.clone();
                    let key = join_key(&parent_key, part);
                    let index = nodes.len();
                    let parent_ino = nodes[directory].ino;
                    let ino = inodes.inode_for(&key, 0);
                    nodes.push(FuseNode::directory(ino, parent_ino, key));
                    nodes[directory].children.insert((*part).to_string(), index);
                    index
                }
            };
            directory = next;
        }
        if conflict {
            omitted_conflicts += 1;
            continue;
        }
        let name = parts[parts.len() - 1];
        if nodes[directory].children.contains_key(name) {
            omitted_conflicts += 1;
            continue;
        }
        let index = nodes.len();
        let posix_type = posix_attr_get(&file.attrs, POSIX_DIR_ATTR);
        let parent_ino = nodes[directory].ino;
        let ino = inodes.inode_for(&file.path, file.object);
        if *attrs != file.attrs {
            attrs = Arc::new(file.attrs.clone());
        }
        if posix_type == Some("dir") {
            let mut node = FuseNode::directory(ino, parent_ino, file.path.clone());
            node.object = file.object;
            node.mtime = node_time_attr(&node, POSIX_MTIME_ATTR, node.mtime);
            node.attrs = attrs.clone();
            nodes.push(node);
        } else {
            let mut node = FuseNode::file(
                ino,
                parent_ino,
                file.object,
                file.size,
                file.modified_tx,
                file.path.clone(),
                attrs.clone(),
            );
            if posix_type == Some("symlink") {
                node.kind = NodeKind::Symlink;
            } else if let Some(kind) = posix_type.and_then(special_kind_from_type) {
                node.kind = kind;
                node.size = 0;
            }
            node.mtime = node_time_attr(&node, POSIX_MTIME_ATTR, node.mtime);
            nodes.push(node);
        }
        nodes[directory].children.insert(name.to_string(), index);
    }
    let ino_index = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| (node.ino, index))
        .collect();
    (nodes, omitted_conflicts, ino_index)
}

fn join_key(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn hex_decode(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    let bytes = text.as_bytes();
    let mut output = Vec::with_capacity(text.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let high = (pair[0] as char).to_digit(16)?;
        let low = (pair[1] as char).to_digit(16)?;
        output.push(((high << 4) | low) as u8);
    }
    Some(output)
}

fn xattr_storage_key(name: &OsStr) -> Option<String> {
    let name = name.to_str()?;
    if !name.starts_with("user.") {
        return None;
    }
    Some(format!("{XATTR_ATTR_PREFIX}{name}"))
}

fn legacy_xattr_storage_key(key: &str) -> Option<String> {
    key.strip_prefix(XATTR_ATTR_PREFIX)
        .map(|rest| format!("{LEGACY_XATTR_ATTR_PREFIX}{rest}"))
}

fn xattr_attr_get<'a>(attrs: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    if let Some(value) = attrs.get(key) {
        return Some(value.as_str());
    }
    let legacy = legacy_xattr_storage_key(key)?;
    attrs.get(&legacy).map(String::as_str)
}

fn xattr_name_from_storage_key(key: &str) -> Option<&str> {
    key.strip_prefix(XATTR_ATTR_PREFIX)
        .or_else(|| key.strip_prefix(LEGACY_XATTR_ATTR_PREFIX))
}

fn projected_xattr_names(attrs: &BTreeMap<String, String>) -> Vec<&str> {
    attrs
        .keys()
        .filter_map(|key| xattr_name_from_storage_key(key))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn coalesce_writes(writes: VecDeque<DirtyWrite>) -> VecDeque<DirtyWrite> {
    let mut output: VecDeque<DirtyWrite> = VecDeque::new();
    for write in writes {
        if write.data.is_empty() {
            continue;
        }
        let Some(last) = output.back_mut() else {
            output.push_back(write);
            continue;
        };
        // Preserve ordering while combining the common sequential-write case.
        // Overlapping writes remain separate operations so the newer operation
        // still wins when flushed in order.
        if write.offset == last.end() {
            last.data.extend_from_slice(&write.data);
        } else {
            output.push_back(write);
        }
    }
    output
}

impl AgentFuse {
    /// Lazy read-only snapshot: construction materializes only the
    /// root node (plus an O(#worldlines) existence check). Directory
    /// children materialize on first access to each directory; see
    /// `materialize_directory`.
    pub fn snapshot(volume: std::sync::Arc<Volume>, worldline: impl Into<String>) -> Result<Self> {
        Self::lazy_snapshot(volume, worldline.into(), false)
    }

    /// Lazy writable snapshot. Orphan cleanup for a crashed previous
    /// mount is deferred (it is invisible in the projection either
    /// way) to INIT / first materialization; see
    /// `cleanup_orphans_pending`.
    pub fn writable_snapshot(
        volume: std::sync::Arc<Volume>,
        worldline: impl Into<String>,
    ) -> Result<Self> {
        Self::lazy_snapshot(volume, worldline.into(), true)
    }

    fn lazy_snapshot(
        volume: std::sync::Arc<Volume>,
        worldline: String,
        writable: bool,
    ) -> Result<Self> {
        if !volume.worldlines().contains(&worldline) {
            return Err(crate::Error::WorldlineNotFound(worldline));
        }
        let mut fs = Self {
            volume,
            worldline,
            nodes: vec![FuseNode::directory(ROOT_INO, ROOT_INO, String::new())],
            ino_index: HashMap::from([(ROOT_INO, 0usize)]),
            key_index: HashMap::new(),
            object_nodes: HashMap::new(),
            object_link_counts: HashMap::new(),
            ino_nodes: HashMap::new(),
            inodes: InodeAllocator::new(),
            omitted_conflicts: 0,
            writable,
            dirty: BTreeMap::new(),
            dirty_bytes: 0,
            next_fh: 1,
            next_orphan: 1,
            handles: HashMap::new(),
            directories: HashMap::new(),
            detached: BTreeMap::new(),
            inode_overrides: HashMap::new(),
            native_caches: None,
            lazy: true,
            materialized_dirs: HashSet::new(),
            lazy_incomplete: true,
            orphan_cleanup_pending: writable,
        };
        fs.rebuild_indexes();
        Ok(fs)
    }

    /// Run the deferred crash-orphan cleanup once. A crashed or killed
    /// writable mount can leave orphaned open-unlinked objects; the
    /// single-writer lock means no previous mount can still own them
    /// here, so they are deleted before the tree is exposed. Orphan
    /// keys never appear in the projection, so deferring this past
    /// mount-return (to INIT, which the kernel completes before any
    /// other request, or to first materialization) changes only how
    /// long the internal keys survive in the volume, not any
    /// user-visible state. A mount that unmounts before either point
    /// simply leaves the orphans for the next mount, as a crash would.
    fn cleanup_orphans_pending(&mut self) -> Result<()> {
        if !self.orphan_cleanup_pending {
            return Ok(());
        }
        let mut orphans: Vec<String> = self
            .volume
            .list(&self.worldline, ORPHAN_PREFIX)?
            .into_iter()
            .map(|file| file.path)
            .collect();
        orphans.extend(
            self.volume
                .list(&self.worldline, LEGACY_ORPHAN_PREFIX)?
                .into_iter()
                .map(|file| file.path),
        );
        if !orphans.is_empty() {
            self.volume.delete_batch(&self.worldline, &orphans)?;
        }
        self.orphan_cleanup_pending = false;
        Ok(())
    }

    /// Directory names served from native disposable caches when opted
    /// in via [`Self::writable_snapshot_with_native_caches`].
    pub const NATIVE_CACHE_DIR_NAMES: [&'static str; 3] = cache::NATIVE_CACHE_DIR_NAMES;

    /// Writable snapshot with opt-in native disposable caches.
    ///
    /// Paths containing a `target`, `node_modules`, or `.venv` component
    /// (at any depth) are served from `<cache_root>/<worldline>` on the
    /// host filesystem instead of the volume: writes there never enter
    /// the branch, so they cannot appear in diffs or merges, and the
    /// subtree can be deleted wholesale at any time. Each worldline has
    /// its own directory under `cache_root`, so branches sharing a cache
    /// root are isolated from each other. Committed volume copies under
    /// those names are shadowed while the opt-in is active and visible
    /// again on a mount without it. The cache root is retained across
    /// mounts (incremental builds reuse it) and is never deleted by
    /// AgentFuse; deleting it is always safe.
    pub fn writable_snapshot_with_native_caches(
        volume: std::sync::Arc<Volume>,
        worldline: impl Into<String>,
        cache_root: impl Into<PathBuf>,
    ) -> Result<Self> {
        let mut fs = Self::writable_snapshot(volume, worldline)?;
        let worldline = fs.worldline.clone();
        if !fs.volume.allows_native_caches(&worldline) {
            return Err(crate::Error::InvalidInput(
                "native caches require an unrestricted branch".into(),
            ));
        }
        let root = NativeCacheRoot::new(&cache_root.into(), &worldline)?;
        fs.native_caches = Some(root);
        fs.refresh()?;
        Ok(fs)
    }

    /// Mount a writable projection with native disposable caches; see
    /// [`Self::writable_snapshot_with_native_caches`]. This call owns the
    /// FUSE session until the filesystem is unmounted or the process
    /// exits.
    pub fn mount_writable_with_native_caches(
        volume: std::sync::Arc<Volume>,
        worldline: impl Into<String>,
        mountpoint: &Path,
        cache_root: impl Into<PathBuf>,
    ) -> Result<()> {
        let fs = Self::writable_snapshot_with_native_caches(volume, worldline, cache_root)?;
        fuser::mount2(
            fs,
            mountpoint,
            &[
                MountOption::DefaultPermissions,
                MountOption::FSName("banyan".to_string()),
            ],
        )?;
        Ok(())
    }

    /// Per-worldline native cache root, when caches were opted in.
    pub fn native_cache_root(&self) -> Option<&Path> {
        self.native_caches.as_ref().map(|root| root.branch_root())
    }

    /// Host path backing virtual `key` under the native caches, or
    /// `None` when caches are not enabled or `key` is not a cache path.
    pub fn native_cache_path_for(&self, key: &str) -> Option<PathBuf> {
        self.cache_path(key)
    }

    #[cfg(test)]
    fn from_files(volume: std::sync::Arc<Volume>, worldline: String, files: &[FileInfo]) -> Self {
        let mut inodes = InodeAllocator::new();
        let (nodes, omitted_conflicts, ino_index) = build_nodes(files, &mut inodes, false);
        inodes.retain_nodes(&nodes);
        let mut fs = Self {
            volume,
            worldline,
            nodes,
            ino_index,
            key_index: HashMap::new(),
            object_nodes: HashMap::new(),
            object_link_counts: HashMap::new(),
            ino_nodes: HashMap::new(),
            inodes,
            omitted_conflicts,
            writable: false,
            dirty: BTreeMap::new(),
            dirty_bytes: 0,
            next_fh: 1,
            next_orphan: 1,
            handles: HashMap::new(),
            directories: HashMap::new(),
            detached: BTreeMap::new(),
            inode_overrides: HashMap::new(),
            native_caches: None,
            lazy: false,
            materialized_dirs: HashSet::new(),
            lazy_incomplete: false,
            orphan_cleanup_pending: false,
        };
        fs.rebuild_indexes();
        fs
    }

    /// Rebuild every derived index from `nodes` (and refresh each
    /// node's parsed-posix cache). Called after wholesale vec
    /// replacement/shifts (`refresh`, `strip_native_nodes`,
    /// `remove_leaf_node`, construction); push/replace sites maintain
    /// the indexes incrementally via `index_pushed_node` /
    /// `reindex_replaced_node`.
    fn rebuild_indexes(&mut self) {
        self.key_index.clear();
        self.object_nodes.clear();
        self.object_link_counts.clear();
        self.ino_nodes.clear();
        for (index, node) in self.nodes.iter_mut().enumerate() {
            node.refresh_posix_cache();
            self.key_index.entry(node.key.clone()).or_insert(index);
            self.ino_nodes.entry(node.ino).or_default().push(index);
            if node.object != 0 {
                self.object_nodes
                    .entry(node.object)
                    .or_default()
                    .push(index);
                if matches!(
                    node.kind,
                    NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice
                ) {
                    *self.object_link_counts.entry(node.object).or_default() += 1;
                }
            }
        }
    }

    /// Index a freshly pushed node at `index`. First-wins for the key
    /// map, mirroring `iter().find` semantics if a duplicate key were
    /// ever pushed.
    fn index_pushed_node(&mut self, index: usize) {
        let Some(node) = self.nodes.get(index) else {
            return;
        };
        let key = node.key.clone();
        let ino = node.ino;
        let object = node.object;
        let linkable = matches!(
            node.kind,
            NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice
        );
        self.key_index.entry(key).or_insert(index);
        let ino_list = self.ino_nodes.entry(ino).or_default();
        if !ino_list.contains(&index) {
            ino_list.push(index);
        }
        if object != 0 {
            let list = self.object_nodes.entry(object).or_default();
            if !list.contains(&index) {
                list.push(index);
                if linkable {
                    *self.object_link_counts.entry(object).or_default() += 1;
                }
            }
        }
    }

    /// Batch equivalent of `index_pushed_node` + `ino_index` insert
    /// for the freshly appended range `start..nodes.len()`. Callers
    /// reserve map capacity up front, so no rehash growth occurs.
    /// The `contains` guards of the single-node path are provably
    /// redundant here: every index in the range is brand new (all
    /// pre-existing index lists hold only indices `< start`, because
    /// `nodes` only grew by appending this batch), so no list can
    /// already contain it. Iteration is in ascending index order —
    /// the same order the single-node path ran — so first-wins key
    /// insertion, list append order, and last-wins `ino_index`
    /// overwrite all land identically.
    fn index_pushed_nodes(&mut self, start: usize) {
        for index in start..self.nodes.len() {
            let (key, ino, object, linkable) = {
                let node = &self.nodes[index];
                (
                    node.key.clone(),
                    node.ino,
                    node.object,
                    matches!(
                        node.kind,
                        NodeKind::File
                            | NodeKind::Fifo
                            | NodeKind::BlockDevice
                            | NodeKind::CharDevice
                    ),
                )
            };
            self.key_index.entry(key).or_insert(index);
            self.ino_nodes.entry(ino).or_default().push(index);
            self.ino_index.insert(ino, index);
            if object != 0 {
                self.object_nodes.entry(object).or_default().push(index);
                if linkable {
                    *self.object_link_counts.entry(object).or_default() += 1;
                }
            }
        }
    }

    /// Repair index contributions after `self.nodes[index]` was
    /// replaced in place. Captures of the old key/ino/object/kind
    /// must be taken before the replacement. Native refresh sites
    /// keep key/ino/object (0) stable, making this a no-op there;
    /// the general path keeps any unexpected change correct.
    fn reindex_replaced_node(
        &mut self,
        index: usize,
        old_key: &str,
        old_ino: u64,
        old_object: u64,
        old_linkable: bool,
    ) {
        let Some(node) = self.nodes.get(index) else {
            return;
        };
        let new_key = node.key.clone();
        let new_ino = node.ino;
        let new_object = node.object;
        let new_linkable = matches!(
            node.kind,
            NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice
        );
        if old_key != new_key {
            if self.key_index.get(old_key) == Some(&index) {
                self.key_index.remove(old_key);
            }
            self.key_index.entry(new_key).or_insert(index);
        }
        if old_ino != new_ino {
            if let Some(list) = self.ino_nodes.get_mut(&old_ino) {
                list.retain(|&i| i != index);
                if list.is_empty() {
                    self.ino_nodes.remove(&old_ino);
                }
            }
            let list = self.ino_nodes.entry(new_ino).or_default();
            if !list.contains(&index) {
                list.push(index);
            }
        }
        if old_object != new_object || old_linkable != new_linkable {
            if old_object != 0 {
                if let Some(list) = self.object_nodes.get_mut(&old_object) {
                    list.retain(|&i| i != index);
                    if list.is_empty() {
                        self.object_nodes.remove(&old_object);
                    }
                }
                if old_linkable {
                    match self.object_link_counts.get_mut(&old_object) {
                        Some(count) if *count > 1 => *count -= 1,
                        Some(_) => {
                            self.object_link_counts.remove(&old_object);
                        }
                        None => {}
                    }
                }
            }
            if new_object != 0 {
                let list = self.object_nodes.entry(new_object).or_default();
                if !list.contains(&index) {
                    list.push(index);
                }
                if new_linkable {
                    *self.object_link_counts.entry(new_object).or_default() += 1;
                }
            }
        }
    }

    /// Commit every staged CREATE/O_TRUNC namespace mutation (with any
    /// writes queued behind it) before a node rebuild. `refresh`
    /// reconstructs nodes from the volume alone, so a pending create
    /// would vanish and a pending truncate would resurrect the old
    /// size; flushing first makes the rebuild observe both. Pure dirty
    /// writes without a pending namespace are left queued, exactly as
    /// before — their files already exist in the volume and the dirty
    /// overlay survives the rebuild.
    fn flush_pending_namespaces(&mut self) -> Result<()> {
        let keys: Vec<String> = self
            .dirty
            .iter()
            .filter(|(_, dirty)| dirty.pending.is_some())
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.flush_dirty(&key)?;
        }
        Ok(())
    }

    fn refresh(&mut self) -> Result<()> {
        self.flush_pending_namespaces()?;
        // Authoritative full rebuild (the pre-lazy semantics): any
        // directory it builds is materialized by construction.
        self.cleanup_orphans_pending()?;
        let files = self.volume.list(&self.worldline, "/")?;
        let skip_native_caches = self.native_caches.is_some();
        let (mut nodes, omitted_conflicts, ino_index) =
            build_nodes(&files, &mut self.inodes, skip_native_caches);
        // A transaction ID is not a Unix timestamp. Keep unchanged sources
        // stable within a mount; remounts conservatively invalidate build caches.
        for node in &mut nodes {
            if let Some(old) = self.node(node.ino) {
                if old.object == node.object && old.modified_tx == node.modified_tx {
                    node.mtime = old.mtime;
                }
            }
        }
        self.nodes = nodes;
        self.ino_index = ino_index;
        self.key_index.clear();
        self.object_nodes.clear();
        self.object_link_counts.clear();
        self.ino_nodes.clear();
        self.rebuild_indexes();
        self.omitted_conflicts = omitted_conflicts;
        self.apply_inode_overrides();
        self.append_detached_nodes();
        self.append_native_cache_nodes();
        // Kernel dentries still refer to native inodes after a volume
        // commit. Prune only once both halves of the tree are present.
        self.inodes.retain_nodes(&self.nodes);
        self.materialized_dirs = self
            .nodes
            .iter()
            .filter(|node| node.kind == NodeKind::Directory)
            .map(|node| node.ino)
            .collect();
        self.lazy_incomplete = false;
        if self.native_caches.is_some() {
            // Native-cache mounts rebuild the host walk wholesale in
            // refresh(); laziness stays off for them (see
            // `writable_snapshot_with_native_caches`).
            self.lazy = false;
        }
        Ok(())
    }

    pub fn omitted_conflicts(&self) -> usize {
        self.omitted_conflicts
    }

    /// True when `child_key` (a proper ancestor of the orphan prefix,
    /// e.g. the `\u{1}banyan` component) has only orphan entries
    /// below it, so it must not be projected as a directory. Mixed
    /// subtrees stay visible. Only called for the rare ancestor case.
    fn subtree_is_all_orphans(&self, child_key: &str) -> bool {
        let current_ancestor = ORPHAN_PREFIX.starts_with(child_key) && child_key != ORPHAN_PREFIX;
        let legacy_ancestor =
            LEGACY_ORPHAN_PREFIX.starts_with(child_key) && child_key != LEGACY_ORPHAN_PREFIX;
        if !current_ancestor && !legacy_ancestor {
            return false;
        }
        match self.volume.list(&self.worldline, child_key) {
            Ok(files) => !files.is_empty() && files.iter().all(|f| is_orphan_key(&f.path)),
            Err(_) => false,
        }
    }

    /// Materialize the immediate children of directory `dir_ino` from
    /// the volume (no-op unless lazy and not yet materialized).
    /// Deeper entries become placeholder directory nodes; their own
    /// children materialize on access to them. Conflict handling
    /// mirrors `build_nodes` sorted-order rules for this level: an
    /// exact non-directory entry wins over descendants below it
    /// (counted in `omitted_conflicts`), an exact `dir` marker or an
    /// implicit directory receives the descendants later.
    fn materialize_directory(&mut self, dir_ino: u64) -> Result<()> {
        if !self.lazy || self.materialized_dirs.contains(&dir_ino) {
            return Ok(());
        }
        self.cleanup_orphans_pending()?;
        let Some(dir_index) = self.ino_index.get(&dir_ino).copied() else {
            return Ok(());
        };
        if self.nodes[dir_index].kind != NodeKind::Directory {
            return Ok(());
        }
        let dir_key = self.nodes[dir_index].key.clone();
        let (self_file, children) = self.volume.list_children(&self.worldline, &dir_key)?;
        // Upgrade this directory from its explicit marker when the
        // placeholder predates it (normally the parent materialization
        // already used the marker; this covers any other birth path).
        if let Some(marker) = &self_file {
            if !dir_key.is_empty()
                && posix_attr_get(&marker.attrs, POSIX_DIR_ATTR) == Some("dir")
                && (self.nodes[dir_index].object != marker.object
                    || *self.nodes[dir_index].attrs != marker.attrs)
            {
                let node = &self.nodes[dir_index];
                let (old_key, old_ino, old_object, old_linkable) = (
                    node.key.clone(),
                    node.ino,
                    node.object,
                    matches!(
                        node.kind,
                        NodeKind::File
                            | NodeKind::Fifo
                            | NodeKind::BlockDevice
                            | NodeKind::CharDevice
                    ),
                );
                let node = &mut self.nodes[dir_index];
                node.object = marker.object;
                node.attrs = Arc::new(marker.attrs.clone());
                node.refresh_posix_cache();
                self.reindex_replaced_node(dir_index, &old_key, old_ino, old_object, old_linkable);
            }
        }
        let skip_native = self.native_caches.is_some();
        // Batch setup: reserve every map the loop and the closing
        // index pass will grow, so a large directory (the flat-tree
        // case) inserts into pre-sized tables instead of paying
        // incremental rehash growth per node. Over-reservation is
        // bounded by the child count; skipped children only leave
        // spare capacity. Node/index construction itself is
        // unchanged in order and content (see `index_pushed_nodes`).
        let batch_start = self.nodes.len();
        let reserve_n = children.len();
        self.nodes.reserve(reserve_n);
        self.key_index.reserve(reserve_n);
        self.ino_index.reserve(reserve_n);
        self.ino_nodes.reserve(reserve_n);
        self.object_nodes.reserve(reserve_n);
        self.object_link_counts.reserve(reserve_n);
        self.inodes.current.reserve(reserve_n);
        self.inodes.object_inodes.reserve(reserve_n);
        let parent_ino = self.nodes[dir_index].ino;
        // Adjacent children usually share one attrs map (the same
        // run-length sharing `build_nodes` does): reuse the Arc and
        // its POSIX parse for equal maps instead of cloning the map
        // and re-parsing per node. Sharing is safe because every
        // attrs mutation site goes through `Arc::make_mut`.
        let mut cached_attrs: Option<Arc<BTreeMap<String, String>>> = None;
        let mut cached_posix: (Option<u32>, Option<u32>, Option<u32>) = (None, None, None);
        for child in children {
            let child_key = join_key(&dir_key, &child.name);
            if skip_native && is_native_cache_key(&child_key) {
                continue;
            }
            if is_orphan_key(&child_key) {
                continue;
            }
            if child.file.is_none() && self.subtree_is_all_orphans(&child_key) {
                continue;
            }
            if self.nodes[dir_index].children.contains_key(&child.name) {
                continue;
            }
            let index = self.nodes.len();
            match child.file {
                Some(file) => {
                    let posix_type = posix_attr_get(&file.attrs, POSIX_DIR_ATTR);
                    let (ino, owned_key) = self.inodes.inode_for_owned(child_key, file.object);
                    let attrs_arc = match &cached_attrs {
                        Some(prev) if **prev == file.attrs => prev.clone(),
                        _ => {
                            cached_posix = (
                                parse_posix_attr(&file.attrs, POSIX_MODE_ATTR, 8),
                                parse_posix_attr(&file.attrs, POSIX_UID_ATTR, 10),
                                parse_posix_attr(&file.attrs, POSIX_GID_ATTR, 10),
                            );
                            let shared = Arc::new(file.attrs.clone());
                            cached_attrs = Some(shared.clone());
                            shared
                        }
                    };
                    // The volume path and the reconstructed child
                    // key are the same string for every entry
                    // `list_children` returns; reuse the owned key
                    // as the node key when they match (the common
                    // case), falling back to the exact volume path
                    // otherwise — the pre-batch behavior.
                    let node_key = if file.path == owned_key {
                        owned_key
                    } else {
                        file.path.clone()
                    };
                    if posix_type == Some("dir") {
                        let mut node = FuseNode::directory(ino, parent_ino, node_key);
                        node.object = file.object;
                        node.attrs = attrs_arc;
                        node.posix_mode = cached_posix.0;
                        node.posix_uid = cached_posix.1;
                        node.posix_gid = cached_posix.2;
                        node.posix_parsed = true;
                        self.nodes.push(node);
                    } else {
                        let mut node = FuseNode::file_with_posix(
                            ino,
                            parent_ino,
                            file.object,
                            file.size,
                            file.modified_tx,
                            node_key,
                            attrs_arc,
                            cached_posix,
                        );
                        if posix_type == Some("symlink") {
                            node.kind = NodeKind::Symlink;
                        } else if let Some(kind) = posix_type.and_then(special_kind_from_type) {
                            node.kind = kind;
                            node.size = 0;
                        }
                        node.mtime = node_time_attr(&node, POSIX_MTIME_ATTR, node.mtime);
                        self.nodes.push(node);
                        if child.descendants > 0 {
                            self.omitted_conflicts += child.descendants;
                        }
                    }
                }
                None => {
                    let (ino, owned_key) = self.inodes.inode_for_owned(child_key, 0);
                    self.nodes
                        .push(FuseNode::directory(ino, parent_ino, owned_key));
                }
            };
            self.nodes[dir_index].children.insert(child.name, index);
        }
        self.index_pushed_nodes(batch_start);
        self.materialized_dirs.insert(dir_ino);
        Ok(())
    }

    /// Ensure directory `ino` is materialized when it is a lazy
    /// directory node. Missing/non-directory inos are left for the
    /// caller's existing error handling.
    fn ensure_dir_materialized(&mut self, ino: u64) -> Result<()> {
        self.materialize_directory(ino)
    }

    /// Materialize `ino` and every directory below it (used where an
    /// operation needs subtree completeness, e.g. rename inode
    /// bookkeeping). No-op for files and in eager mode.
    fn materialize_subtree(&mut self, ino: u64) -> Result<()> {
        if !self.lazy {
            return Ok(());
        }
        let mut stack = vec![ino];
        let mut seen: HashSet<u64> = HashSet::new();
        while let Some(current) = stack.pop() {
            if !seen.insert(current) {
                continue;
            }
            self.materialize_directory(current)?;
            let child_dir_inos: Vec<u64> = match self.node(current) {
                Some(node) if node.kind == NodeKind::Directory => node
                    .children
                    .values()
                    .filter_map(|&index| self.nodes.get(index))
                    .filter(|node| node.kind == NodeKind::Directory)
                    .map(|node| node.ino)
                    .collect(),
                _ => Vec::new(),
            };
            stack.extend(child_dir_inos);
        }
        Ok(())
    }

    /// Materialize the whole tree (tests and the native-cache
    /// constructor's eager path go through `refresh()` instead).
    #[cfg(test)]
    fn materialize_all(&mut self) -> Result<()> {
        if !self.lazy {
            return Ok(());
        }
        self.materialize_subtree(ROOT_INO)?;
        self.lazy_incomplete = false;
        Ok(())
    }

    fn node(&self, ino: u64) -> Option<&FuseNode> {
        if ino == 0 {
            return None;
        }
        self.ino_index
            .get(&ino)
            .and_then(|index| self.nodes.get(*index))
    }

    fn child(&self, parent: u64, name: &OsStr) -> Option<(u64, &FuseNode)> {
        let parent_node = self.node(parent)?;
        let name = name.to_str()?;
        let index = *parent_node.children.get(name)?;
        // Return the exact child node, not node(ino): hard links share one
        // inode, so the ino index may resolve to a different link whose key
        // would make unlink/rename operate on the wrong path.
        let node = self.nodes.get(index)?;
        Some((node.ino, node))
    }

    fn child_key(&self, parent: u64, name: &OsStr) -> Option<String> {
        let parent_node = self.node(parent)?;
        if parent_node.kind != NodeKind::Directory {
            return None;
        }
        Some(join_key(&parent_node.key, name.to_str()?))
    }

    fn allocate_handle(
        &mut self,
        key: String,
        flags: i32,
        native_file: Option<std::fs::File>,
    ) -> u64 {
        let fh = self.next_fh;
        self.next_fh += 1;
        let access = flags & libc::O_ACCMODE;
        let object = self.object_for_key(&key);
        self.handles.insert(
            fh,
            OpenHandle {
                object,
                key,
                readable: access != libc::O_WRONLY,
                writable: access != libc::O_RDONLY,
                native_file,
            },
        );
        fh
    }

    fn handle_key(&self, ino: u64, fh: u64) -> Option<String> {
        self.handles
            .get(&fh)
            .map(|handle| handle.key.clone())
            .or_else(|| self.node(ino).map(|node| node.key.clone()))
    }

    /// Object identity bound to the handle at open time, falling back to
    /// the inode's object when the kernel addresses an operation by ino
    /// without a file handle. `None` means the object was not committed
    /// yet at open time (a staged create), which the create-side
    /// no-overwrite work covers separately.
    fn handle_object(&self, ino: u64, fh: u64) -> Option<u64> {
        // A handle taken on a staged create predates the commit that
        // materializes the object; once committed, the table object for
        // the handle's key is the object the create produced, so the
        // fallback is exact for that case.
        let bound = self
            .handles
            .get(&fh)
            .and_then(|handle| handle.object.or_else(|| self.object_for_key(&handle.key)));
        bound.or_else(|| {
            self.node(ino)
                .map(|node| node.object)
                .filter(|object| *object != 0)
        })
    }

    fn handle_readable(&self, fh: u64) -> bool {
        self.handles.get(&fh).is_none_or(|handle| handle.readable)
    }

    fn handle_writable(&self, fh: u64) -> bool {
        self.handles.get(&fh).is_none_or(|handle| handle.writable)
    }

    fn committed_file_size(&self, key: &str) -> u64 {
        if self.is_native_key(key) {
            if let Some(index) = self.node_index_for_key(key) {
                return self.nodes[index].size;
            }
            if let Some(path) = self.cache_path(key) {
                if let Ok(metadata) = std::fs::symlink_metadata(&path) {
                    return metadata.len();
                }
            }
            return 0;
        }
        self.node_index_for_key(key)
            .map(|index| self.nodes[index].size)
            .or_else(|| {
                self.volume
                    .list(&self.worldline, key)
                    .ok()
                    .and_then(|files| {
                        files
                            .iter()
                            .find(|file| file.path == key)
                            .map(|file| file.size)
                    })
            })
            .unwrap_or(0)
    }

    /// The pending namespace entry behind `key`, if any: the entry for
    /// `key` itself, or (for a nonzero object) the entry staged through
    /// a hard-link sibling of the same object. A pending create always
    /// matches its own key exactly (its object is still 0 locally).
    fn pending_for_key(&self, key: &str) -> Option<&PendingNamespace> {
        if self.dirty.is_empty() {
            return None;
        }
        let object = self.object_for_key(key);
        self.dirty.iter().find_map(|(dirty_key, dirty)| {
            let same = match object {
                Some(object) if object != 0 => self.object_for_key(dirty_key) == Some(object),
                _ => dirty_key == key,
            };
            if same {
                dirty.pending.as_ref()
            } else {
                None
            }
        })
    }

    fn has_pending_namespace(&self, key: &str) -> bool {
        self.pending_for_key(key).is_some()
    }

    /// Stage a CREATE namespace mutation for `key` and project its node
    /// locally. The volume commit is deferred to the file's first
    /// writeback flush (see `PendingNamespace`); the local node —
    /// object 0 until that commit assigns the real object — makes the
    /// file visible to this mount's lookup/getattr/readdir at once.
    /// Projection conflicts fall back to `refresh`, which flushes the
    /// pending create first and then rebuilds from the volume.
    fn stage_pending_create(
        &mut self,
        parent: u64,
        key: &str,
        attrs: &BTreeMap<String, String>,
    ) -> Result<()> {
        self.dirty.entry(key.to_string()).or_default().pending = Some(PendingNamespace::Create {
            attrs: attrs.clone(),
        });
        if self.omitted_conflicts != 0 || is_orphan_key(key) {
            return self.refresh();
        }
        let Some(&dir) = self.ino_index.get(&parent) else {
            return self.refresh();
        };
        let ino = self.inodes.inode_for(key, 0);
        if self.ino_index.contains_key(&ino) {
            return self.refresh();
        }
        let index = self.nodes.len();
        let name = key.rsplit('/').next().unwrap_or(key);
        self.nodes[dir].children.insert(name.to_owned(), index);
        self.ino_index.insert(ino, index);
        self.nodes.push(FuseNode::file(
            ino,
            parent,
            0,
            0,
            0,
            key.to_string(),
            Arc::new(attrs.clone()),
        ));
        self.index_pushed_node(index);
        Ok(())
    }

    /// True when no queued write and no pending create stands between
    /// the object and a truncate-to-zero: every dirty entry for the
    /// object (same matching as `flush_object_dirty`) is write-free
    /// with pending `None`/`TruncateZero`. Truncate staging points
    /// (open `O_TRUNC`, CREATE|O_TRUNC, setattr size 0) skip their
    /// pre-flush in this state, so an already-staged truncate — e.g.
    /// the kernel's SETATTR(size=0) that precedes OPEN(O_TRUNC) — is
    /// not committed early. Queued writes or a pending create still
    /// force the flush that orders them before the truncate.
    fn staged_truncate_clean(&self, key: &str) -> bool {
        let object = self.object_for_key(key);
        self.dirty.iter().all(|(dirty_key, dirty)| {
            let same = match object {
                Some(object) if object != 0 => self.object_for_key(dirty_key) == Some(object),
                _ => dirty_key == key,
            };
            !same
                || (dirty.writes.is_empty()
                    && matches!(dirty.pending, None | Some(PendingNamespace::TruncateZero)))
        })
    }

    /// Stage an `O_TRUNC` namespace mutation for an existing file and
    /// project size 0 locally. Callers flush the object's dirty state
    /// first (unless `staged_truncate_clean`), so no queued write can
    /// be reordered behind the truncate.
    fn stage_pending_truncate(&mut self, key: &str) {
        let object = self.object_for_key(key);
        let dirty = self.dirty.entry(key.to_string()).or_default();
        if dirty.object.is_none() {
            dirty.object = object;
        }
        dirty.pending = Some(PendingNamespace::TruncateZero);
        let modified_tx = self
            .node_index_for_key(key)
            .map(|index| self.nodes[index].modified_tx)
            .unwrap_or(0);
        self.update_object_nodes(key, 0, modified_tx);
    }

    /// Flush staged namespace state for `key`'s object before a direct
    /// volume metadata operation (chmod/xattr/link) that requires the
    /// file to exist in the volume. No-op when nothing is pending, so
    /// ordinary dirty-write behavior is unchanged.
    fn flush_pending_for(&mut self, key: &str) -> Result<()> {
        if self.has_pending_namespace(key) {
            self.flush_object_dirty(key)?;
        }
        Ok(())
    }

    /// Adopt the real object id assigned by the volume commit that just
    /// materialized a pending create. The local node was projected
    /// with object 0; without this, hard-link/content sharing keyed by
    /// object would never see the file. Best-effort: on any mismatch
    /// the next `refresh` rebuilds the true object from the volume.
    fn adopt_committed_object(&mut self, key: &str) {
        let Ok(file) = self.volume.stat(&self.worldline, key) else {
            return;
        };
        if file.object == 0 {
            return;
        }
        let Some(index) = self.node_index_for_key(key) else {
            return;
        };
        let (ino, old_object) = {
            let node = &mut self.nodes[index];
            if node.object != 0 {
                return;
            }
            node.object = file.object;
            (node.ino, 0)
        };
        // Handles opened while the create was still staged carry no object;
        // adopt the committed identity so their writes compare-and-swap
        // against the object this create actually produced.
        for handle in self.handles.values_mut() {
            if handle.key == key && handle.object.is_none() {
                handle.object = Some(file.object);
            }
        }
        self.inodes.object_inodes.insert(file.object, ino);
        let linkable = matches!(self.nodes[index].kind, NodeKind::File | NodeKind::Fifo);
        self.reindex_replaced_node(index, key, ino, old_object, linkable);
    }

    fn logical_size(&self, key: &str, committed_size: u64) -> u64 {
        if self.is_native_key(key) {
            // Native writes land on the host immediately; there is no
            // writeback overlay to fold into the size.
            return self.committed_file_size(key);
        }
        if self.dirty.is_empty() {
            return committed_size;
        }
        // A staged create/truncate resets the logical base to zero,
        // regardless of the size still committed in the volume (or
        // resurrected in a node by a rebuild that raced the flush).
        let committed_size = if self.has_pending_namespace(key) {
            0
        } else {
            committed_size
        };
        // Sibling hard links share one object: dirty writes staged through
        // any of its paths count toward the logical size seen via all.
        let object = self.object_for_key(key);
        let mut size = committed_size;
        for (dirty_key, dirty) in &self.dirty {
            let same = match object {
                Some(object) if object != 0 => self.object_for_key(dirty_key) == Some(object),
                _ => dirty_key == key,
            };
            if same {
                if let Some(end) = dirty.writes.iter().map(DirtyWrite::end).max() {
                    size = size.max(end);
                }
            }
        }
        size
    }

    fn read_with_dirty(&self, key: &str, offset: u64, len: u64, size: u64) -> Result<Vec<u8>> {
        self.read_with_dirty_inner(key, offset, len, size, None)
    }

    /// Read with the dirty overlay, validating the committed content
    /// against a pinned object identity: each chunk of a handle-based copy
    /// either belongs to the object the copy validated at start or the
    /// read fails ESTALE, so a mid-copy replacement aborts instead of
    /// silently contributing replacement bytes.
    fn read_with_dirty_qualified(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        size: u64,
        expected: u64,
    ) -> Result<Vec<u8>> {
        self.read_with_dirty_inner(key, offset, len, size, Some(expected))
    }

    fn read_with_dirty_inner(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        size: u64,
        expected: Option<u64>,
    ) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        // Behind a staged create/truncate the volume content is not
        // part of the logical file yet: only the dirty overlay reads.
        let size = if self.has_pending_namespace(key) {
            0
        } else {
            size
        };
        let committed_len = len.min(size.saturating_sub(offset));
        let mut output = if committed_len == 0 {
            Vec::new()
        } else {
            match expected {
                Some(expected) => self.volume.read_range_object_qualified(
                    &self.worldline,
                    key,
                    offset,
                    committed_len,
                    expected,
                )?,
                None => self
                    .volume
                    .read_range(&self.worldline, key, offset, committed_len)?,
            }
        };
        output.resize(len as usize, 0);
        if self.dirty.is_empty() {
            return Ok(output);
        }
        // Overlay unflushed writes from every path of this object, not
        // just `key`: a write staged through one hard link must be visible
        // to reads through another link even before flush.
        let object = self.object_for_key(key);
        let read_end = offset + len;
        for (dirty_key, dirty) in &self.dirty {
            let same = match object {
                Some(object) if object != 0 => self.object_for_key(dirty_key) == Some(object),
                _ => dirty_key == key,
            };
            if !same {
                continue;
            }
            for write in &dirty.writes {
                let write_end = write.end();
                let start = offset.max(write.offset);
                let end = read_end.min(write_end);
                if start < end {
                    let output_start = (start - offset) as usize;
                    let output_end = (end - offset) as usize;
                    let data_start = (start - write.offset) as usize;
                    let data_end = data_start + (output_end - output_start);
                    output[output_start..output_end]
                        .copy_from_slice(&write.data[data_start..data_end]);
                }
            }
        }
        Ok(output)
    }

    /// Queue a write for the volume writeback path. `expected` is the
    /// object identity the caller validated (from the open handle or the
    /// inode); commits are compare-and-swap qualified against it so a
    /// cross-writer unlink+recreate rejects with ESTALE instead of landing
    /// the bytes on the replacement object.
    fn queue_write(
        &mut self,
        key: String,
        offset: u64,
        data: &[u8],
        expected: Option<u64>,
    ) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if self.is_native_key(&key) {
            // Safety net for internal callers that reach the volume
            // writeback queue with a cache key: write through to the
            // host file instead of ever staging cache bytes in the
            // volume writeback map.
            let Some(path) = self.cache_path(&key) else {
                return Err(crate::Error::Io(std::io::Error::from_raw_os_error(
                    libc::ENOENT,
                )));
            };
            let file = OpenOptions::new().write(true).open(&path)?;
            file.write_at(data, offset)?;
            if let Ok(metadata) = file.metadata() {
                self.refresh_native_node_from_metadata(&key, &metadata);
            }
            return Ok(());
        }
        // Reject restricted writes before acknowledging them to the kernel.
        // A denied buffered write could otherwise become visible on retry.
        if !self.volume.allows_native_caches(&self.worldline) {
            // Limited branches keep per-write durability: this write is
            // committed before the reply either way. A staged
            // create/truncate rides along in that same commit (fresh
            // base) instead of costing a second commit before it; the
            // pending entry is consumed only once the commit lands, so
            // a failed write leaves it staged for the retry.
            let pending = self.dirty.get(&key).and_then(|dirty| dirty.pending.clone());
            let tx = match (&pending, expected) {
                (Some(pending), Some(expected)) => self.volume.write_range_fresh_object_qualified(
                    &self.worldline,
                    &key,
                    offset,
                    data,
                    pending.fresh_attrs(),
                    expected,
                )?,
                (Some(pending), None) => self.volume.write_range_fresh(
                    &self.worldline,
                    &key,
                    offset,
                    data,
                    pending.fresh_attrs(),
                )?,
                (None, Some(expected)) => self.volume.write_range_object_qualified(
                    &self.worldline,
                    &key,
                    offset,
                    data,
                    Default::default(),
                    expected,
                )?,
                (None, None) => self
                    .volume
                    .write_range(&self.worldline, &key, offset, data)?,
            };
            let was_create = matches!(pending, Some(PendingNamespace::Create { .. }));
            if pending.is_some() {
                let drained = match self.dirty.get_mut(&key) {
                    Some(dirty) => {
                        dirty.pending = None;
                        dirty.writes.is_empty()
                    }
                    None => false,
                };
                if drained {
                    self.dirty.remove(&key);
                }
            }
            if was_create {
                self.adopt_committed_object(&key);
            }
            let base = if pending.is_some() {
                0
            } else {
                self.committed_file_size(&key)
            };
            let size = base.max(offset + data.len() as u64);
            self.update_object_nodes(&key, size, tx);
            return Ok(());
        }
        // Cross-generation guard: a dirty entry carries the object identity
        // of the generation its writes were validated against. Writes bound
        // to a different generation (visible only with a second writer) must
        // not merge -- flush the elder generation first so its commit is
        // adjudicated by its own compare-and-swap.
        if self
            .dirty
            .get(&key)
            .is_some_and(|dirty| dirty.object.is_some() && dirty.object != expected)
        {
            self.flush_dirty(&key)?;
        }
        let dirty = self.dirty.entry(key.clone()).or_default();
        if dirty.object.is_none() {
            dirty.object = expected;
        }
        dirty.bytes += data.len();
        dirty.writes.push_back(DirtyWrite {
            offset,
            data: data.to_vec(),
        });
        self.dirty_bytes += data.len();
        // Keep writeback memory bounded. FUSE write requests are normally small,
        // so flushing the current file preserves operation order while bounding
        // the amount of uncommitted kernel writeback data held by this process.
        if self.dirty_bytes > MAX_DIRTY_BYTES {
            self.flush_dirty(&key)?;
        }
        Ok(())
    }

    /// Object identity for `key`, if a node for it currently exists.
    /// Zero is the unset sentinel for staged creates awaiting their first
    /// commit and is reported as no identity: an expectation of zero could
    /// never match any real object (ids allocate from 1).
    fn object_for_key(&self, key: &str) -> Option<u64> {
        self.node_index_for_key(key)
            .map(|index| self.nodes[index].object)
            .filter(|object| *object != 0)
    }

    /// Indices of every node sharing the object behind `key`
    /// (hard-link siblings included), or just `key`'s own node when
    /// the object is missing/zero — exactly the historical
    /// `update_object_*` matching rule. Correctness depends on complete
    /// index maintenance; the full-scan fallback only covers cases where
    /// the index does not contain `key` itself.
    fn object_node_indices(&self, key: &str) -> Vec<usize> {
        let object = self.object_for_key(key);
        match object {
            Some(object) if object != 0 => {
                let own = self.node_index_for_key(key);
                if let Some(list) = self.object_nodes.get(&object) {
                    if own.is_some_and(|index| list.contains(&index)) {
                        return list
                            .iter()
                            .copied()
                            .filter(|&index| {
                                self.nodes
                                    .get(index)
                                    .is_some_and(|node| node.object == object)
                            })
                            .collect();
                    }
                }
                self.nodes
                    .iter()
                    .enumerate()
                    .filter(|(_, node)| node.object == object)
                    .map(|(index, _)| index)
                    .collect()
            }
            _ => self
                .node_index_for_key(key)
                .into_iter()
                .collect::<Vec<usize>>(),
        }
    }

    /// Apply a size/tx update to every node sharing the object's identity
    /// (hard links have distinct paths but one object), so a write or
    /// truncate performed through one link is immediately visible through
    /// all of them instead of leaving sibling nodes with stale sizes.
    /// Build a compare-and-swap expectation binding the object identity this
    /// daemon validated for `key`. Because object identity is stable for the
    /// life of a namespace entry, the inode-table object is correct for the
    /// entry's whole life; it only mismatches after unlink+recreate, which is
    /// exactly the race the volume must reject.
    fn expectation(&self, key: &str, object: u64) -> crate::types::ObjectExpectation {
        crate::types::ObjectExpectation {
            worldline: self.worldline.clone(),
            path: key.to_string(),
            object,
        }
    }

    fn update_object_nodes(&mut self, key: &str, size: u64, modified_tx: u64) {
        let now = SystemTime::now();
        let encoded = encode_posix_time(now);
        for index in self.object_node_indices(key) {
            if let Some(node) = self.nodes.get_mut(index) {
                node.size = size;
                node.modified_tx = modified_tx;
                node.mtime = now;
                let attrs = Arc::make_mut(&mut node.attrs);
                attrs.insert(POSIX_MTIME_ATTR.to_string(), encoded.clone());
                attrs.insert(POSIX_CTIME_ATTR.to_string(), encoded.clone());
            }
        }
    }

    /// Attr counterpart of `update_object_nodes` (chmod/chown/xattr changes
    /// made through one hard link apply to the shared object).
    fn update_object_attrs(&mut self, key: &str, changes: &BTreeMap<String, Option<String>>) {
        let now = encode_posix_time(SystemTime::now());
        for index in self.object_node_indices(key) {
            let Some(node) = self.nodes.get_mut(index) else {
                continue;
            };
            let attrs = Arc::make_mut(&mut node.attrs);
            for (attr, value) in changes {
                match value {
                    Some(value) => {
                        attrs.insert(attr.clone(), value.clone());
                    }
                    None => {
                        attrs.remove(attr);
                    }
                }
            }
            if !changes.contains_key(POSIX_CTIME_ATTR) {
                attrs.insert(POSIX_CTIME_ATTR.to_string(), now.clone());
            }
            if let Some(mtime) =
                posix_attr_get(&attrs, POSIX_MTIME_ATTR).and_then(|value| decode_posix_time(value))
            {
                node.mtime = mtime;
            }
            if changes.keys().any(|attr| {
                matches!(
                    attr.as_str(),
                    POSIX_MODE_ATTR | POSIX_UID_ATTR | POSIX_GID_ATTR
                )
            }) {
                node.refresh_posix_cache();
            }
        }
    }

    /// Flush dirty writes for every path of the object behind `key`
    /// (hard-link siblings included). Used before truncate/fallocate,
    /// where a sibling link's pending writes must be ordered before the
    /// size/range change instead of resurrecting content after it.
    fn flush_object_dirty(&mut self, key: &str) -> Result<()> {
        let object = self.object_for_key(key);
        let keys: Vec<String> = self
            .dirty
            .keys()
            .filter(|dirty_key| match object {
                Some(object) if object != 0 => self.object_for_key(dirty_key) == Some(object),
                _ => *dirty_key == key,
            })
            .cloned()
            .collect();
        for dirty_key in keys {
            self.flush_dirty(&dirty_key)?;
        }
        Ok(())
    }

    fn flush_dirty(&mut self, key: &str) -> Result<()> {
        if self.is_native_key(key) {
            return Ok(());
        }
        let Some(mut dirty) = self.dirty.remove(key) else {
            return Ok(());
        };
        // A staged create/truncate (if any) is consumed by this flush:
        // it rides the first write's commit, or — with no queued
        // writes — commits on its own exactly as the synchronous
        // CREATE/O_TRUNC commit did. It is restored untouched on any
        // failed commit so a retry replays the same merged flush.
        let mut pending = dirty.pending.take();
        let mut logical_size = if pending.is_some() {
            0
        } else {
            self.node_index_for_key(key)
                .map(|index| self.nodes[index].size)
                .unwrap_or(0)
        };
        let mut modified_tx = 0u64;
        let mut merged = coalesce_writes(dirty.writes);
        if merged.is_empty() {
            // Restore the (empty) write queue so `dirty` is whole again
            // on the error paths below that reinsert it.
            dirty.writes = merged;
            match pending.take() {
                Some(PendingNamespace::Create { attrs }) => {
                    let mut write = WriteFile::new(key, Vec::new());
                    write.attrs = attrs.clone();
                    match self.volume.put_batch(&self.worldline, vec![write]) {
                        Ok(tx) => {
                            modified_tx = tx;
                            self.adopt_committed_object(key);
                        }
                        Err(error) => {
                            dirty.pending = Some(PendingNamespace::Create { attrs });
                            self.dirty.insert(key.to_string(), dirty);
                            return Err(error);
                        }
                    }
                }
                Some(PendingNamespace::TruncateZero) => {
                    match self.volume.truncate_file_object_qualified(
                        &self.worldline,
                        key,
                        0,
                        Default::default(),
                        dirty.object,
                    ) {
                        Ok(tx) => {
                            modified_tx = tx;
                        }
                        Err(error) => {
                            dirty.pending = Some(PendingNamespace::TruncateZero);
                            self.dirty.insert(key.to_string(), dirty);
                            return Err(error);
                        }
                    }
                }
                None => {}
            }
            self.update_object_nodes(key, logical_size, modified_tx);
            return Ok(());
        }
        let mut first_write = true;
        while let Some(write) = merged.pop_front() {
            let len = write.data.len();
            logical_size = logical_size.max(write.end());
            let result = if first_write {
                match (&pending, dirty.object) {
                    (Some(pending), Some(object)) => {
                        self.volume.write_range_fresh_object_qualified(
                            &self.worldline,
                            key,
                            write.offset,
                            &write.data,
                            pending.fresh_attrs(),
                            object,
                        )
                    }
                    (Some(pending), None) => self.volume.write_range_fresh(
                        &self.worldline,
                        key,
                        write.offset,
                        &write.data,
                        pending.fresh_attrs(),
                    ),
                    (None, Some(object)) => self.volume.write_range_object_qualified(
                        &self.worldline,
                        key,
                        write.offset,
                        &write.data,
                        Default::default(),
                        object,
                    ),
                    (None, None) => {
                        self.volume
                            .write_range(&self.worldline, key, write.offset, &write.data)
                    }
                }
            } else {
                match dirty.object {
                    Some(object) => self.volume.write_range_object_qualified(
                        &self.worldline,
                        key,
                        write.offset,
                        &write.data,
                        Default::default(),
                        object,
                    ),
                    None => {
                        self.volume
                            .write_range(&self.worldline, key, write.offset, &write.data)
                    }
                }
            };
            match result {
                Ok(tx) => {
                    modified_tx = tx;
                    dirty.bytes = dirty.bytes.saturating_sub(len);
                    self.dirty_bytes = self.dirty_bytes.saturating_sub(len);
                    if first_write && pending.is_some() {
                        let was_create = matches!(pending, Some(PendingNamespace::Create { .. }));
                        pending = None;
                        if was_create {
                            self.adopt_committed_object(key);
                            // The create's object now exists; later writes in
                            // this same flush compare-and-swap against it.
                            dirty.object = self.object_for_key(key);
                        }
                    }
                    first_write = false;
                }
                Err(error) => {
                    merged.push_front(write);
                    dirty.writes = merged;
                    dirty.pending = pending;
                    self.dirty.insert(key.to_string(), dirty);
                    return Err(error);
                }
            }
        }
        self.update_object_nodes(key, logical_size, modified_tx);
        Ok(())
    }

    /// Zero-fill a logical range in 1 MiB write_range commits (zero chunks
    /// deduplicate, so punched/zeroed ranges stay cheap). Commits are
    /// compare-and-swap qualified against the caller-validated object.
    fn zero_range(
        &mut self,
        key: &str,
        offset: u64,
        len: u64,
        expected: Option<u64>,
    ) -> Result<()> {
        let mut written = 0u64;
        while written < len {
            let chunk = (len - written).min(1024 * 1024) as usize;
            let data = vec![0u8; chunk];
            let _tx = match expected {
                Some(object) => self.volume.write_range_object_qualified(
                    &self.worldline,
                    key,
                    offset + written,
                    &data,
                    Default::default(),
                    object,
                )?,
                None => self
                    .volume
                    .write_range(&self.worldline, key, offset + written, &data)?,
            };
            written += chunk as u64;
        }
        Ok(())
    }

    fn flush_dirty_prefix(&mut self, prefix: &str) -> Result<()> {
        let descendant = format!("{prefix}/");
        let keys: Vec<String> = self
            .dirty
            .keys()
            .filter(|key| key.as_str() == prefix || key.starts_with(&descendant))
            .cloned()
            .collect();
        for key in keys {
            self.flush_dirty(&key)?;
        }
        Ok(())
    }

    fn rewrite_handle_prefix(&mut self, from: &str, to: &str) {
        let descendant = format!("{from}/");
        for handle in self.handles.values_mut() {
            if handle.key == from {
                handle.key = to.to_string();
            } else if let Some(suffix) = handle.key.strip_prefix(&descendant) {
                handle.key = format!("{to}/{suffix}");
            }
        }
    }

    /// Record a pending inode override for a rename/exchange that has not
    /// been applied to the volume yet. The key is remembered so a failed
    /// volume operation can roll it back: a stale override would be applied
    /// by the next refresh to a node the operation never moved, aliasing two
    /// nodes onto one inode (and dropping one from `ino_index`).
    fn record_inode_override(&mut self, key: String, ino: u64, recorded: &mut Vec<String>) {
        recorded.push(key.clone());
        self.inode_overrides.insert(key, ino);
    }

    fn rollback_inode_overrides(&mut self, recorded: &[String]) {
        for key in recorded {
            self.inode_overrides.remove(key);
        }
    }

    fn apply_inode_overrides(&mut self) {
        if self.inode_overrides.is_empty() {
            return;
        }
        let overrides = std::mem::take(&mut self.inode_overrides);
        for node in &mut self.nodes {
            if let Some(ino) = overrides.get(&node.key) {
                if self.materialized_dirs.remove(&node.ino) {
                    self.materialized_dirs.insert(*ino);
                }
                node.ino = *ino;
                self.inodes.current.insert(node.key.clone(), *ino);
                if node.object != 0 {
                    self.inodes.object_inodes.insert(node.object, *ino);
                }
            }
        }
        self.ino_index = self
            .nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (node.ino, index))
            .collect();
        // Inodes changed under stable keys/objects: ino_nodes must
        // follow. A full rebuild is the same cost class as the
        // ino_index rebuild above and only runs on rename paths.
        self.rebuild_indexes();
    }

    fn subtree_key_inodes(&self, root: u64) -> Vec<(String, u64)> {
        let mut output = Vec::new();
        let Some(root_index) = self.ino_index.get(&root).copied() else {
            return output;
        };
        let mut stack = vec![root_index];
        while let Some(index) = stack.pop() {
            let Some(node) = self.nodes.get(index) else {
                continue;
            };
            output.push((node.key.clone(), node.ino));
            stack.extend(node.children.values().copied());
        }
        output
    }

    fn append_detached_nodes(&mut self) {
        let detached: Vec<(String, u64)> = self
            .detached
            .iter()
            .map(|(key, ino)| (key.clone(), *ino))
            .collect();
        for (key, ino) in detached {
            if self.ino_index.contains_key(&ino) || !self.has_open_handles(&key) {
                continue;
            }
            let file = self
                .volume
                .list(&self.worldline, &key)
                .ok()
                .and_then(|files| files.into_iter().find(|file| file.path == key));
            let Some(file) = file else {
                continue;
            };
            let mut node = FuseNode::file(
                ino,
                ROOT_INO,
                file.object,
                file.size,
                file.modified_tx,
                key,
                file.attrs.clone(),
            );
            let posix_type = posix_attr_get(&node.attrs, POSIX_DIR_ATTR);
            if posix_type == Some("symlink") {
                node.kind = NodeKind::Symlink;
            } else if let Some(kind) = posix_type.and_then(special_kind_from_type) {
                node.kind = kind;
                node.size = 0;
            }
            node.mtime = node_time_attr(&node, POSIX_MTIME_ATTR, node.mtime);
            node.refresh_posix_cache();
            let index = self.nodes.len();
            self.nodes.push(node);
            self.index_pushed_node(index);

            self.ino_index.insert(ino, index);
        }
    }

    fn allocate_orphan_key(&mut self) -> String {
        let id = self.next_orphan;
        self.next_orphan += 1;
        format!("{ORPHAN_PREFIX}/{id}")
    }

    /// Swap handle keys between two prefixes through a temporary marker
    /// prefix, so handles follow their objects across an exchange.
    fn swap_handle_prefixes(&mut self, first: &str, second: &str) {
        const MARKER: &str = "\u{1}banyan/exchange-pending";
        let remap = |key: &str, from: &str, to: &str| -> String {
            if key == from {
                to.to_string()
            } else if let Some(suffix) = key.strip_prefix(&format!("{from}/")) {
                format!("{to}/{suffix}")
            } else {
                key.to_string()
            }
        };
        for handle in self.handles.values_mut() {
            handle.key = remap(&handle.key, first, MARKER);
        }
        for handle in self.handles.values_mut() {
            handle.key = remap(&handle.key, second, first);
        }
        for handle in self.handles.values_mut() {
            handle.key = remap(&handle.key, MARKER, second);
        }
    }

    /// `RENAME_EXCHANGE` for two existing objects. Inodes and open handles
    /// follow their objects to the exchanged paths, including whole directory
    /// subtrees. Exchanging a directory with a non-directory is `EINVAL`, as
    /// in `renameat2`.
    fn rename_exchange(
        &mut self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEmpty,
    ) {
        if self.ensure_dir_materialized(parent).is_err()
            || self.ensure_dir_materialized(newparent).is_err()
        {
            reply.error(libc::EIO);
            return;
        }
        let Some((source_ino, source_node)) = self.child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some((target_ino, target_node)) = self.child(newparent, newname) else {
            reply.error(libc::ENOENT);
            return;
        };
        if (source_node.kind == NodeKind::Directory) != (target_node.kind == NodeKind::Directory) {
            reply.error(libc::EINVAL);
            return;
        }
        let source_key = source_node.key.clone();
        let target_key = target_node.key.clone();
        if source_key == target_key {
            reply.ok();
            return;
        }
        let source_native = self.is_native_key(&source_key);
        let target_native = self.is_native_key(&target_key);
        if source_native && target_native {
            let exchanged = (|| -> std::result::Result<(), std::io::Error> {
                let source_path = self
                    .cache_path(&source_key)
                    .ok_or_else(|| std::io::Error::from_raw_os_error(libc::ENOENT))?;
                let target_path = self
                    .cache_path(&target_key)
                    .ok_or_else(|| std::io::Error::from_raw_os_error(libc::ENOENT))?;
                host_rename_exchange(&source_path, &target_path)
            })();
            match exchanged {
                Ok(()) => {
                    self.swap_handle_prefixes(&source_key, &target_key);
                    self.rebuild_native_nodes();
                    reply.ok();
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        if source_native != target_native {
            reply.error(libc::EXDEV);
            return;
        }
        if let Err(error) = self.flush_dirty_prefix(&source_key) {
            reply.error(crate_errno(&error));
            return;
        }
        if let Err(error) = self.flush_dirty_prefix(&target_key) {
            reply.error(crate_errno(&error));
            return;
        }
        // Staged creates materialized by the flushes above adopt their
        // committed objects; resolve both identities now so a cross-writer
        // replace landing between flush and exchange is rejected.
        let source_object = self.object_for_key(&source_key);
        let target_object = self.object_for_key(&target_key);
        // Subtree inode bookkeeping below needs every descendant
        // materialized, not just the placeholder roots.
        if self.materialize_subtree(source_ino).is_err()
            || self.materialize_subtree(target_ino).is_err()
        {
            reply.error(libc::EIO);
            return;
        }
        // Inodes follow objects: record every subtree inode's new key before
        // the refresh rebuilds nodes from path order.
        let source_prefix = format!("{source_key}/");
        let mut recorded_overrides: Vec<String> = Vec::new();
        for (old_key, ino) in self.subtree_key_inodes(source_ino) {
            let new_key = if old_key == source_key {
                target_key.clone()
            } else if let Some(suffix) = old_key.strip_prefix(&source_prefix) {
                format!("{target_key}/{suffix}")
            } else {
                continue;
            };
            self.record_inode_override(new_key, ino, &mut recorded_overrides);
        }
        let target_prefix = format!("{target_key}/");
        for (old_key, ino) in self.subtree_key_inodes(target_ino) {
            let new_key = if old_key == target_key {
                source_key.clone()
            } else if let Some(suffix) = old_key.strip_prefix(&target_prefix) {
                format!("{source_key}/{suffix}")
            } else {
                continue;
            };
            self.record_inode_override(new_key, ino, &mut recorded_overrides);
        }
        let mut expectations = Vec::new();
        if let Some(object) = source_object {
            expectations.push(self.expectation(&source_key, object));
        }
        if let Some(object) = target_object {
            expectations.push(self.expectation(&target_key, object));
        }
        match self.volume.exchange_prefixes_object_qualified(
            &self.worldline,
            &source_key,
            &target_key,
            &expectations,
        ) {
            Ok(_) => {
                self.swap_handle_prefixes(&source_key, &target_key);
                match self.refresh() {
                    Ok(()) => reply.ok(),
                    Err(error) => reply.error(crate_errno(&error)),
                }
            }
            Err(error) => {
                self.rollback_inode_overrides(&recorded_overrides);
                reply.error(crate_errno(&error))
            }
        }
    }

    /// Reject a rename onto an existing target under `RENAME_NOREPLACE`.
    fn rename_noreplace_target_exists(&self, parent: u64, name: &OsStr) -> bool {
        self.child(parent, name).is_some()
    }

    fn retarget_open_handles(&mut self, from: &str, to: &str) {
        for handle in self.handles.values_mut() {
            if handle.key == from {
                handle.key = to.to_string();
            }
        }
    }

    fn has_open_handles(&self, key: &str) -> bool {
        self.handles.values().any(|handle| handle.key == key)
    }

    fn flush_all_dirty(&mut self) -> Result<()> {
        let keys: Vec<String> = self.dirty.keys().cloned().collect();
        for key in keys {
            self.flush_dirty(&key)?;
        }
        Ok(())
    }

    fn parent_is_setgid(&self, parent: u64) -> bool {
        self.node(parent).is_some_and(|node| {
            node.kind == NodeKind::Directory
                && Self::numeric_attr(node, POSIX_MODE_ATTR, 0o755, 8) & libc::S_ISGID != 0
        })
    }

    fn insert_owner_attrs(
        &self,
        attrs: &mut BTreeMap<String, String>,
        req: &Request<'_>,
        parent: u64,
    ) {
        let inherit_group = self.parent_is_setgid(parent);
        let gid = if inherit_group {
            self.node(parent)
                .map(|node| Self::numeric_attr(node, POSIX_GID_ATTR, unsafe { libc::getgid() }, 10))
                .unwrap_or_else(|| req.gid())
        } else {
            req.gid()
        };
        attrs.insert(POSIX_UID_ATTR.to_string(), req.uid().to_string());
        attrs.insert(POSIX_GID_ATTR.to_string(), gid.to_string());
    }

    fn ensure_implicit_directory(&mut self, parent: u64) -> std::io::Result<()> {
        let Some(node) = self.node(parent) else {
            return Err(std::io::Error::from_raw_os_error(libc::ENOENT));
        };
        if node.kind != NodeKind::Directory {
            return Err(std::io::Error::from_raw_os_error(libc::ENOTDIR));
        }
        let key = node.key.clone();
        if key.is_empty() || self.is_native_key(&key) {
            return Ok(());
        }
        let has_marker = self
            .volume
            .list(&self.worldline, &key)
            .map_err(|error| crate_io_error(&error))?
            .into_iter()
            .any(|file| {
                file.path == key && posix_attr_get(&file.attrs, POSIX_DIR_ATTR) == Some("dir")
            });
        if has_marker {
            return Ok(());
        }
        let mut attrs = BTreeMap::new();
        attrs.insert(POSIX_DIR_ATTR.to_string(), "dir".to_string());
        for key in [
            POSIX_MODE_ATTR,
            POSIX_UID_ATTR,
            POSIX_GID_ATTR,
            POSIX_ATIME_ATTR,
            POSIX_MTIME_ATTR,
            POSIX_CTIME_ATTR,
            POSIX_BTIME_ATTR,
        ] {
            if let Some(value) = posix_attr_get(&node.attrs, key) {
                attrs.insert(key.to_string(), value.to_string());
            }
        }
        let mut write = WriteFile::new(key.clone(), Vec::new());
        write.attrs = attrs;
        self.volume
            .put_batch(&self.worldline, vec![write])
            .map(|_| ())
            .map_err(|error| crate_io_error(&error))?;
        // Keep in-memory projection coherent for subsequent ops in this session.
        if let Some(index) = self.node_index_for_key(&key) {
            let node = &mut self.nodes[index];
            node.object = 0;
            let attrs = Arc::make_mut(&mut node.attrs);
            attrs
                .entry(POSIX_DIR_ATTR.to_string())
                .or_insert_with(|| "dir".to_string());
        }
        Ok(())
    }

    fn preserved_dir_attrs(node: &FuseNode) -> BTreeMap<String, String> {
        let mut attrs = BTreeMap::new();
        attrs.insert(POSIX_DIR_ATTR.to_string(), "dir".to_string());
        for key in [
            POSIX_MODE_ATTR,
            POSIX_UID_ATTR,
            POSIX_GID_ATTR,
            POSIX_ATIME_ATTR,
            POSIX_MTIME_ATTR,
            POSIX_CTIME_ATTR,
            POSIX_BTIME_ATTR,
        ] {
            if let Some(value) = posix_attr_get(&node.attrs, key) {
                attrs.insert(key.to_string(), value.to_string());
            }
        }
        attrs
    }

    fn current_time_attrs() -> BTreeMap<String, String> {
        let now = encode_posix_time(SystemTime::now());
        let mut attrs = BTreeMap::new();
        attrs.insert(POSIX_ATIME_ATTR.to_string(), now.clone());
        attrs.insert(POSIX_MTIME_ATTR.to_string(), now.clone());
        attrs.insert(POSIX_CTIME_ATTR.to_string(), now.clone());
        attrs.insert(POSIX_BTIME_ATTR.to_string(), now);
        attrs
    }

    fn apply_time_change_attrs(
        &self,
        changes: &mut BTreeMap<String, Option<String>>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        ctime: Option<SystemTime>,
        crtime: Option<SystemTime>,
        now: SystemTime,
    ) {
        let now_encoded = encode_posix_time(now);
        let resolve = |value: TimeOrNow| match value {
            TimeOrNow::SpecificTime(time) => encode_posix_time(time),
            TimeOrNow::Now => now_encoded.clone(),
        };
        if let Some(atime) = atime {
            changes.insert(POSIX_ATIME_ATTR.to_string(), Some(resolve(atime)));
        }
        if let Some(mtime) = mtime {
            changes.insert(POSIX_MTIME_ATTR.to_string(), Some(resolve(mtime)));
        }
        if let Some(ctime) = ctime {
            changes.insert(POSIX_CTIME_ATTR.to_string(), Some(encode_posix_time(ctime)));
        } else if atime.is_some() || mtime.is_some() || crtime.is_some() {
            // POSIX ctime updates on inode metadata changes; keep it explicit.
            changes.insert(POSIX_CTIME_ATTR.to_string(), Some(now_encoded));
        }
        if let Some(crtime) = crtime {
            changes.insert(
                POSIX_BTIME_ATTR.to_string(),
                Some(encode_posix_time(crtime)),
            );
        }
    }

    fn numeric_attr(node: &FuseNode, key: &str, default: u32, radix: u32) -> u32 {
        posix_attr_get(&node.attrs, key)
            .and_then(|value| u32::from_str_radix(value, radix).ok())
            .unwrap_or(default)
    }

    /// Immediate subdirectory count for an unmaterialized lazy
    /// directory, from the volume's immediate-children view (same
    /// projection rules as materialization). `None` on volume error.
    fn lazy_subdir_count(&self, dir_key: &str) -> Option<u32> {
        let (_, children) = self.volume.list_children(&self.worldline, dir_key).ok()?;
        let mut count = 0u32;
        for child in &children {
            let child_key = join_key(dir_key, &child.name);
            if is_orphan_key(&child_key) {
                continue;
            }
            if child.file.is_none() && self.subtree_is_all_orphans(&child_key) {
                continue;
            }
            let is_dir = match &child.file {
                Some(file) => posix_attr_get(&file.attrs, POSIX_DIR_ATTR) == Some("dir"),
                None => child.descendants > 0,
            };
            if is_dir {
                count += 1;
            }
        }
        Some(count)
    }

    fn attr(&self, ino: u64, node: &FuseNode) -> FileAttr {
        let default_uid = unsafe { libc::getuid() };
        let default_gid = unsafe { libc::getgid() };
        // Use the parsed-posix cache when present; it is refreshed on
        // every attr mutation, and the fallback below is the exact
        // historical parse for nodes built outside those paths.
        let (cached_mode, cached_uid, cached_gid) = if node.posix_parsed {
            (node.posix_mode, node.posix_uid, node.posix_gid)
        } else {
            (
                parse_posix_attr(&node.attrs, POSIX_MODE_ATTR, 8),
                parse_posix_attr(&node.attrs, POSIX_UID_ATTR, 10),
                parse_posix_attr(&node.attrs, POSIX_GID_ATTR, 10),
            )
        };
        let uid = cached_uid.unwrap_or(default_uid);
        let gid = cached_gid.unwrap_or(default_gid);
        let mtime = node_time_attr(node, POSIX_MTIME_ATTR, node.mtime);
        let atime = node_time_attr(node, POSIX_ATIME_ATTR, mtime);
        let ctime = node_time_attr(node, POSIX_CTIME_ATTR, mtime);
        let crtime = node_time_attr(node, POSIX_BTIME_ATTR, UNIX_EPOCH);
        let materialized_links = node
            .children
            .values()
            .filter(|child| {
                self.nodes
                    .get(**child)
                    .is_some_and(|node| node.kind == NodeKind::Directory)
            })
            .count() as u32;
        // An unmaterialized lazy directory has no visible children
        // yet; count its immediate subdirectories in the volume
        // instead so the reported nlink is exact.
        let directory_links = if node.kind == NodeKind::Directory
            && self.lazy
            && !self.materialized_dirs.contains(&node.ino)
            && !self.is_native_key(&node.key)
        {
            self.lazy_subdir_count(&node.key)
                .unwrap_or(materialized_links)
        } else {
            materialized_links
        };
        let size = if self.is_native_key(&node.key) {
            node.size
        } else {
            self.logical_size(&node.key, node.size)
        };
        FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime,
            mtime,
            ctime,
            crtime,
            kind: match node.kind {
                NodeKind::Directory => FileType::Directory,
                NodeKind::File => FileType::RegularFile,
                NodeKind::Symlink => FileType::Symlink,
                NodeKind::Fifo => FileType::NamedPipe,
                NodeKind::Socket => FileType::Socket,
                NodeKind::BlockDevice => FileType::BlockDevice,
                NodeKind::CharDevice => FileType::CharDevice,
            },
            perm: {
                let default = match (node.kind, self.writable) {
                    (NodeKind::Directory, true) => 0o755,
                    (NodeKind::Directory, false) => 0o555,
                    (NodeKind::File, true) => 0o644,
                    (NodeKind::File, false) => 0o444,
                    (NodeKind::Symlink, _) => 0o777,
                    (
                        NodeKind::Fifo
                        | NodeKind::Socket
                        | NodeKind::BlockDevice
                        | NodeKind::CharDevice,
                        true,
                    ) => 0o644,
                    (
                        NodeKind::Fifo
                        | NodeKind::Socket
                        | NodeKind::BlockDevice
                        | NodeKind::CharDevice,
                        false,
                    ) => 0o444,
                };
                cached_mode.unwrap_or(default) as u16
            },
            nlink: match node.kind {
                NodeKind::Directory => 2 + directory_links,
                NodeKind::Symlink | NodeKind::Socket => 1,
                NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice
                    if node.host_nlink != 0 =>
                {
                    node.host_nlink
                }
                NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice
                    if node.object == 0 =>
                {
                    1
                }
                NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice
                    if self.lazy && self.lazy_incomplete && !self.is_native_key(&node.key) =>
                {
                    // Hard-link siblings may sit in directories that
                    // have not materialized yet; the volume object
                    // index counts every link regardless.
                    match self.volume.object_link_count(&self.worldline, node.object) {
                        Ok(count) if count > 0 => count,
                        _ => match self.object_link_counts.get(&node.object) {
                            Some(count) => (*count).max(1),
                            None => 1,
                        },
                    }
                }
                NodeKind::File | NodeKind::Fifo | NodeKind::BlockDevice | NodeKind::CharDevice => {
                    match self.object_link_counts.get(&node.object) {
                        // The indexed count is maintained at every push /
                        // replace / rebuild site. A missing entry (node
                        // built outside the tree, e.g. a getattr fallback)
                        // falls back to the historical full scan.
                        Some(count) => (*count).max(1),
                        None => self
                            .nodes
                            .iter()
                            .filter(|other| {
                                matches!(
                                    other.kind,
                                    NodeKind::File
                                        | NodeKind::Fifo
                                        | NodeKind::BlockDevice
                                        | NodeKind::CharDevice
                                ) && other.object == node.object
                                    && node.object != 0
                            })
                            .count()
                            .max(1) as u32,
                    }
                }
            },
            uid,
            gid,
            rdev: node_rdev(node),
            flags: 0,
            blksize: 4096,
        }
    }
}

impl AgentFuse {
    fn is_native_key(&self, key: &str) -> bool {
        self.native_caches.is_some() && is_native_cache_key(key)
    }

    fn cache_path(&self, key: &str) -> Option<PathBuf> {
        if !self.is_native_key(key) {
            return None;
        }
        self.native_caches
            .as_ref()
            .map(|root| root.path_for_key(key))
    }

    fn ensure_native_parent(&self, key: &str) -> Result<PathBuf> {
        let Some(root) = &self.native_caches else {
            return Err(crate::Error::Io(std::io::Error::from_raw_os_error(
                libc::ENOENT,
            )));
        };
        root.ensure_parent_dir(key)
    }

    fn node_index_for_key(&self, key: &str) -> Option<usize> {
        if let Some(&index) = self.key_index.get(key) {
            if self.nodes.get(index).is_some_and(|node| node.key == key) {
                return Some(index);
            }
            // Stale entry: fall through to the authoritative scan.
        }
        self.nodes.iter().position(|node| node.key == key)
    }

    /// Every node index sharing `ino` (native hard links), verified
    /// against the live nodes. Correctness depends on complete index
    /// maintenance; the linear-scan fallback only covers a wholly missing
    /// or mismatched inode entry, not a partially incomplete sibling list.
    fn node_indices_for_ino(&self, ino: u64) -> Vec<usize> {
        match self.ino_nodes.get(&ino) {
            Some(list) if !list.is_empty() => {
                let verified: Vec<usize> = list
                    .iter()
                    .copied()
                    .filter(|&index| self.nodes.get(index).is_some_and(|node| node.ino == ino))
                    .collect();
                if !verified.is_empty() {
                    return verified;
                }
                self.nodes
                    .iter()
                    .enumerate()
                    .filter(|(_, node)| node.ino == ino)
                    .map(|(index, _)| index)
                    .collect()
            }
            _ => self
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, node)| node.ino == ino)
                .map(|(index, _)| index)
                .collect(),
        }
    }

    fn file_size_for_key(&self, key: &str, fh: u64) -> u64 {
        if self.is_native_key(key) {
            if let Some(file) = self
                .handles
                .get(&fh)
                .and_then(|handle| handle.native_file.as_ref())
            {
                if let Ok(metadata) = file.metadata() {
                    return metadata.len();
                }
            }
            return self.committed_file_size(key);
        }
        self.logical_size(key, self.committed_file_size(key))
    }

    /// Insert (or refresh in place) the node for a native cache key
    /// from host metadata. Returns false when the entry cannot be
    /// represented (missing, ghost parent, or an unsupported file type
    /// such as a socket or device).
    /// Refresh every node sharing `ino` (hard links to one host file)
    /// from the same metadata, keeping per-node key/parent/children.
    /// Hard-linked siblings must never disagree about size or link
    /// count: the kernel cache is coherent only as long as every
    /// revalidation receives the truth.
    fn propagate_native_metadata(&mut self, ino: u64, metadata: &std::fs::Metadata, skip: usize) {
        let siblings: Vec<usize> = self
            .node_indices_for_ino(ino)
            .into_iter()
            .filter(|&position| position != skip)
            .collect();
        for sibling in siblings {
            let sibling_parent = self.nodes[sibling].parent;
            let sibling_children = self.nodes[sibling].children.clone();
            let sibling_key = self.nodes[sibling].key.clone();
            let sibling_object = self.nodes[sibling].object;
            let sibling_linkable =
                matches!(self.nodes[sibling].kind, NodeKind::File | NodeKind::Fifo);
            if let Some(mut refreshed) =
                native_fuse_node(ino, sibling_parent, sibling_key.clone(), metadata)
            {
                refreshed.children = sibling_children;
                self.nodes[sibling] = refreshed;
                self.reindex_replaced_node(
                    sibling,
                    &sibling_key,
                    ino,
                    sibling_object,
                    sibling_linkable,
                );
            }
        }
    }

    fn insert_native_node_with_metadata(
        &mut self,
        key: &str,
        metadata: &std::fs::Metadata,
        preferred_ino: Option<u64>,
        host_inodes: Option<&mut HashMap<(u64, u64), u64>>,
    ) -> bool {
        let (parent_key, name) = match key.rsplit_once('/') {
            Some((parent, name)) => (parent, name),
            None => ("", key),
        };
        let Some(parent_index) = self.node_index_for_key(parent_key) else {
            return false;
        };
        if self.nodes[parent_index].kind != NodeKind::Directory {
            return false;
        }
        let parent_ino = self.nodes[parent_index].ino;
        if let Some(&existing_index) = self.nodes[parent_index].children.get(name) {
            let ino = self.nodes[existing_index].ino;
            let children = self.nodes[existing_index].children.clone();
            let old_key = self.nodes[existing_index].key.clone();
            let old_object = self.nodes[existing_index].object;
            let old_linkable = matches!(
                self.nodes[existing_index].kind,
                NodeKind::File | NodeKind::Fifo
            );
            if let Some(mut node) = native_fuse_node(ino, parent_ino, key.to_string(), metadata) {
                node.children = children;
                self.nodes[existing_index] = node;
                self.reindex_replaced_node(existing_index, &old_key, ino, old_object, old_linkable);
                self.propagate_native_metadata(ino, metadata, existing_index);
                return true;
            }
            return false;
        }
        let kind = match native_fuse_node(ROOT_INO, ROOT_INO, String::new(), metadata) {
            Some(node) => node.kind,
            None => return false,
        };
        let ino = if let Some(preferred) = preferred_ino {
            preferred
        } else if kind == NodeKind::File {
            // Hard-linked host files share one inode, including across
            // refreshes: dedupe by host identity during a walk.
            match host_inodes {
                Some(map) => {
                    let host_key = (metadata.dev(), metadata.ino());
                    if let Some(existing) = map.get(&host_key) {
                        let existing = *existing;
                        self.inodes.current.insert(key.to_string(), existing);
                        existing
                    } else {
                        let ino = self.inodes.inode_for(key, 0);
                        map.insert(host_key, ino);
                        ino
                    }
                }
                None => self.inodes.inode_for(key, 0),
            }
        } else {
            self.inodes.inode_for(key, 0)
        };
        let Some(node) = native_fuse_node(ino, parent_ino, key.to_string(), metadata) else {
            return false;
        };
        let index = self.nodes.len();
        self.nodes.push(node);
        self.index_pushed_node(index);
        self.nodes[parent_index]
            .children
            .insert(name.to_string(), index);
        self.ino_index.insert(ino, index);
        // Sibling hard links share this host inode: inserting another
        // link raised the count for all of them, and every node must
        // agree before any kernel revalidation reads the stale one.
        self.propagate_native_metadata(ino, metadata, index);
        true
    }

    fn insert_native_node(&mut self, key: &str, preferred_ino: Option<u64>) -> bool {
        let Some(path) = self.cache_path(key) else {
            return false;
        };
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            return false;
        };
        self.insert_native_node_with_metadata(key, &metadata, preferred_ino, None)
    }

    fn refresh_native_node_from_metadata(&mut self, key: &str, metadata: &std::fs::Metadata) {
        let Some(index) = self.node_index_for_key(key) else {
            return;
        };
        let ino = self.nodes[index].ino;
        let parent_ino = self.nodes[index].parent;
        let children = self.nodes[index].children.clone();
        let old_key = self.nodes[index].key.clone();
        let old_object = self.nodes[index].object;
        let old_linkable = matches!(self.nodes[index].kind, NodeKind::File | NodeKind::Fifo);
        if let Some(mut node) = native_fuse_node(ino, parent_ino, key.to_string(), metadata) {
            node.children = children;
            self.nodes[index] = node;
            self.reindex_replaced_node(index, &old_key, ino, old_object, old_linkable);
        }
        // Hard links share one inode and one host file: refresh every
        // sibling, not just the resolved key, so no node can hand the
        // kernel a stale size or link count.
        self.propagate_native_metadata(ino, metadata, index);
    }

    fn update_native_node(&mut self, key: &str) {
        if !self.is_native_key(key) {
            return;
        }
        let Some(path) = self.cache_path(key) else {
            return;
        };
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            return;
        };
        if self.node_index_for_key(key).is_some() {
            self.refresh_native_node_from_metadata(key, &metadata);
        } else {
            self.insert_native_node_with_metadata(key, &metadata, None, None);
        }
    }

    /// Walk the native cache root and append nodes for every cache
    /// entry. Non-cache mirror directories (the volume ancestors of a
    /// nested cache root, mirrored on the host) are descended into but
    /// get no node of their own. Symlinked directories are never
    /// followed during the walk.
    fn append_native_cache_nodes(&mut self) {
        let Some(root) = self.native_caches.clone() else {
            return;
        };
        let branch_root = root.branch_root().to_path_buf();
        if !branch_root.is_dir() {
            return;
        }
        let mut host_inodes: HashMap<(u64, u64), u64> = HashMap::new();
        let mut stack: Vec<(PathBuf, String)> = vec![(branch_root.clone(), String::new())];
        while let Some((host_path, key)) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&host_path) else {
                continue;
            };
            let mut children: Vec<(PathBuf, String, String)> = Vec::new();
            for entry in entries.flatten() {
                // Non-UTF-8 host names cannot be addressed by the
                // slash-key projection; skip rather than alias them.
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                let child_key = join_key(&key, &name);
                children.push((entry.path(), child_key, name));
            }
            children.sort_by(|left, right| left.2.cmp(&right.2));
            let mut subdirs: Vec<(PathBuf, String)> = Vec::new();
            for (child_path, child_key, _name) in children {
                let Ok(metadata) = std::fs::symlink_metadata(&child_path) else {
                    continue;
                };
                if metadata.is_dir() {
                    subdirs.push((child_path.clone(), child_key.clone()));
                }
                if !is_native_cache_key(&child_key) {
                    continue;
                }
                if !self.insert_native_node_with_metadata(
                    &child_key,
                    &metadata,
                    None,
                    Some(&mut host_inodes),
                ) {
                    self.omitted_conflicts += 1;
                }
            }
            stack.extend(subdirs.into_iter().rev());
        }
    }

    fn strip_native_nodes(&mut self) {
        if self.native_caches.is_none() {
            return;
        }
        let old_nodes = std::mem::take(&mut self.nodes);
        let mut remap: HashMap<usize, usize> = HashMap::new();
        let mut nodes: Vec<FuseNode> = Vec::new();
        for (old_index, node) in old_nodes.into_iter().enumerate() {
            if is_native_cache_key(&node.key) {
                continue;
            }
            remap.insert(old_index, nodes.len());
            nodes.push(node);
        }
        for node in &mut nodes {
            node.children
                .retain(|_, child_index| remap.contains_key(child_index));
            for child_index in node.children.values_mut() {
                *child_index = remap[child_index];
            }
        }
        self.nodes = nodes;
        self.ino_index = self
            .nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (node.ino, index))
            .collect();
        let surviving: HashSet<u64> = self.nodes.iter().map(|node| node.ino).collect();
        self.materialized_dirs.retain(|ino| surviving.contains(ino));
        self.rebuild_indexes();
    }

    fn rebuild_native_nodes(&mut self) {
        self.strip_native_nodes();
        self.append_native_cache_nodes();
    }

    /// Remove a leaf node (unlink/rmdir of a native entry) and repair
    /// the vec indices stored in every surviving `children` map.
    fn remove_leaf_node(&mut self, key: &str) {
        let Some(index) = self.node_index_for_key(key) else {
            return;
        };
        if !self.nodes[index].children.is_empty() {
            return;
        }
        self.materialized_dirs.remove(&self.nodes[index].ino);
        let parent_ino = self.nodes[index].parent;
        let name = key.rsplit('/').next().unwrap_or(key).to_string();
        if let Some(&parent_index) = self.ino_index.get(&parent_ino) {
            if parent_index != index {
                self.nodes[parent_index].children.remove(&name);
            }
        }
        self.nodes.remove(index);
        for node in &mut self.nodes {
            for child_index in node.children.values_mut() {
                if *child_index > index {
                    *child_index -= 1;
                }
            }
        }
        self.ino_index = self
            .nodes
            .iter()
            .enumerate()
            .map(|(position, node)| (node.ino, position))
            .collect();
        // `Vec::remove` shifted every following index.
        self.rebuild_indexes();
    }

    fn rename_native(&self, source: &str, target: &str) -> std::io::Result<()> {
        let target_path = self
            .ensure_native_parent(target)
            .map_err(|error| crate_io_error(&error))?;
        let source_path = self
            .cache_path(source)
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::ENOENT))?;
        std::fs::rename(&source_path, &target_path)
    }

    #[allow(clippy::too_many_arguments)]
    fn copy_range_mixed(
        &mut self,
        source: &str,
        target: &str,
        offset_in: u64,
        offset_out: u64,
        len: u64,
        ino_in: u64,
        fh_in: u64,
        ino_out: u64,
        fh_out: u64,
    ) -> std::result::Result<u64, i32> {
        let source_native = self.is_native_key(source);
        let target_native = self.is_native_key(target);
        let mut source_bound: Option<u64> = None;
        let source_path = if source_native {
            self.cache_path(source).ok_or(libc::ENOENT)?
        } else {
            self.flush_dirty(source)
                .map_err(|error| crate_errno(&error))?;
            // Byte copies pin the source object for the whole loop: the
            // up-front comparison rejects a handle whose path was already
            // replaced, and every chunk read below is object-qualified so
            // a mid-copy replacement aborts ESTALE instead of silently
            // copying the replacement's bytes through the open handle.
            let bound = self.handle_object(ino_in, fh_in);
            if let Some(bound) = bound {
                if self.object_for_key(source) != Some(bound) {
                    return Err(libc::ESTALE);
                }
            }
            source_bound = bound;
            PathBuf::new()
        };
        let source_file = if source_native {
            Some(std::fs::File::open(&source_path).map_err(|error| errno_of(&error))?)
        } else {
            None
        };
        let source_committed = if source_native {
            std::fs::metadata(&source_path)
                .map_err(|error| errno_of(&error))?
                .len()
        } else {
            self.committed_file_size(source)
        };
        let target_path = if target_native {
            self.cache_path(target).ok_or(libc::ENOENT)?
        } else {
            self.flush_dirty(target)
                .map_err(|error| crate_errno(&error))?;
            PathBuf::new()
        };
        let target_file = if target_native {
            Some(
                OpenOptions::new()
                    .write(true)
                    .open(&target_path)
                    .map_err(|error| errno_of(&error))?,
            )
        } else {
            None
        };
        // A volume target opened on a staged create only binds its object
        // when the flush above commits the create; resolve afterwards so
        // the queued copy compare-and-swaps against the identity it
        // actually lands on (same shape as the volume-to-volume path).
        let target_object = if target_native {
            None
        } else {
            self.handle_object(ino_out, fh_out)
        };
        let mut copied = 0u64;
        while copied < len {
            let logical = if source_native {
                source_committed
            } else {
                self.logical_size(source, source_committed)
            };
            let avail = logical.saturating_sub(offset_in + copied);
            if avail == 0 {
                break;
            }
            let want = (len - copied).min(1024 * 1024).min(avail) as usize;
            let mut buffer = vec![0u8; want];
            let read: std::result::Result<usize, i32> = match &source_file {
                Some(file) => file
                    .read_at(&mut buffer, offset_in + copied)
                    .map_err(|error| error.raw_os_error().unwrap_or(libc::EIO)),
                None => {
                    let data = match source_bound {
                        Some(bound) => self.read_with_dirty_qualified(
                            source,
                            offset_in + copied,
                            want as u64,
                            source_committed,
                            bound,
                        ),
                        None => self.read_with_dirty(
                            source,
                            offset_in + copied,
                            want as u64,
                            source_committed,
                        ),
                    };
                    match data {
                        Ok(data) => {
                            buffer[..data.len()].copy_from_slice(&data);
                            Ok(data.len())
                        }
                        Err(error) => Err(crate_errno(&error)),
                    }
                }
            };
            let read = match read {
                Ok(read) => read,
                Err(error) => {
                    // POSIX partial-progress semantics: bytes already copied
                    // are a prefix the caller is entitled to hear about. A
                    // zero-progress failure keeps the read errno (including
                    // ESTALE from a replaced pinned volume source).
                    if copied > 0 {
                        if target_native {
                            if let Some(file) = &target_file {
                                if let Ok(metadata) = file.metadata() {
                                    self.refresh_native_node_from_metadata(target, &metadata);
                                }
                            }
                        }
                        return Ok(copied);
                    }
                    return Err(error);
                }
            };
            if read == 0 {
                break;
            }
            let write_result = match &target_file {
                Some(file) => file
                    .write_all_at(&buffer[..read], offset_out + copied)
                    .map_err(|error| error.raw_os_error().unwrap_or(libc::EIO)),
                None => self
                    .queue_write(
                        target.to_string(),
                        offset_out + copied,
                        &buffer[..read],
                        target_object,
                    )
                    .map_err(|error| crate_errno(&error)),
            };
            if let Err(error) = write_result {
                if copied > 0 {
                    if target_native {
                        if let Some(file) = &target_file {
                            if let Ok(metadata) = file.metadata() {
                                self.refresh_native_node_from_metadata(target, &metadata);
                            }
                        }
                    }
                    return Ok(copied);
                }
                return Err(error);
            }
            copied += read as u64;
        }
        if target_native {
            if let Some(file) = &target_file {
                if let Ok(metadata) = file.metadata() {
                    self.refresh_native_node_from_metadata(target, &metadata);
                }
            }
        } else {
            self.flush_dirty(target)
                .map_err(|error| crate_errno(&error))?;
        }
        Ok(copied)
    }
}

fn errno_of(error: &std::io::Error) -> i32 {
    error.raw_os_error().unwrap_or(libc::EIO)
}

fn crate_errno(error: &crate::Error) -> i32 {
    match error {
        crate::Error::BranchPolicy(_, _, errno) => *errno,
        crate::Error::ReadOnly => libc::EROFS,
        crate::Error::FileNotFound(_, _) => libc::ENOENT,
        // Compare-and-swap rejection: the object the caller validated was
        // swapped before the mutation committed -- exactly the POSIX
        // "stale file handle" semantic.
        crate::Error::StaleObject { .. } => libc::ESTALE,
        crate::Error::Io(io) => errno_of(io),
        _ => libc::EIO,
    }
}

fn crate_io_error(error: &crate::Error) -> std::io::Error {
    match error {
        crate::Error::Io(io) => std::io::Error::from_raw_os_error(errno_of(io)),
        other => std::io::Error::other(other.to_string()),
    }
}

fn c_path(path: &Path) -> Option<CString> {
    CString::new(path.as_os_str().as_bytes()).ok()
}

fn encode_posix_time(time: SystemTime) -> String {
    let (negative, duration) = match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => (false, duration),
        Err(error) => (true, error.duration()),
    };
    let secs = duration.as_secs();
    let nanos = duration.subsec_nanos();
    if negative {
        format!("-{secs}.{nanos:09}")
    } else {
        format!("{secs}.{nanos:09}")
    }
}

fn decode_posix_time(value: &str) -> Option<SystemTime> {
    let (negative, rest) = if let Some(rest) = value.strip_prefix('-') {
        (true, rest)
    } else {
        (false, value)
    };
    let (secs_str, nanos_str) = rest.split_once('.')?;
    if nanos_str.len() != 9 || !nanos_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if secs_str.is_empty() || !secs_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let secs = secs_str.parse::<u64>().ok()?;
    let nanos = nanos_str.parse::<u32>().ok()?;
    let duration = Duration::new(secs, nanos);
    if negative {
        UNIX_EPOCH.checked_sub(duration)
    } else {
        UNIX_EPOCH.checked_add(duration)
    }
}

fn node_time_attr(node: &FuseNode, key: &str, fallback: SystemTime) -> SystemTime {
    posix_attr_get(&node.attrs, key)
        .and_then(|value| decode_posix_time(value))
        .unwrap_or(fallback)
}

fn node_rdev(node: &FuseNode) -> u32 {
    posix_attr_get(&node.attrs, POSIX_RDEV_ATTR)
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(0)
}

fn special_kind_from_type(value: &str) -> Option<NodeKind> {
    match value {
        "fifo" => Some(NodeKind::Fifo),
        "socket" => Some(NodeKind::Socket),
        "block" | "blockdev" | "blk" => Some(NodeKind::BlockDevice),
        "char" | "chardev" | "chr" => Some(NodeKind::CharDevice),
        _ => None,
    }
}

fn open_native_file(
    path: &Path,
    flags: i32,
    create: bool,
    create_new: bool,
) -> std::io::Result<std::fs::File> {
    let access = flags & libc::O_ACCMODE;
    let mut options = OpenOptions::new();
    options.read(access != libc::O_WRONLY);
    options.write(access != libc::O_RDONLY);
    if create_new {
        options.create_new(true);
    } else if create {
        options.create(true);
    }
    if flags & libc::O_TRUNC != 0 && access != libc::O_RDONLY {
        options.truncate(true);
    }
    if flags & libc::O_APPEND != 0 && access != libc::O_RDONLY {
        options.append(true);
    }
    options.open(path)
}

fn host_rename_exchange(source: &Path, target: &Path) -> std::io::Result<()> {
    let source_c = c_path(source).ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
    let target_c = c_path(target).ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            source_c.as_ptr(),
            libc::AT_FDCWD,
            target_c.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Build a projection node from host metadata (`symlink_metadata`
/// semantics: a symlink is reported as itself, never followed).
/// Sockets and devices return `None` — they have no projection.
fn native_fuse_node(
    ino: u64,
    parent_ino: u64,
    key: String,
    metadata: &std::fs::Metadata,
) -> Option<FuseNode> {
    let file_type = metadata.file_type();
    let kind = if file_type.is_dir() {
        NodeKind::Directory
    } else if file_type.is_file() {
        NodeKind::File
    } else if file_type.is_symlink() {
        NodeKind::Symlink
    } else if file_type.is_fifo() {
        NodeKind::Fifo
    } else {
        return None;
    };
    let mut node = if kind == NodeKind::Directory {
        FuseNode::directory(ino, parent_ino, key)
    } else {
        FuseNode::file(ino, parent_ino, 0, metadata.len(), 0, key, BTreeMap::new())
    };
    node.kind = kind;
    if kind == NodeKind::Directory || kind == NodeKind::Fifo {
        node.size = 0;
    }
    let mtime = metadata.modified().unwrap_or_else(|_| SystemTime::now());
    node.mtime = mtime;
    let atime = metadata.accessed().unwrap_or(mtime);
    let ctime = UNIX_EPOCH
        + Duration::new(
            metadata.ctime().max(0) as u64,
            metadata.ctime_nsec().max(0) as u32,
        );
    node.host_nlink = metadata.nlink().max(1) as u32;
    let attrs = Arc::make_mut(&mut node.attrs);
    attrs.insert(
        POSIX_MODE_ATTR.to_string(),
        format!("{:o}", metadata.mode() & 0o7777),
    );
    attrs.insert(POSIX_UID_ATTR.to_string(), metadata.uid().to_string());
    attrs.insert(POSIX_GID_ATTR.to_string(), metadata.gid().to_string());
    attrs.insert(POSIX_ATIME_ATTR.to_string(), encode_posix_time(atime));
    attrs.insert(POSIX_MTIME_ATTR.to_string(), encode_posix_time(mtime));
    attrs.insert(POSIX_CTIME_ATTR.to_string(), encode_posix_time(ctime));
    node.refresh_posix_cache();
    Some(node)
}

impl Filesystem for AgentFuse {
    fn init(
        &mut self,
        _req: &Request<'_>,
        config: &mut KernelConfig,
    ) -> std::result::Result<(), i32> {
        // Ask the kernel to use READDIRPLUS (entries carry attributes
        // inline, saving a lookup round-trip per entry). Ignored when the
        // kernel does not advertise the capability.
        let _ = config.add_capabilities(consts::FUSE_DO_READDIRPLUS);
        if let Some(root) = &self.native_caches {
            let _ = root.ensure_branch_root();
        }
        // INIT runs on the session thread before any other request is
        // dispatched, after the mount syscall has already returned:
        // the deferred orphan cleanup belongs here (best-effort; a
        // failure leaves the invisible orphans for the retry at first
        // materialization rather than killing the mount).
        if self.orphan_cleanup_pending {
            if let Err(error) = self.cleanup_orphans_pending() {
                eprintln!(
                    "banyan: orphan cleanup at init failed ({error:#}); retrying at first access"
                );
            }
        }
        Ok(())
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let Some(parent_key) = self.node(parent).map(|node| node.key.clone()) else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some(name) = name.to_str() else {
            reply.error(libc::ENOENT);
            return;
        };
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if self.child(parent, name.as_ref()).is_none() && self.native_caches.is_some() {
            // Native cache entries are host-owned and can change
            // between kernel lookups (a disposable cache may be pruned
            // externally); resync the native subtree once before
            // reporting ENOENT.
            let candidate = join_key(&parent_key, name);
            if is_native_cache_key(&candidate) || is_native_cache_key(&parent_key) {
                self.rebuild_native_nodes();
            }
        }
        match self.child(parent, name.as_ref()) {
            Some((ino, node)) => {
                let attr = self.attr(ino, node);
                reply.entry(&TTL, &attr, 0);
            }
            None => reply.error(libc::ENOENT),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        if let Some(node) = self.node(ino) {
            reply.attr(&TTL, &self.attr(ino, node));
            return;
        }
        if let Some(handle) = fh.and_then(|fh| self.handles.get(&fh)) {
            if let Some(file) = handle.native_file.as_ref() {
                if let Ok(metadata) = file.metadata() {
                    if let Some(node) =
                        native_fuse_node(ino, ROOT_INO, handle.key.clone(), &metadata)
                    {
                        reply.attr(&TTL, &self.attr(ino, &node));
                        return;
                    }
                }
            }
            if self.volume.list(&self.worldline, &handle.key).is_ok() {
                let size = self.committed_file_size(&handle.key);
                let node = FuseNode::file(
                    ino,
                    ROOT_INO,
                    0,
                    size,
                    1,
                    handle.key.clone(),
                    BTreeMap::new(),
                );
                reply.attr(&TTL, &self.attr(ino, &node));
                return;
            }
        }
        reply.error(libc::ENOENT);
    }

    fn destroy(&mut self) {
        // Native-cache handles hold host files and are closed when the
        // handle map drops; their bytes are already on the host, so
        // only volume writeback (including staged create/truncate
        // namespace state, flushed via the same per-key path) can be
        // stranded here.
        // destroy() has no reply channel, so a failed commit cannot be
        // returned to the kernel — but it must never be silent: name every
        // discarded file on stderr. Each key is attempted independently so
        // one failing file does not strand the rest.
        let keys: Vec<String> = self.dirty.keys().cloned().collect();
        for key in keys {
            if let Err(error) = self.flush_dirty(&key) {
                eprintln!(
                    "banyan: ERROR: unmount could not commit dirty writes for {key} ({error:#}); they are discarded"
                );
            }
        }
        // Clean unmount: hand the writer leases back so the next mount does
        // not have to wait for them to expire.
        self.volume.release_replication_coordinator();
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let Some((kind, key)) = self.node(ino).map(|node| (node.kind, node.key.clone())) else {
            reply.error(libc::ENOENT);
            return;
        };
        if kind == NodeKind::File && self.is_native_key(&key) {
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            match open_native_file(&path, flags, false, false) {
                Ok(file) => {
                    if let Ok(metadata) = file.metadata() {
                        self.refresh_native_node_from_metadata(&key, &metadata);
                    }
                    let fh = self.allocate_handle(key, flags, Some(file));
                    // Immutable content-addressed data: a read-only open may
                    // keep the kernel page cache instead of dropping it.
                    let open_flags = if flags & libc::O_ACCMODE == libc::O_RDONLY {
                        consts::FOPEN_KEEP_CACHE
                    } else {
                        0
                    };
                    reply.opened(fh, open_flags);
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        match kind {
            NodeKind::File => {
                if flags & libc::O_TRUNC != 0 && flags & libc::O_ACCMODE != libc::O_RDONLY {
                    if !self.writable {
                        reply.error(libc::EROFS);
                        return;
                    }
                    if self.volume.allows_native_caches(&self.worldline) {
                        // Flush prior writes/pending first — unless a
                        // truncate is already staged cleanly (the kernel
                        // sends SETATTR(size=0) before OPEN for O_TRUNC),
                        // which must not be committed early here.
                        if !self.staged_truncate_clean(&key) {
                            if let Err(error) = self.flush_object_dirty(&key) {
                                reply.error(crate_errno(&error));
                                return;
                            }
                        }
                        // Stage the truncate instead of committing it now:
                        // it merges into this handle's first writeback flush
                        // (or commits at flush/release when nothing is
                        // written). The local size drops to 0 immediately,
                        // so reads and getattr through any handle on this
                        // mount already see the truncated file.
                        self.stage_pending_truncate(&key);
                    } else {
                        // Admission-limited branches truncate
                        // synchronously: policy failures surface at the
                        // operation that causes them.
                        if let Err(error) = self.flush_object_dirty(&key) {
                            reply.error(crate_errno(&error));
                            return;
                        }
                        // The flush materializes staged creates and adopts
                        // their objects; resolve the identity afterwards.
                        let object = self.object_for_key(&key);
                        let tx = match self.volume.truncate_file_object_qualified(
                            &self.worldline,
                            &key,
                            0,
                            Default::default(),
                            object,
                        ) {
                            Ok(tx) => tx,
                            Err(error) => {
                                reply.error(crate_errno(&error));
                                return;
                            }
                        };
                        self.update_object_nodes(&key, 0, tx);
                    }
                }
                let fh = self.allocate_handle(key, flags, None);
                // See the native-file branch: read-only opens of immutable
                // content may keep the page cache; writable handles must not.
                let open_flags = if flags & libc::O_ACCMODE == libc::O_RDONLY {
                    consts::FOPEN_KEEP_CACHE
                } else {
                    0
                };
                reply.opened(fh, open_flags);
            }
            NodeKind::Directory => reply.error(libc::EISDIR),
            NodeKind::Symlink => reply.error(libc::ELOOP),
            // Linux normally handles special-file open/read/write in the
            // pipe/socket/device layers without forwarding them to FUSE. If a
            // kernel does forward one, fail rather than pretending a stored
            // object is a live pipe, socket, or device.
            NodeKind::Fifo | NodeKind::Socket | NodeKind::BlockDevice | NodeKind::CharDevice => {
                reply.error(libc::ENXIO)
            }
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Symlink {
            reply.error(libc::EINVAL);
            return;
        }
        if self.is_native_key(&node.key) {
            let Some(path) = self.cache_path(&node.key) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::read_link(&path) {
                Ok(target) => reply.data(target.as_os_str().as_bytes()),
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        match self
            .volume
            .read_range(&self.worldline, &node.key, 0, node.size)
        {
            Ok(target) => reply.data(&target),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if self.child(parent, link_name).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(key) = self.child_key(parent, link_name) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        if self.is_native_key(&key) {
            if !self.writable {
                reply.error(libc::EROFS);
                return;
            }
            if let Err(error) = self.ensure_native_parent(&key) {
                reply.error(crate_errno(&error));
                return;
            }
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            if let Err(error) = std::os::unix::fs::symlink(target, &path) {
                reply.error(errno_of(&error));
                return;
            }
            self.insert_native_node(&key, None);
            let Some((ino, node)) = self.child(parent, link_name) else {
                reply.error(libc::EIO);
                return;
            };
            reply.entry(&TTL, &self.attr(ino, node), 0);
            return;
        }
        let mut write = WriteFile::new(key, target.as_os_str().as_bytes().to_vec());
        write
            .attrs
            .insert(POSIX_DIR_ATTR.to_string(), "symlink".to_string());
        write
            .attrs
            .insert(POSIX_MODE_ATTR.to_string(), "777".to_string());
        self.insert_owner_attrs(&mut write.attrs, req, parent);
        for (k, v) in Self::current_time_attrs() {
            write.attrs.insert(k, v);
        }
        if self.volume.put_batch(&self.worldline, vec![write]).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if self.refresh().is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((ino, node)) = self.child(parent, link_name) else {
            reply.error(libc::EIO);
            return;
        };
        reply.entry(&TTL, &self.attr(ino, node), 0);
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        ctime: Option<SystemTime>,
        fh: Option<u64>,
        crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let Some((key, kind)) = self.node(ino).map(|node| (node.key.clone(), node.kind)) else {
            reply.error(libc::ENOENT);
            return;
        };
        if size.is_some() && kind != NodeKind::File {
            reply.error(libc::EISDIR);
            return;
        }
        if self.is_native_key(&key) {
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            if let Some(size) = size {
                let result = match self
                    .handles
                    .get(&fh.unwrap_or(0))
                    .and_then(|handle| handle.native_file.as_ref())
                {
                    Some(file) => file.set_len(size),
                    None => OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .and_then(|file| file.set_len(size)),
                };
                if let Err(error) = result {
                    reply.error(errno_of(&error));
                    return;
                }
            }
            if let Some(mode) = mode {
                if kind != NodeKind::Symlink {
                    let permissions = std::fs::Permissions::from_mode(mode & 0o7777);
                    if let Err(error) = std::fs::set_permissions(&path, permissions) {
                        reply.error(errno_of(&error));
                        return;
                    }
                }
            }
            if uid.is_some() || gid.is_some() {
                let Some(c_path) = c_path(&path) else {
                    reply.error(libc::EINVAL);
                    return;
                };
                let result = unsafe {
                    libc::chown(
                        c_path.as_ptr(),
                        uid.unwrap_or(u32::MAX),
                        gid.unwrap_or(u32::MAX),
                    )
                };
                if result != 0 {
                    reply.error(
                        std::io::Error::last_os_error()
                            .raw_os_error()
                            .unwrap_or(libc::EIO),
                    );
                    return;
                }
            }
            self.update_native_node(&key);
            let Some(node) = self.node(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            reply.attr(&TTL, &self.attr(ino, node));
            return;
        }
        if kind == NodeKind::Directory
            && (mode.is_some()
                || uid.is_some()
                || gid.is_some()
                || atime.is_some()
                || mtime.is_some()
                || ctime.is_some()
                || crtime.is_some())
        {
            if let Err(error) = self.ensure_implicit_directory(ino) {
                reply.error(errno_of(&error));
                return;
            }
        }
        if let Some(size) = size {
            // Truncate-to-zero stages like O_TRUNC: the kernel sends
            // SETATTR(size=0) ahead of OPEN(O_TRUNC), so committing here
            // would defeat the merged first-write commit. It lands at
            // the next writeback flush instead; nonzero sizes below
            // keep the direct synchronous truncate.
            if size == 0 && self.volume.allows_native_caches(&self.worldline) {
                if !self.writable {
                    reply.error(libc::EROFS);
                    return;
                }
                if !self.staged_truncate_clean(&key) {
                    if let Err(error) = self.flush_object_dirty(&key) {
                        reply.error(crate_errno(&error));
                        return;
                    }
                }
                self.stage_pending_truncate(&key);
            } else {
                if let Err(error) = self.flush_object_dirty(&key) {
                    reply.error(crate_errno(&error));
                    return;
                }
                // The flushes above materialize staged creates and adopt
                // their committed objects; resolve the identity now so a
                // cross-writer replacement after the flush is rejected.
                let object = self.object_for_key(&key);
                let tx = match self.volume.truncate_file_object_qualified(
                    &self.worldline,
                    &key,
                    size,
                    Default::default(),
                    object,
                ) {
                    Ok(tx) => tx,
                    Err(error) => {
                        reply.error(crate_errno(&error));
                        return;
                    }
                };
                self.update_object_nodes(&key, size, tx);
            }
        }
        let mut changes = BTreeMap::new();
        if let Some(mode) = mode {
            changes.insert(
                POSIX_MODE_ATTR.to_string(),
                Some(format!("{:o}", mode & 0o7777)),
            );
        }
        if let Some(uid) = uid {
            changes.insert(POSIX_UID_ATTR.to_string(), Some(uid.to_string()));
        }
        if let Some(gid) = gid {
            changes.insert(POSIX_GID_ATTR.to_string(), Some(gid.to_string()));
        }
        self.apply_time_change_attrs(&mut changes, atime, mtime, ctime, crtime, SystemTime::now());
        // Truncation already bumped mtime/ctime via update_object_nodes; don't overwrite with only explicit times unless requested.
        if !changes.is_empty() {
            // A pending create has no volume file to re-attribute yet;
            // materialize it (with any queued writes) before applying
            // the attr change to the committed object.
            if let Err(error) = self.flush_pending_for(&key) {
                reply.error(crate_errno(&error));
                return;
            }
            // Resolved after the materializing flush: a staged create's
            // object only exists once the flush commit adopts it.
            let object = self.object_for_key(&key);
            if let Err(error) = self.volume.update_file_attrs_object_qualified(
                &self.worldline,
                &key,
                changes.clone(),
                object,
            ) {
                reply.error(crate_errno(&error));
                return;
            }
            self.update_object_attrs(&key, &changes);
        }
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        reply.attr(&TTL, &self.attr(ino, node));
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if self.child(parent, name).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(key) = self.child_key(parent, name) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        if self.is_native_key(&key) {
            if !self.writable {
                reply.error(libc::EROFS);
                return;
            }
            if let Err(error) = self.ensure_native_parent(&key) {
                reply.error(crate_errno(&error));
                return;
            }
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            if let Err(error) = std::fs::create_dir(&path) {
                reply.error(if error.kind() == std::io::ErrorKind::AlreadyExists {
                    libc::EEXIST
                } else {
                    errno_of(&error)
                });
                return;
            }
            let mut effective_mode = (mode & !umask) & 0o7777;
            if self.parent_is_setgid(parent) {
                effective_mode |= libc::S_ISGID;
            }
            let _ =
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(effective_mode));
            let gid = if self.parent_is_setgid(parent) {
                self.node(parent)
                    .map(|node| Self::numeric_attr(node, POSIX_GID_ATTR, req.gid(), 10))
                    .unwrap_or_else(|| req.gid())
            } else {
                req.gid()
            };
            if let Some(c_path) = c_path(&path) {
                let _ = unsafe { libc::chown(c_path.as_ptr(), req.uid(), gid) };
            }
            self.insert_native_node(&key, None);
            let Some((ino, node)) = self.child(parent, name) else {
                reply.error(libc::EIO);
                return;
            };
            reply.entry(&TTL, &self.attr(ino, node), 0);
            return;
        }
        let mut write = WriteFile::new(key, Vec::new());
        write
            .attrs
            .insert(POSIX_DIR_ATTR.to_string(), "dir".to_string());
        let mut effective_mode = (mode & !umask) & 0o7777;
        if self.parent_is_setgid(parent) {
            effective_mode |= libc::S_ISGID;
        }
        write
            .attrs
            .insert(POSIX_MODE_ATTR.to_string(), format!("{:o}", effective_mode));
        self.insert_owner_attrs(&mut write.attrs, req, parent);
        for (k, v) in Self::current_time_attrs() {
            write.attrs.insert(k, v);
        }
        if let Err(error) = self.volume.put_batch(&self.worldline, vec![write]) {
            reply.error(match error {
                crate::Error::ReadOnly => libc::EROFS,
                _ => libc::EIO,
            });
            return;
        }
        if self.refresh().is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((ino, node)) = self.child(parent, name) else {
            reply.error(libc::EIO);
            return;
        };
        reply.entry(&TTL, &self.attr(ino, node), 0);
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((ino, node)) = self.child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind == NodeKind::Directory {
            reply.error(libc::EISDIR);
            return;
        }
        let key = node.key.clone();
        let expected_object = (node.object != 0).then_some(node.object);
        let parent_key = self.node(parent).map(|n| n.key.clone());
        let preserved_parent = self.node(parent).and_then(|n| {
            (n.kind == NodeKind::Directory && !n.key.is_empty())
                .then(|| Self::preserved_dir_attrs(n))
        });
        if self.is_native_key(&key) {
            // Host unlink drops the name immediately; an open native
            // handle keeps the host file alive through its fd.
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    let shared_ino = self
                        .node_index_for_key(&key)
                        .map(|index| self.nodes[index].ino);
                    self.remove_leaf_node(&key);
                    // The host inode survived through other hard links:
                    // propagate the dropped link count so a later
                    // revalidation cannot resurrect a stale count.
                    if let Some(shared_ino) = shared_ino {
                        let sibling_keys: Vec<String> = self
                            .node_indices_for_ino(shared_ino)
                            .into_iter()
                            .map(|index| self.nodes[index].key.clone())
                            .collect();
                        for sibling_key in sibling_keys {
                            self.update_native_node(&sibling_key);
                        }
                    }
                    reply.ok();
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        if let Err(error) = self.flush_dirty(&key) {
            reply.error(crate_errno(&error));
            return;
        }
        // A pending create adopts its object during the flush; re-resolve so
        // the qualification binds the object the mutation will actually see.
        let expected_object = self
            .node_index_for_key(&key)
            .map(|index| self.nodes[index].object)
            .filter(|object| *object != 0)
            .or(expected_object);
        if let Some(attrs) = preserved_parent.clone() {
            if let Err(error) = self.ensure_implicit_directory(parent) {
                reply.error(errno_of(&error));
                return;
            }
            // keep attrs for re-materialization fallback below
            let _ = attrs;
        }
        let result = if self.has_open_handles(&key) {
            let orphan = self.allocate_orphan_key();
            let expectations: Vec<_> = expected_object
                .map(|object| self.expectation(&key, object))
                .into_iter()
                .collect();
            self.volume
                .rename_file_object_qualified(&self.worldline, &key, &orphan, &expectations)
                .map(|_| {
                    self.retarget_open_handles(&key, &orphan);
                    self.detached.insert(orphan, ino);
                })
        } else {
            let expectations: Vec<_> = expected_object
                .map(|object| self.expectation(&key, object))
                .into_iter()
                .collect();
            self.volume
                .delete_batch_object_qualified(
                    &self.worldline,
                    std::slice::from_ref(&key),
                    Default::default(),
                    &expectations,
                )
                .map(|_| ())
        };
        match result {
            Ok(_) => {
                // Preserve implicit parent directory metadata across child removal.
                if let Some(parent_key) = parent_key {
                    if !parent_key.is_empty() && !self.is_native_key(&parent_key) {
                        if let Some(parent_node) = self.node(parent) {
                            let has_marker = self
                                .volume
                                .list(&self.worldline, &parent_key)
                                .ok()
                                .is_some_and(|files| {
                                    files.iter().any(|file| {
                                        file.path == parent_key
                                            && posix_attr_get(&file.attrs, POSIX_DIR_ATTR)
                                                == Some("dir")
                                    })
                                });
                            let has_other_children = self
                                .volume
                                .list(&self.worldline, &format!("{parent_key}/"))
                                .ok()
                                .is_some_and(|files| !files.is_empty());
                            if !has_marker && has_other_children {
                                let mut write = WriteFile::new(parent_key, Vec::new());
                                write.attrs = Self::preserved_dir_attrs(parent_node);
                                let _ = self.volume.put_batch(&self.worldline, vec![write]);
                            }
                        }
                    }
                }
                match self.refresh() {
                    Ok(()) => reply.ok(),
                    Err(error) => reply.error(crate_errno(&error)),
                }
            }
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((child_ino, child_kind)) =
            self.child(parent, name).map(|(ino, node)| (ino, node.kind))
        else {
            reply.error(libc::ENOENT);
            return;
        };
        if child_kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        // A placeholder directory's emptiness is only known once its
        // own immediate children are materialized.
        if self.ensure_dir_materialized(child_ino).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some(node) = self.node(child_ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if !node.children.is_empty() {
            reply.error(libc::ENOTEMPTY);
            return;
        }
        if self.is_native_key(&node.key) {
            let key = node.key.clone();
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::remove_dir(&path) {
                Ok(()) => {
                    self.remove_leaf_node(&key);
                    reply.ok();
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        // Implicit directories have no object to remove. Explicit directory markers do.
        let marker_object = self
            .volume
            .list(&self.worldline, &node.key)
            .ok()
            .and_then(|files| {
                files
                    .iter()
                    .find(|file| {
                        file.path == node.key
                            && posix_attr_get(&file.attrs, POSIX_DIR_ATTR) == Some("dir")
                    })
                    .map(|file| file.object)
            });
        if let Some(object) = marker_object {
            if let Err(error) = self.volume.delete_batch_object_qualified(
                &self.worldline,
                std::slice::from_ref(&node.key),
                Default::default(),
                &[self.expectation(&node.key, object)],
            ) {
                reply.error(crate_errno(&error));
                return;
            }
        }
        match self.refresh() {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn fallocate(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        length: i64,
        mode: i32,
        reply: ReplyEmpty,
    ) {
        let Some(key) = self.handle_key(ino, fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::File {
            reply.error(libc::EISDIR);
            return;
        }
        if offset < 0 || length < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        const SUPPORTED: i32 =
            libc::FALLOC_FL_KEEP_SIZE | libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_ZERO_RANGE;
        if mode & !SUPPORTED != 0 {
            reply.error(libc::EOPNOTSUPP);
            return;
        }
        if self.is_native_key(&key) {
            let Some(fd) = self
                .handles
                .get(&fh)
                .and_then(|handle| handle.native_file.as_ref())
                .map(|file| file.as_raw_fd())
            else {
                reply.error(libc::EBADF);
                return;
            };
            let result = unsafe { libc::fallocate(fd, mode, offset, length) };
            if result != 0 {
                reply.error(
                    std::io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                );
                return;
            }
            self.update_native_node(&key);
            reply.ok();
            return;
        }
        if let Err(error) = self.flush_object_dirty(&key) {
            reply.error(crate_errno(&error));
            return;
        }
        let offset = offset as u64;
        let length = length as u64;
        let end = offset.saturating_add(length);
        let size = self.committed_file_size(&key);
        let object = self.handle_object(ino, fh);
        let truncate_to = |fuse: &mut Self, new_size: u64| -> Result<()> {
            fuse.volume
                .truncate_file_object_qualified(
                    &fuse.worldline.clone(),
                    &key.clone(),
                    new_size,
                    Default::default(),
                    object,
                )
                .map(|_| ())
        };
        let result = if mode & libc::FALLOC_FL_PUNCH_HOLE != 0 {
            let zero_end = end.min(size);
            if zero_end > offset {
                self.zero_range(&key, offset, zero_end - offset, object)
            } else {
                Ok(())
            }
        } else if mode & libc::FALLOC_FL_ZERO_RANGE != 0 {
            let mut outcome = if length > 0 {
                self.zero_range(&key, offset, length, object)
            } else {
                Ok(())
            };
            if outcome.is_ok() && mode & libc::FALLOC_FL_KEEP_SIZE == 0 && end > size {
                outcome = truncate_to(self, end);
            }
            outcome
        } else if mode & libc::FALLOC_FL_KEEP_SIZE != 0 {
            // Preallocation only: holes already read as zeros in this
            // model and the size is unchanged, so nothing to do.
            Ok(())
        } else if end > size {
            truncate_to(self, end)
        } else {
            Ok(())
        };
        match result {
            Ok(()) => match self.refresh() {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(crate_errno(&error)),
            },
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn link(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        if self.ensure_dir_materialized(newparent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((source_ino, source_node)) = self.node(ino).map(|node| (ino, node)) else {
            reply.error(libc::ENOENT);
            return;
        };
        if !matches!(source_node.kind, NodeKind::File | NodeKind::Fifo) {
            reply.error(if source_node.kind == NodeKind::Directory {
                libc::EISDIR
            } else {
                libc::EPERM
            });
            return;
        }
        let source_object = (source_node.object != 0).then_some(source_node.object);
        if self.child(newparent, newname).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(target_key) = self.child_key(newparent, newname) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        let source_key = source_node.key.clone();
        let source_native = self.is_native_key(&source_key);
        let target_native = self.is_native_key(&target_key);
        if source_native && target_native {
            let linked = self
                .ensure_native_parent(&target_key)
                .and_then(|target_path| {
                    let source_path = self.cache_path(&source_key).ok_or_else(|| {
                        crate::Error::Io(std::io::Error::from_raw_os_error(libc::ENOENT))
                    })?;
                    std::fs::hard_link(&source_path, &target_path).map_err(crate::Error::from)
                });
            if let Err(error) = linked {
                reply.error(crate_errno(&error));
                return;
            }
            self.insert_native_node(&target_key, Some(source_ino));
            let Some((target_ino, target_node)) = self.child(newparent, newname) else {
                reply.error(libc::EIO);
                return;
            };
            reply.entry(&TTL, &self.attr(target_ino, target_node), 0);
            return;
        }
        if source_native != target_native {
            // A hard link cannot span the volume/native boundary.
            reply.error(libc::EXDEV);
            return;
        }
        // A pending create has no volume object to link yet; a pending
        // truncate must land before the new path shares the object.
        if let Err(error) = self.flush_pending_for(&source_key) {
            reply.error(crate_errno(&error));
            return;
        }
        // A pending create adopts its object during the flush; re-resolve so
        // the qualification binds the object the mutation will actually see
        // rather than linking a replacement after a swap (same shape as
        // unlink's re-resolution).
        let source_object = self
            .node_index_for_key(&source_key)
            .map(|index| self.nodes[index].object)
            .filter(|object| *object != 0)
            .or(source_object);
        let expectations: Vec<_> = source_object
            .map(|object| vec![self.expectation(&source_key, object)])
            .unwrap_or_default();
        if let Err(error) = self.volume.hard_link_object_qualified(
            &self.worldline,
            &source_key,
            &target_key,
            &expectations,
        ) {
            reply.error(crate_errno(&error));
            return;
        }
        if self.refresh().is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((target_ino, target_node)) = self.child(newparent, newname) else {
            reply.error(libc::EIO);
            return;
        };
        reply.entry(&TTL, &self.attr(target_ino, target_node), 0);
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        let known_flags = libc::RENAME_NOREPLACE | libc::RENAME_EXCHANGE;
        if flags & !known_flags != 0
            || flags & libc::RENAME_NOREPLACE != 0 && flags & libc::RENAME_EXCHANGE != 0
        {
            reply.error(libc::EINVAL);
            return;
        }
        if flags & libc::RENAME_EXCHANGE != 0 {
            self.rename_exchange(parent, name, newparent, newname, reply);
            return;
        }
        if self.ensure_dir_materialized(parent).is_err()
            || self.ensure_dir_materialized(newparent).is_err()
        {
            reply.error(libc::EIO);
            return;
        }
        let Some((source_ino, source_node)) = self.child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some(target_key) = self.child_key(newparent, newname) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        let source_kind = source_node.kind;
        let source_key = source_node.key.clone();
        let mut replaced_target_ino = None;
        if flags & libc::RENAME_NOREPLACE != 0
            && self.rename_noreplace_target_exists(newparent, newname)
        {
            reply.error(libc::EEXIST);
            return;
        }
        // Directory-onto-directory rename needs the target's true
        // emptiness, which a placeholder cannot answer.
        if let Some((target_ino, target_kind)) = self
            .child(newparent, newname)
            .map(|(ino, node)| (ino, node.kind))
        {
            if target_kind == NodeKind::Directory
                && self.ensure_dir_materialized(target_ino).is_err()
            {
                reply.error(libc::EIO);
                return;
            }
        }
        if let Some((target_ino, target_node)) = self.child(newparent, newname) {
            match (source_kind, target_node.kind) {
                (
                    NodeKind::File
                    | NodeKind::Symlink
                    | NodeKind::Fifo
                    | NodeKind::Socket
                    | NodeKind::BlockDevice
                    | NodeKind::CharDevice,
                    NodeKind::Directory,
                ) => {
                    reply.error(libc::EISDIR);
                    return;
                }
                (
                    NodeKind::Directory,
                    NodeKind::File
                    | NodeKind::Symlink
                    | NodeKind::Fifo
                    | NodeKind::Socket
                    | NodeKind::BlockDevice
                    | NodeKind::CharDevice,
                ) => {
                    reply.error(libc::ENOTDIR);
                    return;
                }
                (NodeKind::Directory, NodeKind::Directory) if !target_node.children.is_empty() => {
                    reply.error(libc::ENOTEMPTY);
                    return;
                }
                _ => {}
            }
            if target_node.key == source_key {
                reply.ok();
                return;
            }
            replaced_target_ino = Some(target_ino);
        }
        let source_native = self.is_native_key(&source_key);
        let target_native = self.is_native_key(&target_key);
        if source_native && target_native {
            match self.rename_native(&source_key, &target_key) {
                Ok(()) => {
                    self.rewrite_handle_prefix(&source_key, &target_key);
                    for (key, ino) in self.subtree_key_inodes(source_ino) {
                        if let Some(suffix) = key.strip_prefix(&source_key) {
                            self.inodes.current.remove(&key);
                            self.inodes
                                .current
                                .insert(format!("{target_key}{suffix}"), ino);
                        }
                    }
                    self.rebuild_native_nodes();
                    reply.ok();
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        if source_native != target_native {
            // The native cache and the journal have no shared atomic
            // commit. Let callers opt into copy/unlink across stores.
            reply.error(libc::EXDEV);
            return;
        }
        // Both volume-side: a native cache subtree under the renamed
        // directory is not moved with it. The cache is disposable and
        // keyed by path, so the stale subtree simply stays under the
        // old key in the cache root where it can be deleted; the
        // renamed directory starts with an empty cache.
        if let Err(error) = self.flush_dirty_prefix(&source_key) {
            reply.error(crate_errno(&error));
            return;
        }
        if target_key != source_key {
            if let Err(error) = self.flush_dirty(&target_key) {
                reply.error(crate_errno(&error));
                return;
            }
        }
        // Staged creates materialized by the flushes above adopt their
        // committed objects; resolve both identities now so a cross-writer
        // replace landing between flush and rename is rejected.
        let source_object = self.object_for_key(&source_key);
        let target_object = self.object_for_key(&target_key);
        let target_orphan = if self.has_open_handles(&target_key) {
            Some(self.allocate_orphan_key())
        } else {
            None
        };
        // Recorded inode overrides below must cover the whole moved
        // subtree, including directories not yet descended into.
        if self.materialize_subtree(source_ino).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let source_prefix = format!("{source_key}/");
        let mut recorded_overrides: Vec<String> = Vec::new();
        for (old_key, ino) in self.subtree_key_inodes(source_ino) {
            let new_key = if old_key == source_key {
                target_key.clone()
            } else if let Some(suffix) = old_key.strip_prefix(&source_prefix) {
                format!("{target_key}/{suffix}")
            } else {
                continue;
            };
            self.record_inode_override(new_key, ino, &mut recorded_overrides);
        }
        let mut expectations = Vec::new();
        if let Some(object) = source_object {
            expectations.push(self.expectation(&source_key, object));
        }
        if let Some(object) = target_object {
            expectations.push(self.expectation(&target_key, object));
        }
        match self.volume.rename_prefix_object_qualified(
            &self.worldline,
            &source_key,
            &target_key,
            target_orphan.as_deref(),
            &expectations,
        ) {
            Ok(_) => {
                if let Some(orphan) = target_orphan {
                    self.retarget_open_handles(&target_key, &orphan);
                    if let Some(ino) = replaced_target_ino {
                        self.detached.insert(orphan, ino);
                    }
                }
                self.rewrite_handle_prefix(&source_key, &target_key);
                match self.refresh() {
                    Ok(()) => reply.ok(),
                    Err(error) => reply.error(crate_errno(&error)),
                }
            }
            Err(error) => {
                // The rename never happened: the recorded overrides would
                // otherwise be applied by the next refresh to nodes that
                // still hold their old keys.
                self.rollback_inode_overrides(&recorded_overrides);
                reply.error(crate_errno(&error))
            }
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        if !self.handle_writable(_fh) {
            reply.error(libc::EBADF);
            return;
        }
        let Some(key) = self.handle_key(ino, _fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self
            .node(ino)
            .is_some_and(|node| node.kind != NodeKind::File)
        {
            reply.error(libc::EISDIR);
            return;
        }
        if self.is_native_key(&key) {
            let written = match self
                .handles
                .get(&_fh)
                .and_then(|handle| handle.native_file.as_ref())
            {
                Some(file) => file.write_at(data, offset as u64),
                None => match self.cache_path(&key) {
                    Some(path) => OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .and_then(|file| file.write_at(data, offset as u64)),
                    None => Err(std::io::Error::from_raw_os_error(libc::ENOENT)),
                },
            };
            match written {
                Ok(count) => {
                    if let Some(metadata) = self
                        .handles
                        .get(&_fh)
                        .and_then(|handle| handle.native_file.as_ref())
                        .and_then(|file| file.metadata().ok())
                    {
                        self.refresh_native_node_from_metadata(&key, &metadata);
                    }
                    reply.written(count as u32);
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        let expected = self.handle_object(ino, _fh);
        match self.queue_write(key, offset as u64, data, expected) {
            Ok(()) => reply.written(data.len() as u32),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn flush(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        _lock_owner: u64,
        reply: ReplyEmpty,
    ) {
        let Some(key) = self.handle_key(ino, fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self.is_native_key(&key) {
            match self
                .handles
                .get(&fh)
                .and_then(|handle| handle.native_file.as_ref())
            {
                Some(file) => match file.sync_data() {
                    Ok(()) => reply.ok(),
                    Err(error) => reply.error(errno_of(&error)),
                },
                None => reply.ok(),
            }
            return;
        }
        match self.flush_dirty(&key) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let key = self
            .handles
            .remove(&fh)
            .map(|handle| handle.key)
            .or_else(|| self.node(ino).map(|node| node.key.clone()));
        let Some(key) = key else {
            reply.ok();
            return;
        };
        if self.is_native_key(&key) {
            // Removing the handle above closed the host file; refresh
            // the projected size/mtime from what is actually on disk.
            self.update_native_node(&key);
            reply.ok();
            return;
        }
        let result = self.flush_dirty(&key).and_then(|_| {
            if is_orphan_key(&key) && !self.has_open_handles(&key) {
                self.detached.remove(&key);
                // Orphan keys are per-mount counters, so the same key can
                // be another mount's live orphan: only delete the object
                // this mount actually detached.
                let object = self.object_for_key(&key);
                let expectations: Vec<_> = object
                    .map(|object| vec![self.expectation(&key, object)])
                    .unwrap_or_default();
                self.volume
                    .delete_batch_object_qualified(
                        &self.worldline,
                        &[key],
                        Default::default(),
                        &expectations,
                    )
                    .map(|_| ())
            } else {
                Ok(())
            }
        });
        match result {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, fh: u64, _datasync: bool, reply: ReplyEmpty) {
        let Some(key) = self.handle_key(ino, fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self.is_native_key(&key) {
            match self
                .handles
                .get(&fh)
                .and_then(|handle| handle.native_file.as_ref())
            {
                Some(file) => {
                    let result = if _datasync {
                        file.sync_data()
                    } else {
                        file.sync_all()
                    };
                    match result {
                        Ok(()) => reply.ok(),
                        Err(error) => reply.error(errno_of(&error)),
                    }
                }
                None => reply.ok(),
            }
            return;
        }
        match self.flush_dirty(&key) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        // Capacity is the host filesystem holding the volume (slabs and
        // journal live there), so report its statvfs verbatim; fall back
        // to file-count-only zeros if the host probe fails. Inside a
        // native cache subtree the relevant capacity is the cache
        // root's filesystem instead.
        let root = if self
            .node(_ino)
            .is_some_and(|node| self.is_native_key(&node.key))
        {
            self.native_caches
                .as_ref()
                .map(|root| root.branch_root().to_path_buf())
                .unwrap_or_else(|| self.volume.root().to_path_buf())
        } else {
            self.volume.root().to_path_buf()
        };
        let c_path = std::ffi::CString::new(root.as_os_str().as_bytes()).ok();
        let mut host: libc::statvfs = unsafe { std::mem::zeroed() };
        let probed = c_path
            .as_ref()
            .is_some_and(|path| unsafe { libc::statvfs(path.as_ptr(), &mut host) } == 0);
        if probed {
            reply.statfs(
                host.f_blocks,
                host.f_bfree,
                host.f_bavail,
                host.f_files,
                host.f_ffree,
                host.f_bsize as u32,
                255,
                host.f_frsize as u32,
            );
        } else {
            let files = self
                .volume
                .stats(&self.worldline)
                .map(|stats| stats.files_in_worldline as u64)
                .unwrap_or(0);
            reply.statfs(0, 0, 0, files, 0, 4096, 255, 4096);
        }
    }

    fn fsyncdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        // Most namespace mutations are journaled synchronously before
        // their replies; CREATE/O_TRUNC are staged instead and merge
        // into the first writeback flush. A directory sync drains both
        // pending writeback and staged namespace state beneath it (all
        // of it for the root), so fsync(dir) still makes a creation
        // beneath it durable.
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        if self.is_native_key(&node.key) {
            let key = node.key.clone();
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::File::open(&path).and_then(|dir| dir.sync_all()) {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        let result = if node.key.is_empty() {
            self.flush_all_dirty()
        } else {
            self.flush_dirty_prefix(&node.key.clone())
        };
        match result {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some(key) = self.child_key(parent, name) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        let existing_kind = self.child(parent, name).map(|(_, node)| node.kind);
        if existing_kind == Some(NodeKind::Directory) {
            reply.error(libc::EISDIR);
            return;
        }
        let exists = existing_kind.is_some();
        if self.is_native_key(&key) {
            if !self.writable {
                reply.error(libc::EROFS);
                return;
            }
            if exists && flags & libc::O_EXCL != 0 {
                reply.error(libc::EEXIST);
                return;
            }
            if let Err(error) = self.ensure_native_parent(&key) {
                reply.error(crate_errno(&error));
                return;
            }
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            match open_native_file(&path, flags, true, flags & libc::O_EXCL != 0) {
                Ok(file) => {
                    if !exists {
                        let _ = file.set_permissions(std::fs::Permissions::from_mode(
                            (mode & !umask) & 0o7777,
                        ));
                    }
                    self.insert_native_node(&key, None);
                    let Some((ino, node)) = self.child(parent, name) else {
                        reply.error(libc::EIO);
                        return;
                    };
                    let attr = self.attr(ino, node);
                    let node_key = node.key.clone();
                    let fh = self.allocate_handle(node_key, flags, Some(file));
                    reply.created(&TTL, &attr, 0, fh, 0);
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        // CREATE and CREATE|O_TRUNC stage their namespace mutation in
        // the dirty map instead of committing an empty file / truncate
        // before replying (see `PendingNamespace`): the first
        // writeback flush makes it durable together with the data, and
        // a flush/fsync/release with no intervening write commits it
        // alone, exactly as durable as before but no sooner. Existing
        // files without O_TRUNC keep today's refresh (which now
        // flushes any staged namespace state before rebuilding).
        let indexed = if !exists {
            if !self.writable {
                reply.error(libc::EROFS);
                return;
            }
            let mut attrs = BTreeMap::new();
            attrs.insert(
                POSIX_MODE_ATTR.to_string(),
                format!("{:o}", (mode & !umask) & 0o7777),
            );
            self.insert_owner_attrs(&mut attrs, req, parent);
            for (k, v) in Self::current_time_attrs() {
                attrs.insert(k, v);
            }
            if self.volume.allows_native_caches(&self.worldline) {
                self.stage_pending_create(parent, &key, &attrs)
            } else {
                // Admission-limited branches commit synchronously: their
                // contract is that policy failures (quota, rate) surface
                // at the operation that causes them, errno intact.
                let mut write = WriteFile::new(&key, Vec::new());
                write.attrs = attrs;
                if let Err(error) = self.volume.put_batch(&self.worldline, vec![write]) {
                    reply.error(crate_errno(&error));
                    return;
                }
                self.index_created_file(parent, &key)
            }
        } else if flags & libc::O_TRUNC != 0 {
            if !self.writable {
                reply.error(libc::EROFS);
                return;
            }
            let committed_synchronously = if self.volume.allows_native_caches(&self.worldline) {
                if !self.staged_truncate_clean(&key) {
                    if let Err(error) = self.flush_object_dirty(&key) {
                        reply.error(crate_errno(&error));
                        return;
                    }
                }
                self.stage_pending_truncate(&key);
                false
            } else {
                // Admission-limited branches truncate synchronously (see
                // the create path above).
                if let Err(error) = self.flush_object_dirty(&key) {
                    reply.error(crate_errno(&error));
                    return;
                }
                // The flush materializes a staged create at this path and
                // adopts its object; resolve the identity afterwards so the
                // truncate binds the object it actually truncates.
                if let Err(error) = self.volume.truncate_file_object_qualified(
                    &self.worldline,
                    &key,
                    0,
                    Default::default(),
                    self.object_for_key(&key),
                ) {
                    reply.error(crate_errno(&error));
                    return;
                }
                true
            };
            // Archival timestamps: a truncate bumps mtime/ctime. The
            // in-memory nodes update in every mode so the change is
            // visible through this mount immediately — matching the
            // deferred cross-mount visibility of the staged truncate
            // itself. The volume-side write happens only when the
            // truncate committed synchronously (admission-limited
            // branches); for a staged truncate the attrs are best-effort
            // in memory, exactly as durable as the truncation they
            // describe.
            let now = encode_posix_time(SystemTime::now());
            let mut changes = BTreeMap::new();
            changes.insert(POSIX_MTIME_ATTR.to_string(), Some(now.clone()));
            changes.insert(POSIX_CTIME_ATTR.to_string(), Some(now));
            if committed_synchronously {
                let _ = self.volume.update_file_attrs_object_qualified(
                    &self.worldline,
                    &key,
                    changes.clone(),
                    self.object_for_key(&key),
                );
            }
            self.update_object_attrs(&key, &changes);
            if committed_synchronously {
                self.refresh()
            } else {
                Ok(())
            }
        } else {
            self.refresh()
        };
        if indexed.is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((ino, node)) = self.child(parent, name) else {
            reply.error(libc::EIO);
            return;
        };
        let attr = self.attr(ino, node);
        let key = node.key.clone();
        let fh = self.allocate_handle(key.clone(), flags, None);
        reply.created(&TTL, &attr, 0, fh, 0);
    }

    fn mknod(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        reply: ReplyEntry,
    ) {
        // Regular files and FIFOs are representable as real native nodes.
        // Socket/block/char are projected as volume metadata only (no host
        // device/socket creation) so archival metadata can round-trip.
        let file_type = mode & libc::S_IFMT;
        let is_fifo = file_type == libc::S_IFIFO;
        let is_reg = file_type == libc::S_IFREG;
        let is_socket = file_type == libc::S_IFSOCK;
        let is_blk = file_type == libc::S_IFBLK;
        let is_chr = file_type == libc::S_IFCHR;
        if !(is_reg || is_fifo || is_socket || is_blk || is_chr) {
            reply.error(libc::EPERM);
            return;
        }
        if self.ensure_dir_materialized(parent).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if self.child(parent, name).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(key) = self.child_key(parent, name) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        if self.is_native_key(&key) {
            if !self.writable {
                reply.error(libc::EROFS);
                return;
            }
            if is_socket || is_blk || is_chr {
                // Do not create real host device/socket nodes.
                reply.error(libc::EPERM);
                return;
            }
            if let Err(error) = self.ensure_native_parent(&key) {
                reply.error(crate_errno(&error));
                return;
            }
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            let effective_mode = (mode & !umask) & 0o7777;
            let created = if is_fifo {
                match c_path(&path) {
                    Some(c_path) => {
                        let result = unsafe { libc::mkfifo(c_path.as_ptr(), effective_mode) };
                        if result == 0 {
                            Ok(())
                        } else {
                            Err(std::io::Error::last_os_error())
                        }
                    }
                    None => Err(std::io::Error::from_raw_os_error(libc::EINVAL)),
                }
            } else {
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .and_then(|file| {
                        file.set_permissions(std::fs::Permissions::from_mode(effective_mode))
                    })
            };
            if let Err(error) = created {
                reply.error(errno_of(&error));
                return;
            }
            self.insert_native_node(&key, None);
            let Some((ino, node)) = self.child(parent, name) else {
                reply.error(libc::EIO);
                return;
            };
            reply.entry(&TTL, &self.attr(ino, node), 0);
            return;
        }
        let mut write = WriteFile::new(key, Vec::new());
        if is_fifo {
            write
                .attrs
                .insert(POSIX_DIR_ATTR.to_string(), "fifo".to_string());
        } else if is_socket {
            write
                .attrs
                .insert(POSIX_DIR_ATTR.to_string(), "socket".to_string());
        } else if is_blk {
            write
                .attrs
                .insert(POSIX_DIR_ATTR.to_string(), "block".to_string());
            write
                .attrs
                .insert(POSIX_RDEV_ATTR.to_string(), rdev.to_string());
        } else if is_chr {
            write
                .attrs
                .insert(POSIX_DIR_ATTR.to_string(), "char".to_string());
            write
                .attrs
                .insert(POSIX_RDEV_ATTR.to_string(), rdev.to_string());
        }
        write.attrs.insert(
            POSIX_MODE_ATTR.to_string(),
            format!("{:o}", (mode & !umask) & 0o7777),
        );
        self.insert_owner_attrs(&mut write.attrs, req, parent);
        for (k, v) in Self::current_time_attrs() {
            write.attrs.insert(k, v);
        }
        if let Err(error) = self.volume.put_batch(&self.worldline, vec![write]) {
            reply.error(match error {
                crate::Error::ReadOnly => libc::EROFS,
                _ => libc::EIO,
            });
            return;
        }
        if self.refresh().is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some((ino, node)) = self.child(parent, name) else {
            reply.error(libc::EIO);
            return;
        };
        reply.entry(&TTL, &self.attr(ino, node), 0);
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        if !self.handle_readable(_fh) {
            reply.error(libc::EBADF);
            return;
        }
        let Some(key) = self.handle_key(ino, _fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self
            .node(ino)
            .is_some_and(|node| node.kind != NodeKind::File)
        {
            reply.error(libc::EISDIR);
            return;
        }
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        if self.is_native_key(&key) {
            if size == 0 {
                reply.data(&[]);
                return;
            }
            let mut buffer = vec![0u8; size as usize];
            let read = match self
                .handles
                .get(&_fh)
                .and_then(|handle| handle.native_file.as_ref())
            {
                Some(file) => file.read_at(&mut buffer, offset as u64),
                None => match self.cache_path(&key) {
                    Some(path) => std::fs::File::open(&path)
                        .and_then(|file| file.read_at(&mut buffer, offset as u64)),
                    None => Err(std::io::Error::from_raw_os_error(libc::ENOENT)),
                },
            };
            match read {
                Ok(0) => reply.data(&[]),
                Ok(count) => {
                    buffer.truncate(count);
                    reply.data(&buffer);
                }
                Err(error) => reply.error(errno_of(&error)),
            }
            return;
        }
        let offset = offset as u64;
        if size == 0 {
            reply.data(&[]);
            return;
        }
        // The handle may point at a detached orphan or a sibling hard link.
        // Use the inode index only when the path still matches exactly.
        let committed_size = self
            .node(ino)
            .filter(|node| node.key == key)
            .map(|node| node.size)
            .unwrap_or_else(|| self.committed_file_size(&key));
        let logical_size = self.logical_size(&key, committed_size);
        if offset >= logical_size {
            reply.data(&[]);
            return;
        }
        let len = (size as u64).min(logical_size - offset);
        match self.read_with_dirty(&key, offset, len, committed_size) {
            Ok(bytes) => reply.data(&bytes),
            Err(error) => reply.error(crate_errno(&error)),
        }
    }

    fn setxattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        position: u32,
        reply: ReplyEmpty,
    ) {
        if position != 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let Some(storage_key) = xattr_storage_key(name) else {
            reply.error(libc::ENOTSUP);
            return;
        };
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        let key = node.key.clone();
        let node_kind = node.kind;
        let xattr_exists = xattr_attr_get(&node.attrs, &storage_key).is_some();
        let legacy_xattr_exists = legacy_xattr_storage_key(&storage_key)
            .is_some_and(|legacy_key| node.attrs.contains_key(&legacy_key));
        if node_kind == NodeKind::Directory && !self.is_native_key(&key) && !key.is_empty() {
            if let Err(error) = self.ensure_implicit_directory(ino) {
                reply.error(errno_of(&error));
                return;
            }
        }
        if self.is_native_key(&key) {
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            let (Some(c_path), Some(c_name)) = (c_path(&path), CString::new(name.as_bytes()).ok())
            else {
                reply.error(libc::EINVAL);
                return;
            };
            let result = unsafe {
                libc::setxattr(
                    c_path.as_ptr(),
                    c_name.as_ptr(),
                    value.as_ptr() as *const libc::c_void,
                    value.len(),
                    flags,
                )
            };
            if result == 0 {
                reply.ok();
            } else {
                reply.error(
                    std::io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                );
            }
            return;
        }
        let exists = xattr_exists;
        if flags & libc::XATTR_CREATE != 0 && exists {
            reply.error(libc::EEXIST);
            return;
        }
        if flags & libc::XATTR_REPLACE != 0 && !exists {
            reply.error(libc::ENODATA);
            return;
        }
        let encoded = hex_encode(value);
        let mut changes = BTreeMap::new();
        changes.insert(storage_key.clone(), Some(encoded.clone()));
        if legacy_xattr_exists {
            if let Some(legacy_key) = legacy_xattr_storage_key(&storage_key) {
                changes.insert(legacy_key, None);
            }
        }
        // Materialize a pending create before re-attributing it in the
        // volume (see `flush_pending_for`).
        if let Err(error) = self.flush_pending_for(&key) {
            reply.error(crate_errno(&error));
            return;
        }
        // Resolved after the materializing flush: a staged create's
        // object only exists once the flush commit adopts it.
        let object = self.object_for_key(&key);
        if let Err(error) = self.volume.update_file_attrs_object_qualified(
            &self.worldline,
            &key,
            changes.clone(),
            object,
        ) {
            reply.error(crate_errno(&error));
            return;
        }
        self.update_object_attrs(&key, &changes);
        reply.ok();
    }

    fn getxattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        name: &OsStr,
        size: u32,
        reply: ReplyXattr,
    ) {
        let Some(storage_key) = xattr_storage_key(name) else {
            reply.error(libc::ENOTSUP);
            return;
        };
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self.is_native_key(&node.key) {
            let key = node.key.clone();
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            let (Some(c_path_v), Some(c_name)) =
                (c_path(&path), CString::new(name.as_bytes()).ok())
            else {
                reply.error(libc::EINVAL);
                return;
            };
            let needed = unsafe {
                libc::getxattr(c_path_v.as_ptr(), c_name.as_ptr(), std::ptr::null_mut(), 0)
            };
            if needed < 0 {
                reply.error(
                    std::io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                );
                return;
            }
            if size == 0 {
                reply.size(needed as u32);
                return;
            }
            if size as usize >= needed as usize {
                let mut value = vec![0u8; needed as usize];
                let read = unsafe {
                    libc::getxattr(
                        c_path_v.as_ptr(),
                        c_name.as_ptr(),
                        value.as_mut_ptr() as *mut libc::c_void,
                        value.len(),
                    )
                };
                if read < 0 {
                    reply.error(
                        std::io::Error::last_os_error()
                            .raw_os_error()
                            .unwrap_or(libc::EIO),
                    );
                } else {
                    value.truncate(read as usize);
                    reply.data(&value);
                }
            } else {
                reply.error(libc::ERANGE);
            }
            return;
        }
        let Some(encoded) = xattr_attr_get(&node.attrs, &storage_key) else {
            reply.error(libc::ENODATA);
            return;
        };
        let Some(value) = hex_decode(encoded) else {
            reply.error(libc::EIO);
            return;
        };
        if size == 0 {
            reply.size(value.len() as u32);
        } else if size as usize >= value.len() {
            reply.data(&value);
        } else {
            reply.error(libc::ERANGE);
        }
    }

    fn listxattr(&mut self, _req: &Request<'_>, ino: u64, size: u32, reply: ReplyXattr) {
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self.is_native_key(&node.key) {
            let key = node.key.clone();
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            let Some(c_path_v) = c_path(&path) else {
                reply.error(libc::EINVAL);
                return;
            };
            let needed = unsafe { libc::listxattr(c_path_v.as_ptr(), std::ptr::null_mut(), 0) };
            if needed < 0 {
                reply.error(
                    std::io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                );
                return;
            }
            if size == 0 {
                reply.size(needed as u32);
                return;
            }
            if size as usize >= needed as usize {
                let mut names = vec![0u8; needed as usize];
                let read = unsafe {
                    libc::listxattr(
                        c_path_v.as_ptr(),
                        names.as_mut_ptr() as *mut libc::c_char,
                        names.len(),
                    )
                };
                if read < 0 {
                    reply.error(
                        std::io::Error::last_os_error()
                            .raw_os_error()
                            .unwrap_or(libc::EIO),
                    );
                } else {
                    names.truncate(read as usize);
                    reply.data(&names);
                }
            } else {
                reply.error(libc::ERANGE);
            }
            return;
        }
        let mut names = Vec::new();
        for name in projected_xattr_names(&node.attrs) {
            names.extend_from_slice(name.as_bytes());
            names.push(0);
        }
        if size == 0 {
            reply.size(names.len() as u32);
        } else if size as usize >= names.len() {
            reply.data(&names);
        } else {
            reply.error(libc::ERANGE);
        }
    }

    fn removexattr(&mut self, _req: &Request<'_>, ino: u64, name: &OsStr, reply: ReplyEmpty) {
        let Some(storage_key) = xattr_storage_key(name) else {
            reply.error(libc::ENOTSUP);
            return;
        };
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if self.is_native_key(&node.key) {
            let key = node.key.clone();
            let Some(path) = self.cache_path(&key) else {
                reply.error(libc::ENOENT);
                return;
            };
            let (Some(c_path_v), Some(c_name)) =
                (c_path(&path), CString::new(name.as_bytes()).ok())
            else {
                reply.error(libc::EINVAL);
                return;
            };
            let result = unsafe { libc::removexattr(c_path_v.as_ptr(), c_name.as_ptr()) };
            if result == 0 {
                reply.ok();
            } else {
                reply.error(
                    std::io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                );
            }
            return;
        }
        let key = node.key.clone();
        if node.kind == NodeKind::Directory && !key.is_empty() {
            if let Err(error) = self.ensure_implicit_directory(ino) {
                reply.error(errno_of(&error));
                return;
            }
        }
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if xattr_attr_get(&node.attrs, &storage_key).is_none() {
            reply.error(libc::ENODATA);
            return;
        }
        let mut changes = BTreeMap::new();
        changes.insert(storage_key.clone(), None);
        if let Some(legacy_key) = legacy_xattr_storage_key(&storage_key) {
            if node.attrs.contains_key(&legacy_key) {
                changes.insert(legacy_key, None);
            }
        }
        if let Err(error) = self.flush_pending_for(&key) {
            reply.error(crate_errno(&error));
            return;
        }
        // Resolved after the materializing flush: a staged create's
        // object only exists once the flush commit adopts it.
        let object = self.object_for_key(&key);
        if let Err(error) = self.volume.update_file_attrs_object_qualified(
            &self.worldline,
            &key,
            changes.clone(),
            object,
        ) {
            reply.error(crate_errno(&error));
            return;
        }
        self.update_object_attrs(&key, &changes);
        reply.ok();
    }

    fn copy_file_range(
        &mut self,
        _req: &Request<'_>,
        ino_in: u64,
        fh_in: u64,
        offset_in: i64,
        ino_out: u64,
        fh_out: u64,
        offset_out: i64,
        len: u64,
        flags: u32,
        reply: ReplyWrite,
    ) {
        // File-position form (negative offsets) and nonzero flags fall
        // back to the kernel's generic read/write copy via ENOSYS.
        if offset_in < 0 || offset_out < 0 || flags != 0 {
            reply.error(libc::ENOSYS);
            return;
        }
        let (Some(src_key), Some(dst_key)) = (
            self.handle_key(ino_in, fh_in),
            self.handle_key(ino_out, fh_out),
        ) else {
            reply.error(libc::ENOENT);
            return;
        };
        let kinds_ok = [ino_in, ino_out].iter().all(|ino| {
            self.node(*ino)
                .is_some_and(|node| node.kind == NodeKind::File)
        });
        if !kinds_ok {
            reply.error(libc::EINVAL);
            return;
        }
        if self.is_native_key(&src_key) || self.is_native_key(&dst_key) {
            match self.copy_range_mixed(
                &src_key,
                &dst_key,
                offset_in as u64,
                offset_out as u64,
                len,
                ino_in,
                fh_in,
                ino_out,
                fh_out,
            ) {
                Ok(copied) => reply.written(copied as u32),
                Err(error) => reply.error(error),
            }
            return;
        }
        if let Err(error) = self.flush_dirty(&src_key) {
            reply.error(crate_errno(&error));
            return;
        }
        if let Err(error) = self.flush_dirty(&dst_key) {
            reply.error(crate_errno(&error));
            return;
        }
        // A destination opened on a staged create only binds its object
        // when the flush above commits the create; re-resolve so the clone
        // and byte-copy paths compare-and-swap against it.
        let dst_object = self.handle_object(ino_out, fh_out);
        let src_committed = self.committed_file_size(&src_key);
        let dst_committed = self.committed_file_size(&dst_key);
        let offset_in = offset_in as u64;
        let offset_out = offset_out as u64;
        // The dominant kernel use is a full-file copy into a newly-created
        // empty destination. That case can clone immutable chunk references
        // in one namespace transaction instead of copying bytes through this
        // process and re-chunking them. Partial/overlapping copies still use
        // the correct byte-copy fallback below.
        if offset_in == 0
            && offset_out == 0
            && dst_committed == 0
            && len >= src_committed
            && src_key != dst_key
        {
            let mut expectations = Vec::new();
            if let Some(object) = self.handle_object(ino_in, fh_in) {
                expectations.push(self.expectation(&src_key, object));
            }
            if let Some(object) = dst_object {
                expectations.push(self.expectation(&dst_key, object));
            }
            match self.volume.clone_file_content_object_qualified(
                &self.worldline,
                &src_key,
                &dst_key,
                crate::Durability::DataAndJournal,
                &expectations,
            ) {
                Ok(_) => {
                    if self.refresh().is_err() {
                        reply.error(libc::EIO);
                        return;
                    }
                    reply.written(src_committed as u32);
                    return;
                }
                Err(error) => {
                    reply.error(crate_errno(&error));
                    return;
                }
            }
        }
        // Byte copies pin the source object for the whole loop: the
        // up-front comparison rejects a handle whose path was already
        // replaced, and every chunk read below is object-qualified so a
        // mid-copy replacement aborts ESTALE instead of silently copying
        // the replacement's bytes through the still-open handle.
        let src_bound = self.handle_object(ino_in, fh_in);
        if let Some(bound) = src_bound {
            if self.object_for_key(&src_key) != Some(bound) {
                reply.error(libc::ESTALE);
                return;
            }
        }
        let mut copied: u64 = 0;
        while copied < len {
            let logical = self.logical_size(&src_key, src_committed);
            let avail = logical.saturating_sub(offset_in + copied);
            if avail == 0 {
                break;
            }
            let want = (len - copied).min(1024 * 1024).min(avail);
            let data = match match src_bound {
                Some(bound) => self.read_with_dirty_qualified(
                    &src_key,
                    offset_in + copied,
                    want,
                    src_committed,
                    bound,
                ),
                None => self.read_with_dirty(&src_key, offset_in + copied, want, src_committed),
            } {
                Ok(data) => data,
                Err(error) => {
                    // POSIX partial-progress semantics: chunks already
                    // staged to the destination are a copied prefix the
                    // caller is entitled to hear about — reporting the
                    // count matches what a mid-copy failure means on a
                    // real copy_file_range. Only a zero-progress failure
                    // is an error, and it keeps the read's errno (ESTALE
                    // for a mid-copy source replacement, not EIO).
                    if copied > 0 {
                        reply.written(copied as u32);
                    } else {
                        reply.error(crate_errno(&error));
                    }
                    return;
                }
            };
            if data.is_empty() {
                break;
            }
            if let Err(error) =
                self.queue_write(dst_key.clone(), offset_out + copied, &data, dst_object)
            {
                if copied > 0 {
                    reply.written(copied as u32);
                } else {
                    reply.error(crate_errno(&error));
                }
                return;
            }
            copied += data.len() as u64;
        }
        reply.written(copied as u32);
    }

    fn lseek(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        whence: i32,
        reply: ReplyLseek,
    ) {
        let Some(key) = self.handle_key(ino, fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        let size = self.file_size_for_key(&key, fh) as i64;
        let next = match whence {
            libc::SEEK_SET => offset,
            libc::SEEK_END => size.saturating_add(offset),
            // In the FUSE protocol the kernel has already resolved SEEK_CUR
            // against the file description position before invoking lseek.
            libc::SEEK_CUR => offset,
            libc::SEEK_DATA if offset >= size => {
                reply.error(libc::ENXIO);
                return;
            }
            libc::SEEK_DATA => offset,
            libc::SEEK_HOLE => size,
            _ => {
                reply.error(libc::EINVAL);
                return;
            }
        };
        if next < 0 {
            reply.error(libc::EINVAL);
        } else {
            reply.offset(next);
        }
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        // The name snapshot below is the readdir contract for this
        // handle: materialize first so it is complete, never partial.
        if self.ensure_dir_materialized(ino).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        // Directory cookies must survive deletion of earlier entries during
        // recursive cleanup. Resolve current inodes, not stale node indices.
        let names = node.children.keys().cloned().collect();
        let fh = self.next_fh;
        self.next_fh += 1;
        self.directories.insert(fh, names);
        reply.opened(fh, 0);
    }

    fn releasedir(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        reply: ReplyEmpty,
    ) {
        self.directories.remove(&fh);
        reply.ok();
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        let parent = if ino == ROOT_INO {
            ROOT_INO
        } else {
            node.parent
        };
        let Some(names) = self.directories.get(&_fh) else {
            reply.error(libc::EBADF);
            return;
        };
        for (index, entry_ino, name, child) in self.dir_entries(node, parent, names, offset) {
            let kind = match child.kind {
                NodeKind::Directory => FileType::Directory,
                NodeKind::File => FileType::RegularFile,
                NodeKind::Symlink => FileType::Symlink,
                NodeKind::Fifo => FileType::NamedPipe,
                NodeKind::Socket => FileType::Socket,
                NodeKind::BlockDevice => FileType::BlockDevice,
                NodeKind::CharDevice => FileType::CharDevice,
            };
            if reply.add(entry_ino, (index + 1) as i64, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn readdirplus(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        let parent = if ino == ROOT_INO {
            ROOT_INO
        } else {
            node.parent
        };
        let Some(names) = self.directories.get(&_fh) else {
            reply.error(libc::EBADF);
            return;
        };
        for (index, entry_ino, name, child) in self.dir_entries(node, parent, names, offset) {
            let attr = self.attr(entry_ino, child);
            if reply.add(entry_ino, (index + 1) as i64, name, &TTL, &attr, 0) {
                break;
            }
        }
        reply.ok();
    }
}

impl AgentFuse {
    fn dir_entries<'a>(
        &'a self,
        node: &'a FuseNode,
        parent: u64,
        names: &'a [String],
        offset: i64,
    ) -> impl Iterator<Item = (usize, u64, &'a str, &'a FuseNode)> {
        (offset as usize..names.len() + 2).filter_map(move |i| {
            let (name, child) = match i {
                0 => (".", node),
                1 => ("..", self.node(parent)?),
                _ => {
                    let name = names[i - 2].as_str();
                    (name, &self.nodes[*node.children.get(name)?])
                }
            };
            Some((i, child.ino, name, child))
        })
    }

    // A new leaf cannot change sibling mappings. Avoid rebuilding every
    // inode for each compiler output; ambiguous projections still refresh.
    fn index_created_file(&mut self, parent: u64, key: &str) -> Result<()> {
        if self.omitted_conflicts != 0 || is_orphan_key(key) {
            return self.refresh();
        }
        // Direct insertion is only safe into a materialized parent;
        // conflicts in still-unmaterialized directories cannot alias
        // this name (the parent's immediate children are complete).
        self.ensure_dir_materialized(parent)?;
        let Some(&dir) = self.ino_index.get(&parent) else {
            return self.refresh();
        };
        let file = self.volume.stat(&self.worldline, key)?;
        if file.path != key {
            return self.refresh();
        }
        let ino = self.inodes.inode_for(key, file.object);
        if self.ino_index.contains_key(&ino) {
            return self.refresh();
        }
        let index = self.nodes.len();
        let name = key.rsplit('/').next().unwrap_or(key);
        self.nodes[dir].children.insert(name.to_owned(), index);
        self.ino_index.insert(ino, index);
        self.nodes.push(FuseNode::file(
            ino,
            parent,
            file.object,
            file.size,
            file.modified_tx,
            file.path,
            file.attrs,
        ));
        self.index_pushed_node(index);
        Ok(())
    }
}

/// Mount a blocking read-only POSIX projection. This call owns the FUSE session
/// until the filesystem is unmounted or the process exits. After a crash,
/// a disconnected mount can remain until explicitly unmounted.
pub fn mount_readonly(
    volume: std::sync::Arc<Volume>,
    worldline: impl Into<String>,
    mountpoint: &Path,
) -> Result<()> {
    let fs = AgentFuse::snapshot(volume, worldline)?;
    fuser::mount2(
        fs,
        mountpoint,
        &[
            MountOption::RO,
            MountOption::DefaultPermissions,
            MountOption::FSName("banyan".to_string()),
            // No AutoUnmount: it implicitly requests allow_other in
            // fuser, which stock Linux fuse.conf refuses for non-root
            // users. Keep mounts usable on stock Linux.
        ],
    )?;
    Ok(())
}

/// Mount a blocking writable POSIX projection. File data uses bounded writeback
/// caching and is committed through atomic journaled copy-on-write transactions
/// at flush, fsync, release, or memory-pressure boundaries. Namespace mutations
/// are committed synchronously before success is returned, with one exception:
/// on branches without admission limits, CREATE and `open(O_TRUNC)` stage their
/// mutation in the writeback queue and merge it into the first
/// flush/fsync/release commit for the file, so a create/truncate followed by a
/// write and fsync costs one durable commit. Until that flush the staged
/// creation/truncation is visible only through this mount; other mounts of the
/// branch observe it at the flush. Admission-limited branches always commit
/// synchronously: quota and rate-limit failures surface at the operation that
/// causes them.
pub fn mount_writable(
    volume: std::sync::Arc<Volume>,
    worldline: impl Into<String>,
    mountpoint: &Path,
) -> Result<()> {
    let fs = AgentFuse::writable_snapshot(volume, worldline)?;
    fuser::mount2(
        fs,
        mountpoint,
        &[
            MountOption::DefaultPermissions,
            MountOption::FSName("banyan".to_string()),
            // No AutoUnmount: it implicitly requests allow_other in
            // fuser, which stock Linux fuse.conf refuses for non-root
            // users. Keep mounts usable on stock Linux.
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::AgentFuse;
    use crate::{FileInfo, Volume};
    use std::collections::BTreeMap;
    use std::time::{Duration, UNIX_EPOCH};

    fn info(path: &str) -> FileInfo {
        FileInfo {
            path: path.trim_matches('/').to_string(),
            object: path.len() as u64,
            size: 1,
            chunk_count: 1,
            attrs: BTreeMap::new(),
            provenance: Vec::new(),
            created_tx: 1,
            modified_tx: 1,
        }
    }

    #[test]
    fn shared_attrs_detach_on_mutation() {
        let mut files = [info("a"), info("bb"), info("ccc")];
        for file in &mut files[..2] {
            file.attrs.insert("mode".into(), "644".into());
        }
        let (mut nodes, _, _) =
            super::build_nodes(&files, &mut super::InodeAllocator::new(), false);
        assert!(super::Arc::ptr_eq(&nodes[1].attrs, &nodes[2].attrs));
        super::Arc::make_mut(&mut nodes[1].attrs).clear();
        assert_eq!(nodes[2].attrs["mode"], "644");
        assert!(nodes[3].attrs.is_empty());
    }

    #[test]
    fn posix_projection_builds_nested_directories() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let files = vec![info("src/main.rs"), info("src/lib.rs"), info("README.md")];
        let fs = AgentFuse::from_files(std::sync::Arc::new(volume), "main".into(), &files);
        let root = &fs.nodes[0];
        let src = *root.children.get("src").unwrap();
        let src_node = &fs.nodes[src as usize];
        assert!(src_node.children.contains_key("main.rs"));
        assert!(src_node.children.contains_key("lib.rs"));
        assert!(root.children.contains_key("README.md"));
    }

    #[test]
    fn failed_operation_rollback_prevents_inode_alias() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let files = vec![info("src/x"), info("dst/y")];
        let mut fs = AgentFuse::from_files(std::sync::Arc::new(volume), "main".into(), &files);
        let dst_ino = *fs
            .ino_index
            .keys()
            .find(|ino| {
                fs.nodes
                    .iter()
                    .any(|node| node.ino == **ino && node.key == "dst")
            })
            .unwrap();
        let src_ino = *fs
            .ino_index
            .keys()
            .find(|ino| {
                fs.nodes
                    .iter()
                    .any(|node| node.ino == **ino && node.key == "src")
            })
            .unwrap();
        assert_ne!(src_ino, dst_ino);
        // What the failed-rename path used to leave behind: an override for
        // the untouched target, applied by the next refresh.
        let mut recorded = Vec::new();
        fs.record_inode_override("dst".to_string(), src_ino, &mut recorded);
        fs.rollback_inode_overrides(&recorded);
        fs.apply_inode_overrides();
        let dst = fs.nodes.iter().find(|node| node.key == "dst").unwrap();
        assert_eq!(dst.ino, dst_ino, "failed rename must not rebind dst inode");
        // And the source keeps its own inode: nothing was moved.
        let src = fs.nodes.iter().find(|node| node.key == "src").unwrap();
        assert_eq!(src.ino, src_ino);
    }

    /// The validate-then-mutate race, end-to-end through the writeback
    /// machinery: bytes staged for one object generation must never land
    /// on a replacement object created by a concurrent writer. Before
    /// object-qualified mutations the flush committed them blindly onto
    /// whatever the path currently named.
    #[test]
    fn writeback_rejects_flush_after_cross_writer_recreate() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        // One writable volume shared by the mount and the "concurrent
        // writer": object identity is a volume-level concern, so the race
        // replays faithfully through one shared handle.
        let shared = std::sync::Arc::new(Volume::open(&root).unwrap());
        shared.put("main", "victim", b"original".to_vec()).unwrap();
        let original_object = shared.stat("main", "victim").expect("stat").object;
        let mut fs = AgentFuse::writable_snapshot(shared.clone(), "main").unwrap();
        fs.materialize_all().unwrap();

        // Stage writeback bytes bound to the original object generation,
        // exactly as a write through an open handle binds them.
        fs.queue_write("victim".into(), 0, b"CORRUPT", Some(original_object))
            .unwrap();

        // A concurrent writer (another mount or external volume handle)
        // unlinks and recreates the path: a fresh object generation.
        shared
            .delete_batch("main", &["victim".to_string()])
            .unwrap();
        shared
            .put("main", "victim", b"replacement".to_vec())
            .unwrap();
        let replacement_object = shared.stat("main", "victim").expect("stat").object;
        assert_ne!(original_object, replacement_object);

        // The flush must reject, and the replacement object must be
        // byte-for-byte intact.
        let result = fs.flush_dirty("victim");
        assert!(
            result.is_err(),
            "flush of a swapped generation must reject, got {result:?}"
        );
        assert_eq!(
            shared.get("main", "victim").unwrap(),
            b"replacement",
            "staged bytes must never land on the replacement object"
        );
    }

    /// Same race through the immediate-commit path: writes on a restricted
    /// branch commit synchronously, still compare-and-swapped.
    #[test]
    fn immediate_write_rejects_after_cross_writer_recreate() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "victim", b"original".to_vec()).unwrap();
        let original_object = volume.stat("main", "victim").expect("stat").object;
        // The CAS contract itself, volume-level: the daemon-independent
        // guarantee every fuse path threads into.
        let result = volume.write_range_object_qualified(
            "main",
            "victim",
            0,
            b"X",
            Default::default(),
            original_object,
        );
        assert!(result.is_ok(), "matching generation must commit");
        volume
            .delete_batch("main", &["victim".to_string()])
            .unwrap();
        volume
            .put("main", "victim", b"replacement".to_vec())
            .unwrap();
        let result = volume.write_range_object_qualified(
            "main",
            "victim",
            0,
            b"X",
            Default::default(),
            original_object,
        );
        assert!(
            matches!(result, Err(crate::Error::StaleObject { .. })),
            "swapped generation must reject with StaleObject, got {result:?}"
        );
        assert_eq!(volume.get("main", "victim").unwrap(), b"replacement");
    }

    #[test]
    fn post_flush_resolution_binds_adopted_object() {
        // The capture-before-flush class: a staged create carries object 0,
        // so any expectation captured before the materializing flush is
        // absent. The flush adopts the committed object into the inode
        // table; resolving afterwards must yield it, and a mutation
        // qualified with it must reject after a cross-writer replace
        // instead of landing on the replacement.
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        fs.stage_pending_create(1, "victim", &create_attrs("640"))
            .unwrap();
        // Pre-materialization the resolution primitive sees nothing.
        assert_eq!(fs.object_for_key("victim"), None);
        fs.flush_pending_for("victim").unwrap();
        let adopted = fs
            .object_for_key("victim")
            .expect("flush must adopt the committed object into the table");
        assert_ne!(adopted, 0);
        // Qualified with the adopted identity, a mutation commits.
        let changes =
            BTreeMap::from([(super::POSIX_MODE_ATTR.to_string(), Some("600".to_string()))]);
        fs.volume
            .update_file_attrs_object_qualified("main", "victim", changes.clone(), Some(adopted))
            .expect("matching object must commit");
        // A cross-writer replace underneath: delete + recreate swaps the
        // object generation at the same path.
        fs.volume
            .delete_batch("main", &["victim".to_string()])
            .unwrap();
        fs.volume
            .put("main", "victim", b"replacement".to_vec())
            .unwrap();
        let result =
            fs.volume
                .update_file_attrs_object_qualified("main", "victim", changes, Some(adopted));
        assert!(
            matches!(result, Err(crate::Error::StaleObject { .. })),
            "the captured-then-swapped identity must reject, got {result:?}"
        );
        // The unqualified capture (None) — the pre-fix behavior — would have
        // committed onto the replacement instead; the fix is precisely that
        // the post-flush resolution above is Some.
    }

    #[test]
    fn crate_errno_preserves_compare_and_swap_rejection() {
        // Bespoke handler error matches have twice swallowed the CAS
        // rejection into EIO in review; the shared mapping must keep the
        // POSIX stale-handle errno so callers can distinguish a generation
        // swap from an IO failure.
        let stale = crate::Error::StaleObject {
            path: "victim".to_string(),
            expected: 7,
            actual: Some(9),
        };
        assert_eq!(super::crate_errno(&stale), libc::ESTALE);
        let missing = crate::Error::FileNotFound("main".to_string(), "victim".to_string());
        assert_eq!(super::crate_errno(&missing), libc::ENOENT);
    }

    #[test]
    fn dirty_writeback_flushes_ordered_overlapping_writes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "file", Vec::new()).unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        fs.materialize_all().unwrap();
        fs.queue_write("file".into(), 0, b"abcdef", None).unwrap();
        fs.queue_write("file".into(), 6, b"ghij", None).unwrap();
        fs.queue_write("file".into(), 1, b"XY", None).unwrap();
        assert_eq!(fs.read_with_dirty("file", 0, 10, 0).unwrap(), b"aXYdefghij");
        fs.flush_dirty("file").unwrap();
        let reader = Volume::open_read_only(&root).unwrap();
        assert_eq!(reader.get("main", "file").unwrap(), b"aXYdefghij");
    }

    fn create_attrs(mode: &str) -> BTreeMap<String, String> {
        BTreeMap::from([(super::POSIX_MODE_ATTR.to_string(), mode.to_string())])
    }

    #[test]
    fn pending_create_merges_into_first_flush() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        fs.stage_pending_create(1, "newfile", &create_attrs("640"))
            .unwrap();
        // Visible through this mount immediately, absent from the volume.
        assert!(fs.child(1, std::ffi::OsStr::new("newfile")).is_some());
        assert!(fs.volume.stat("main", "newfile").is_err());
        fs.queue_write("newfile".into(), 0, b"hello", None).unwrap();
        fs.queue_write("newfile".into(), 8, b"!", None).unwrap();
        assert_eq!(fs.logical_size("newfile", 0), 9);
        assert_eq!(
            fs.read_with_dirty("newfile", 0, 9, 0).unwrap(),
            b"hello\0\0\0!"
        );
        assert!(fs.volume.stat("main", "newfile").is_err());
        fs.flush_dirty("newfile").unwrap();
        assert!(!fs.has_pending_namespace("newfile"));
        let committed = fs.volume.stat("main", "newfile").unwrap();
        assert!(committed.object != 0);
        assert_eq!(committed.attrs[super::POSIX_MODE_ATTR], "640");
        assert_eq!(fs.volume.get("main", "newfile").unwrap(), b"hello\0\0\0!");
        // The projected node adopted the committed object id.
        let index = fs.node_index_for_key("newfile").unwrap();
        assert_eq!(fs.nodes[index].object, committed.object);
    }

    #[test]
    fn pending_create_without_write_commits_at_flush_and_refresh() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        fs.stage_pending_create(1, "empty", &create_attrs("600"))
            .unwrap();
        fs.flush_dirty("empty").unwrap();
        let committed = fs.volume.stat("main", "empty").unwrap();
        assert_eq!(committed.size, 0);
        assert_eq!(committed.attrs[super::POSIX_MODE_ATTR], "600");

        // A rebuild must not drop a staged create: refresh flushes it.
        fs.stage_pending_create(1, "empty2", &create_attrs("644"))
            .unwrap();
        fs.refresh().unwrap();
        assert!(fs.volume.stat("main", "empty2").is_ok());
        assert!(fs.child(1, std::ffi::OsStr::new("empty2")).is_some());
    }

    #[test]
    fn staged_truncate_clean_tracks_writes_and_pending_create() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "file", b"hello".to_vec()).unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        // No dirty state: clean (staging needs no pre-flush).
        assert!(fs.staged_truncate_clean("file"));
        // A staged truncate alone stays clean: a following open/setattr
        // truncate must not flush it early (kernel SETATTR(0) precedes
        // OPEN(O_TRUNC) for a single logical truncation).
        fs.stage_pending_truncate("file");
        assert!(fs.staged_truncate_clean("file"));
        // A queued write behind the truncate blocks the skip: it must
        // flush (ordered before the truncate) first.
        fs.queue_write("file".into(), 0, b"X", None).unwrap();
        assert!(!fs.staged_truncate_clean("file"));
        fs.flush_dirty("file").unwrap();
        assert!(fs.staged_truncate_clean("file"));
        // A pending create is never clean: its commit must land first.
        fs.stage_pending_create(1, "newfile", &create_attrs("644"))
            .unwrap();
        assert!(!fs.staged_truncate_clean("newfile"));
    }

    #[test]
    fn pending_truncate_merges_into_first_write() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "file", b"hello world".to_vec()).unwrap();
        let object = volume.stat("main", "file").unwrap().object;
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        // Mirrors open(O_TRUNC): prior dirty state flushes first.
        fs.flush_object_dirty("file").unwrap();
        fs.stage_pending_truncate("file");
        // This mount sees size 0; the volume (every other mount) does not.
        assert_eq!(fs.logical_size("file", fs.committed_file_size("file")), 0);
        assert_eq!(fs.volume.get("main", "file").unwrap(), b"hello world");
        fs.queue_write("file".into(), 3, b"XY", None).unwrap();
        assert_eq!(
            fs.read_with_dirty("file", 0, 5, fs.committed_file_size("file"))
                .unwrap(),
            b"\0\0\0XY"
        );
        fs.flush_dirty("file").unwrap();
        assert_eq!(fs.volume.get("main", "file").unwrap(), b"\0\0\0XY");
        assert_eq!(fs.volume.stat("main", "file").unwrap().object, object);

        // No-write truncate commits (alone) at flush.
        fs.flush_object_dirty("file").unwrap();
        fs.stage_pending_truncate("file");
        fs.flush_dirty("file").unwrap();
        assert_eq!(fs.volume.get("main", "file").unwrap(), b"");
    }

    #[test]
    fn pending_truncate_is_visible_through_hard_link_sibling() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "src", b"hello".to_vec()).unwrap();
        volume.hard_link("main", "src", "dst").unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        // Object-wide coherence is keyed on materialized nodes; real
        // access always materializes through lookup first.
        fs.materialize_all().unwrap();
        fs.flush_object_dirty("src").unwrap();
        fs.stage_pending_truncate("src");
        assert!(fs.has_pending_namespace("dst"));
        assert_eq!(fs.logical_size("dst", fs.committed_file_size("dst")), 0);
        assert_eq!(fs.volume.get("main", "src").unwrap(), b"hello");
        fs.refresh().unwrap();
        assert_eq!(fs.volume.get("main", "src").unwrap(), b"");
    }

    #[test]
    fn limited_branch_write_consumes_pending_create_atomically() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        // A non-default policy makes the branch "limited" (the default
        // policy is unrestricted and removes the limits entry).
        volume
            .set_branch_limits(
                "main",
                crate::BranchLimits {
                    files: Some(1024),
                    ..Default::default()
                },
            )
            .unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        assert!(!fs.volume.allows_native_caches("main"));
        fs.stage_pending_create(1, "limited", &create_attrs("600"))
            .unwrap();
        // Limited writes commit inside queue_write; the staged create
        // must land in that same commit, attrs included.
        fs.queue_write("limited".into(), 0, b"durable", None)
            .unwrap();
        assert!(!fs.has_pending_namespace("limited"));
        let committed = fs.volume.stat("main", "limited").unwrap();
        assert_eq!(committed.attrs[super::POSIX_MODE_ATTR], "600");
        assert_eq!(fs.volume.get("main", "limited").unwrap(), b"durable");
        let index = fs.node_index_for_key("limited").unwrap();
        assert_eq!(fs.nodes[index].object, committed.object);
    }

    #[test]
    fn native_cache_constructor_shadows_volume_and_appends_host_nodes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "src/main.rs", b"code".to_vec()).unwrap();
        volume
            .put("main", "crates/foo/Cargo.toml", b"[package]".to_vec())
            .unwrap();
        volume
            .put("main", "target/debug/committed", b"stale".to_vec())
            .unwrap();
        drop(volume);

        let cache_root = temp.path().join("caches");
        let branch = cache_root.join("main");
        std::fs::create_dir_all(branch.join("target/debug")).unwrap();
        std::fs::write(branch.join("target/debug/native"), b"fresh").unwrap();
        std::fs::create_dir_all(branch.join("crates/foo/node_modules/pkg")).unwrap();
        std::fs::write(branch.join("crates/foo/node_modules/pkg/index.js"), b"js").unwrap();

        // Without the opt-in the committed cache copy is projected.
        let plain_volume = Volume::open_read_only(&root).unwrap();
        let mut plain = AgentFuse::snapshot(std::sync::Arc::new(plain_volume), "main").unwrap();
        plain.materialize_all().unwrap();
        assert!(plain
            .nodes
            .iter()
            .any(|node| node.key == "target/debug/committed"));
        assert!(plain.native_cache_root().is_none());
        drop(plain);

        let volume = Volume::open(&root).unwrap();
        let fs = AgentFuse::writable_snapshot_with_native_caches(
            std::sync::Arc::new(volume),
            "main",
            &cache_root,
        )
        .unwrap();
        assert_eq!(
            fs.native_cache_root().map(|path| path.to_path_buf()),
            Some(branch.canonicalize().unwrap())
        );
        assert_eq!(
            fs.native_cache_path_for("target/debug/native"),
            Some(branch.canonicalize().unwrap().join("target/debug/native"))
        );
        assert_eq!(fs.native_cache_path_for("src/main.rs"), None);
        // Volume cache copies are shadowed; host entries are projected
        // under their volume ancestors (or the root).
        assert!(!fs
            .nodes
            .iter()
            .any(|node| node.key == "target/debug/committed"));
        let native = fs
            .nodes
            .iter()
            .find(|node| node.key == "target/debug/native")
            .unwrap();
        assert_eq!(native.size, 5);
        assert!(fs
            .nodes
            .iter()
            .any(|node| node.key == "crates/foo/node_modules/pkg/index.js"));
        assert!(fs.nodes.iter().any(|node| node.key == "src/main.rs"));
    }

    fn assert_indexes_consistent(fs: &AgentFuse) {
        use std::collections::{HashMap, HashSet};
        let mut first_key: HashMap<&str, usize> = HashMap::new();
        let mut objects: HashMap<u64, HashSet<usize>> = HashMap::new();
        let mut counts: HashMap<u64, u32> = HashMap::new();
        let mut inos: HashMap<u64, HashSet<usize>> = HashMap::new();
        for (index, node) in fs.nodes.iter().enumerate() {
            first_key.entry(node.key.as_str()).or_insert(index);
            inos.entry(node.ino).or_default().insert(index);
            if node.object != 0 {
                objects.entry(node.object).or_default().insert(index);
                if matches!(node.kind, super::NodeKind::File | super::NodeKind::Fifo) {
                    *counts.entry(node.object).or_default() += 1;
                }
            }
        }
        assert_eq!(fs.key_index.len(), first_key.len(), "key_index size");
        for (key, index) in &first_key {
            assert_eq!(fs.key_index.get(*key), Some(index), "key_index[{key}]");
            assert_eq!(fs.node_index_for_key(key), Some(*index));
        }
        assert_eq!(fs.object_nodes.len(), objects.len(), "object_nodes size");
        for (object, indices) in &objects {
            let indexed: HashSet<usize> = fs.object_nodes[object].iter().copied().collect();
            assert_eq!(&indexed, indices, "object_nodes[{object}]");
        }
        assert_eq!(fs.object_link_counts, counts, "object_link_counts");
        assert_eq!(fs.ino_nodes.len(), inos.len(), "ino_nodes size");
        for (ino, indices) in &inos {
            let indexed: HashSet<usize> = fs.ino_nodes[ino].iter().copied().collect();
            assert_eq!(&indexed, indices, "ino_nodes[{ino}]");
        }
    }

    fn posix_file(path: &str, object: u64, mode: &str, uid: &str, gid: &str) -> FileInfo {
        let mut file = info(path);
        file.object = object;
        file.attrs
            .insert(super::POSIX_MODE_ATTR.to_string(), mode.to_string());
        file.attrs
            .insert(super::POSIX_UID_ATTR.to_string(), uid.to_string());
        file.attrs
            .insert(super::POSIX_GID_ATTR.to_string(), gid.to_string());
        file
    }

    #[test]
    fn key_and_object_indexes_track_hard_links_and_attrs() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let files = vec![
            posix_file("a", 42, "600", "1234", "2345"),
            posix_file("b", 42, "600", "1234", "2345"),
            posix_file("c", 43, "644", "1234", "2345"),
            posix_file("sub/e", 44, "644", "1234", "2345"),
        ];
        let mut fs = AgentFuse::from_files(std::sync::Arc::new(volume), "main".into(), &files);
        assert_indexes_consistent(&fs);
        assert_eq!(fs.object_for_key("a"), Some(42));
        assert_eq!(fs.object_for_key("b"), Some(42));

        let a_index = fs.node_index_for_key("a").unwrap();
        let (a_ino, a_node) = (fs.nodes[a_index].ino, &fs.nodes[a_index]);
        let attr = fs.attr(a_ino, a_node);
        assert_eq!(attr.nlink, 2, "hard-linked pair");
        assert_eq!(attr.perm, 0o600);
        assert_eq!(attr.uid, 1234);
        assert_eq!(attr.gid, 2345);
        let c_index = fs.node_index_for_key("c").unwrap();
        assert_eq!(fs.attr(fs.nodes[c_index].ino, &fs.nodes[c_index]).nlink, 1);

        // Size/tx updates follow the object to every hard link.
        fs.update_object_nodes("a", 99, 7);
        for key in ["a", "b"] {
            let index = fs.node_index_for_key(key).unwrap();
            assert_eq!(fs.nodes[index].size, 99, "{key} size");
            assert_eq!(fs.nodes[index].modified_tx, 7, "{key} tx");
        }
        assert_eq!(fs.nodes[fs.node_index_for_key("c").unwrap()].size, 1);

        // Attr updates follow too, and refresh the parsed cache:
        // removing uid must restore the process default, not the
        // stale cached 1234.
        let changes = BTreeMap::from([
            (super::POSIX_MODE_ATTR.to_string(), Some("644".to_string())),
            (super::POSIX_UID_ATTR.to_string(), None),
        ]);
        fs.update_object_attrs("b", &changes);
        for key in ["a", "b"] {
            let index = fs.node_index_for_key(key).unwrap();
            let attr = fs.attr(fs.nodes[index].ino, &fs.nodes[index]);
            assert_eq!(attr.perm, 0o644, "{key} perm after chmod via sibling");
            assert_eq!(attr.uid, unsafe { libc::getuid() }, "{key} uid default");
            assert_eq!(attr.gid, 2345, "{key} gid unchanged");
        }
        assert_indexes_consistent(&fs);

        // Leaf removal shifts vec indices; every index must follow.
        fs.remove_leaf_node("c");
        assert_eq!(fs.node_index_for_key("c"), None);
        assert!(fs.node_index_for_key("sub/e").is_some());
        assert_indexes_consistent(&fs);

        fs.remove_leaf_node("a");
        let b_index = fs.node_index_for_key("b").unwrap();
        assert_eq!(
            fs.attr(fs.nodes[b_index].ino, &fs.nodes[b_index]).nlink,
            1,
            "last remaining link"
        );
        assert_indexes_consistent(&fs);
    }

    #[test]
    fn dirty_writes_visible_through_hard_link_sibling() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "src", b"hello".to_vec()).unwrap();
        volume.hard_link("main", "src", "dst").unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        fs.materialize_all().unwrap();
        assert_indexes_consistent(&fs);
        assert_eq!(fs.object_for_key("src"), fs.object_for_key("dst"));
        assert_ne!(fs.object_for_key("src"), Some(0));

        fs.queue_write("src".into(), 5, b"!", None).unwrap();
        let committed = fs.committed_file_size("dst");
        assert_eq!(committed, 5);
        assert_eq!(fs.logical_size("dst", committed), 6);
        assert_eq!(
            fs.read_with_dirty("dst", 0, 6, committed).unwrap(),
            b"hello!"
        );
        fs.flush_dirty("src").unwrap();
        let reader = Volume::open_read_only(&root).unwrap();
        assert_eq!(reader.get("main", "dst").unwrap(), b"hello!");
    }

    #[test]
    fn native_indexes_survive_refresh_and_leaf_removal() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "src/main.rs", b"code".to_vec()).unwrap();
        drop(volume);

        let cache_root = temp.path().join("caches");
        let branch = cache_root.join("main");
        std::fs::create_dir_all(branch.join("target/debug")).unwrap();
        std::fs::write(branch.join("target/debug/one"), b"12345").unwrap();
        std::fs::hard_link(
            branch.join("target/debug/one"),
            branch.join("target/debug/two"),
        )
        .unwrap();

        let volume = Volume::open(&root).unwrap();
        let mut fs = AgentFuse::writable_snapshot_with_native_caches(
            std::sync::Arc::new(volume),
            "main",
            &cache_root,
        )
        .unwrap();
        assert_indexes_consistent(&fs);
        let one = fs.node_index_for_key("target/debug/one").unwrap();
        let ino = fs.nodes[one].ino;
        assert_eq!(fs.node_indices_for_ino(ino).len(), 2, "host hard links");
        assert_eq!(fs.attr(ino, &fs.nodes[one]).nlink, 2);

        // External growth propagates to the sibling through the index.
        std::fs::write(branch.join("target/debug/one"), b"123456789").unwrap();
        fs.update_native_node("target/debug/one");
        assert_indexes_consistent(&fs);
        for key in ["target/debug/one", "target/debug/two"] {
            let index = fs.node_index_for_key(key).unwrap();
            assert_eq!(fs.nodes[index].size, 9, "{key} propagated size");
        }

        fs.remove_leaf_node("target/debug/two");
        assert_eq!(fs.node_index_for_key("target/debug/two"), None);
        assert_eq!(fs.node_indices_for_ino(ino).len(), 1);
        assert!(fs.node_index_for_key("src/main.rs").is_some());
        assert_indexes_consistent(&fs);
    }

    /// Ignored micro-benchmark for the metadata hot paths (`attr`
    /// link-count scan, key->object lookups). Run explicitly:
    /// `forge test --lib fuse::tests::bench_metadata_hot_paths -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_metadata_hot_paths() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let files: Vec<FileInfo> = (0..20_000u64)
            .map(|i| {
                let mut file = info(&format!("dir/file{i}"));
                file.object = 100_000 + i;
                file.attrs
                    .insert(super::POSIX_MODE_ATTR.to_string(), "755".to_string());
                file.attrs
                    .insert(super::POSIX_UID_ATTR.to_string(), "1000".to_string());
                file.attrs
                    .insert(super::POSIX_GID_ATTR.to_string(), "1000".to_string());
                file
            })
            .collect();
        let fs = AgentFuse::from_files(std::sync::Arc::new(volume), "main".into(), &files);
        let inos: Vec<u64> = fs.nodes.iter().map(|node| node.ino).collect();
        let start = std::time::Instant::now();
        let mut total = 0u64;
        for ino in inos.iter().cycle().take(20_000) {
            let node = fs.node(*ino).unwrap();
            total += fs.attr(*ino, node).nlink as u64;
        }
        let attr_elapsed = start.elapsed();
        let start = std::time::Instant::now();
        for i in 0..20_000u64 {
            total += fs.object_for_key(&format!("dir/file{i}")).unwrap_or(0);
        }
        let key_elapsed = start.elapsed();
        eprintln!(
            "bench_metadata_hot_paths: nodes={} attr20k={attr_elapsed:?} key20k={key_elapsed:?} total={total}",
            fs.nodes.len()
        );
    }

    #[test]
    fn lazy_snapshot_materializes_directories_on_access() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "src/main.rs", b"code".to_vec()).unwrap();
        volume.put("main", "src/lib.rs", b"lib".to_vec()).unwrap();
        volume.put("main", "README.md", b"hi".to_vec()).unwrap();
        volume.put("main", "bundle/sub1/x", b"x".to_vec()).unwrap();
        volume.put("main", "bundle/sub2/y", b"y".to_vec()).unwrap();
        volume.put("main", "d1/f", b"shared".to_vec()).unwrap();
        volume.hard_link("main", "d1/f", "d2/g").unwrap();
        volume.put("main", "a", b"leaf".to_vec()).unwrap();
        volume.put("main", "a/b", b"under-leaf".to_vec()).unwrap();

        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        // Mount-time state: root only, nothing discovered yet.
        assert_eq!(fs.nodes.len(), 1, "only the root node at construction");
        assert!(fs.nodes[0].children.is_empty());
        assert_eq!(fs.omitted_conflicts(), 0);

        fs.ensure_dir_materialized(super::ROOT_INO).unwrap();
        let root_children: Vec<&str> = fs.nodes[0].children.keys().map(String::as_str).collect();
        assert!(root_children.contains(&"src"));
        assert!(root_children.contains(&"README.md"));
        assert!(root_children.contains(&"bundle"));
        // `a` is an exact file: a/b below it is an omitted conflict,
        // counted at the level where it is discovered.
        let a_index = fs.nodes[0].children["a"];
        assert_eq!(fs.nodes[a_index].kind, super::NodeKind::File);
        assert_eq!(fs.omitted_conflicts(), 1);
        // `src` and `bundle` are placeholders: no children yet.
        let src_index = fs.nodes[0].children["src"];
        let src_ino = fs.nodes[src_index].ino;
        assert!(fs.nodes[src_index].children.is_empty());
        assert!(!fs.materialized_dirs.contains(&src_ino));
        // Directory nlink is exact even before materialization.
        let bundle_index = fs.nodes[0].children["bundle"];
        let bundle_ino = fs.nodes[bundle_index].ino;
        let bundle_attr = fs.attr(bundle_ino, &fs.nodes[bundle_index]);
        assert_eq!(bundle_attr.nlink, 4, "bundle + sub1 + sub2");

        // Descending into src materializes exactly src.
        fs.ensure_dir_materialized(src_ino).unwrap();
        let src_children: Vec<&str> = fs.nodes[src_index]
            .children
            .keys()
            .map(String::as_str)
            .collect();
        assert!(src_children.contains(&"main.rs"));
        assert!(src_children.contains(&"lib.rs"));

        // Hard-link nlink sees the sibling in unmaterialized d2.
        let d1_index = fs.nodes[0].children["d1"];
        let d1_ino = fs.nodes[d1_index].ino;
        fs.ensure_dir_materialized(d1_ino).unwrap();
        let f_index = fs.nodes[d1_index].children["f"];
        let f_ino = fs.nodes[f_index].ino;
        assert_eq!(fs.attr(f_ino, &fs.nodes[f_index]).nlink, 2);

        fs.materialize_all().unwrap();
        assert!(!fs.lazy_incomplete);
        assert!(fs.node_index_for_key("d2/g").is_some());
        assert!(fs.node_index_for_key("bundle/sub2/y").is_some());
        assert_indexes_consistent(&fs);
    }

    #[test]
    fn lazy_writable_snapshot_defers_orphan_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = std::sync::Arc::new(Volume::open(&root).unwrap());
        volume.put("main", "keep.txt", b"keep".to_vec()).unwrap();
        volume
            .put("main", "crash-victim", b"orphan".to_vec())
            .unwrap();
        volume
            .rename_file("main", "crash-victim", "\u{1}banyan/orphan/7")
            .unwrap();
        volume
            .put("main", "legacy-crash-victim", b"legacy-orphan".to_vec())
            .unwrap();
        volume
            .rename_file("main", "legacy-crash-victim", "\u{1}agentfs/orphan/3")
            .unwrap();
        assert_eq!(volume.list("main", super::ORPHAN_PREFIX).unwrap().len(), 1);
        assert_eq!(
            volume
                .list("main", super::LEGACY_ORPHAN_PREFIX)
                .unwrap()
                .len(),
            1
        );

        let mut fs = AgentFuse::writable_snapshot(volume.clone(), "main").unwrap();
        // Construction no longer scans or deletes orphans.
        assert_eq!(
            volume.list("main", super::ORPHAN_PREFIX).unwrap().len(),
            1,
            "orphan cleanup deferred past construction"
        );
        assert_eq!(
            volume
                .list("main", super::LEGACY_ORPHAN_PREFIX)
                .unwrap()
                .len(),
            1,
            "legacy orphan cleanup deferred past construction"
        );
        fs.ensure_dir_materialized(super::ROOT_INO).unwrap();
        assert_eq!(
            volume.list("main", super::ORPHAN_PREFIX).unwrap().len(),
            0,
            "orphan cleanup ran at first materialization"
        );
        assert_eq!(
            volume
                .list("main", super::LEGACY_ORPHAN_PREFIX)
                .unwrap()
                .len(),
            0,
            "legacy orphan cleanup ran at first materialization"
        );
        assert!(!fs.orphan_cleanup_pending);
    }

    #[test]
    fn lazy_snapshot_rejects_missing_worldline() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        assert!(
            AgentFuse::snapshot(std::sync::Arc::new(volume), "nope").is_err(),
            "missing worldline still fails at construction"
        );
    }

    #[test]
    fn posix_projection_omits_file_directory_conflicts() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        let files = vec![info("a"), info("a/b")];
        let fs = AgentFuse::from_files(std::sync::Arc::new(volume), "main".into(), &files);
        assert_eq!(fs.omitted_conflicts(), 1);
    }

    #[test]
    fn legacy_posix_attrs_feed_numeric_and_directory_preservation() {
        let mut file = info("legacydir");
        file.attrs
            .insert("agentfs.posix.type".to_string(), "dir".to_string());
        file.attrs
            .insert("agentfs.posix.mode".to_string(), "2755".to_string());
        file.attrs
            .insert("agentfs.posix.gid".to_string(), "1234".to_string());
        let (nodes, _, _) = super::build_nodes(&[file], &mut super::InodeAllocator::new(), false);
        let node = nodes
            .iter()
            .find(|node| node.key == "legacydir")
            .expect("legacy directory node");
        assert_eq!(
            AgentFuse::numeric_attr(node, super::POSIX_MODE_ATTR, 0o755, 8),
            0o2755
        );
        assert_eq!(
            AgentFuse::numeric_attr(node, super::POSIX_GID_ATTR, 0, 10),
            1234
        );
        let preserved = AgentFuse::preserved_dir_attrs(node);
        assert_eq!(
            preserved.get(super::POSIX_MODE_ATTR).map(String::as_str),
            Some("2755")
        );
        assert_eq!(
            preserved.get(super::POSIX_GID_ATTR).map(String::as_str),
            Some("1234")
        );
    }

    #[test]
    fn legacy_xattrs_project_and_current_values_win() {
        let mut attrs = BTreeMap::new();
        attrs.insert(
            "agentfs.xattr.user.legacy".to_string(),
            super::hex_encode(b"legacy"),
        );
        attrs.insert(
            "banyan.xattr.user.current".to_string(),
            super::hex_encode(b"current"),
        );
        attrs.insert(
            "agentfs.xattr.user.duplicate".to_string(),
            super::hex_encode(b"old"),
        );
        attrs.insert(
            "banyan.xattr.user.duplicate".to_string(),
            super::hex_encode(b"new"),
        );
        attrs.insert("banyan.posix.type".to_string(), "file".to_string());

        let legacy_encoded = super::hex_encode(b"legacy");
        let new_encoded = super::hex_encode(b"new");
        assert_eq!(
            super::xattr_attr_get(&attrs, "banyan.xattr.user.legacy"),
            Some(legacy_encoded.as_str())
        );
        assert_eq!(
            super::xattr_attr_get(&attrs, "banyan.xattr.user.duplicate"),
            Some(new_encoded.as_str())
        );
        assert_eq!(
            super::projected_xattr_names(&attrs),
            vec!["user.current", "user.duplicate", "user.legacy"]
        );
    }

    #[test]
    fn posix_time_encoding_uses_signed_decimal_seconds_with_nanos() {
        let t = UNIX_EPOCH + Duration::new(123, 4);
        assert_eq!(super::encode_posix_time(t), "123.000000004");
        assert_eq!(super::decode_posix_time("123.000000004"), Some(t));
        let before = UNIX_EPOCH - Duration::new(5, 6);
        assert_eq!(super::encode_posix_time(before), "-5.000000006");
        assert_eq!(super::decode_posix_time("-5.000000006"), Some(before));
        assert_eq!(super::decode_posix_time("1.2"), None);
    }

    #[test]
    fn special_file_projection_reads_type_and_rdev_attrs() {
        let mut sock = info("sock");
        sock.attrs
            .insert(super::POSIX_DIR_ATTR.to_string(), "socket".to_string());
        sock.attrs
            .insert(super::POSIX_MODE_ATTR.to_string(), "755".to_string());
        let mut blk = info("dev/blk");
        blk.attrs
            .insert(super::POSIX_DIR_ATTR.to_string(), "block".to_string());
        blk.attrs
            .insert(super::POSIX_RDEV_ATTR.to_string(), "259".to_string());
        let mut chr = info("dev/chr");
        chr.attrs
            .insert(super::POSIX_DIR_ATTR.to_string(), "char".to_string());
        chr.attrs
            .insert(super::POSIX_RDEV_ATTR.to_string(), "1029".to_string());
        let files = vec![sock, blk, chr];
        let (nodes, conflicts, _) =
            super::build_nodes(&files, &mut super::InodeAllocator::new(), false);
        assert_eq!(conflicts, 0);
        let sock = nodes.iter().find(|n| n.key == "sock").unwrap();
        assert_eq!(sock.kind, super::NodeKind::Socket);
        let blk = nodes.iter().find(|n| n.key == "dev/blk").unwrap();
        assert_eq!(blk.kind, super::NodeKind::BlockDevice);
        assert_eq!(super::node_rdev(blk), 259);
        let chr = nodes.iter().find(|n| n.key == "dev/chr").unwrap();
        assert_eq!(chr.kind, super::NodeKind::CharDevice);
        assert_eq!(super::node_rdev(chr), 1029);
    }
}
