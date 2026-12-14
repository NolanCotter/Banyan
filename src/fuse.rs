use crate::{FileInfo, Result, Volume, WriteFile};
use fuser::{
    consts, FileAttr, FileType, Filesystem, KernelConfig, MountOption, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyLseek, ReplyOpen,
    ReplyStatfs, ReplyWrite, ReplyXattr, Request, TimeOrNow,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TTL: Duration = Duration::from_millis(250);
const ROOT_INO: u64 = 1;
const POSIX_DIR_ATTR: &str = "agentfs.posix.type";
const POSIX_MODE_ATTR: &str = "agentfs.posix.mode";
const POSIX_UID_ATTR: &str = "agentfs.posix.uid";
const POSIX_GID_ATTR: &str = "agentfs.posix.gid";
const XATTR_ATTR_PREFIX: &str = "agentfs.xattr.";
const ORPHAN_PREFIX: &str = "\u{1}agentfs/orphan";
const MAX_DIRTY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeKind {
    Directory,
    File,
    Symlink,
    Fifo,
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
    attrs: BTreeMap<String, String>,
    children: BTreeMap<String, usize>,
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
            attrs: BTreeMap::new(),
            children: BTreeMap::new(),
        }
    }

    fn file(
        ino: u64,
        parent: u64,
        object: u64,
        size: u64,
        modified_tx: u64,
        path: String,
        attrs: BTreeMap<String, String>,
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
        }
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

#[derive(Debug, Default)]
struct DirtyFile {
    writes: VecDeque<DirtyWrite>,
    bytes: usize,
}

#[derive(Debug)]
struct OpenHandle {
    key: String,
    readable: bool,
    writable: bool,
}

/// POSIX projection of one worldline.
///
/// AgentFS object paths are flat keys. This adapter projects slash-separated keys
/// into a POSIX directory tree. Keys that cannot coexist in POSIX (for example
/// both `a` as a file and `a/b` as a descendant) are deterministically omitted
/// rather than silently aliased.
pub struct AgentFuse {
    volume: std::sync::Arc<Volume>,
    worldline: String,
    nodes: Vec<FuseNode>,
    ino_index: HashMap<u64, usize>,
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
) -> (Vec<FuseNode>, usize, HashMap<u64, usize>) {
    let mut nodes = vec![FuseNode::directory(ROOT_INO, ROOT_INO, String::new())];
    let mut omitted_conflicts = 0usize;
    let mut sorted: Vec<&FileInfo> = files.iter().collect();
    sorted.sort_by(|a, b| a.path.cmp(&b.path));

    for file in sorted {
        let parts: Vec<&str> = file
            .path
            .split('/')
            .filter(|part| !part.is_empty())
            .collect();
        if parts.is_empty() || file.path.starts_with(ORPHAN_PREFIX) {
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
        let posix_type = file.attrs.get(POSIX_DIR_ATTR).map(String::as_str);
        let parent_ino = nodes[directory].ino;
        let ino = inodes.inode_for(&file.path, file.object);
        if posix_type == Some("dir") {
            let mut node = FuseNode::directory(ino, parent_ino, file.path.clone());
            node.object = file.object;
            node.attrs = file.attrs.clone();
            nodes.push(node);
        } else {
            let mut node = FuseNode::file(
                ino,
                parent_ino,
                file.object,
                file.size,
                file.modified_tx,
                file.path.clone(),
                file.attrs.clone(),
            );
            if posix_type == Some("symlink") {
                node.kind = NodeKind::Symlink;
            } else if posix_type == Some("fifo") {
                node.kind = NodeKind::Fifo;
            }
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
    pub fn snapshot(volume: std::sync::Arc<Volume>, worldline: impl Into<String>) -> Result<Self> {
        let worldline = worldline.into();
        let files = volume.list(&worldline, "/")?;
        Ok(Self::from_files(volume, worldline, &files))
    }

    pub fn writable_snapshot(
        volume: std::sync::Arc<Volume>,
        worldline: impl Into<String>,
    ) -> Result<Self> {
        let worldline = worldline.into();
        // A crashed or killed writable mount can leave orphaned open-unlinked
        // objects. The single-writer lock means no previous mount can still own
        // them here, so remove that internal bookkeeping before exposing the tree.
        let orphans: Vec<String> = volume
            .list(&worldline, ORPHAN_PREFIX)?
            .into_iter()
            .map(|file| file.path)
            .collect();
        if !orphans.is_empty() {
            volume.delete_batch(&worldline, &orphans)?;
        }
        let mut fs = Self::snapshot(volume, worldline)?;
        fs.writable = true;
        Ok(fs)
    }

    fn from_files(volume: std::sync::Arc<Volume>, worldline: String, files: &[FileInfo]) -> Self {
        let mut inodes = InodeAllocator::new();
        let (nodes, omitted_conflicts, ino_index) = build_nodes(files, &mut inodes);
        inodes.retain_nodes(&nodes);
        Self {
            volume,
            worldline,
            nodes,
            ino_index,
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
        }
    }

    fn refresh(&mut self) -> Result<()> {
        let files = self.volume.list(&self.worldline, "/")?;
        let (mut nodes, omitted_conflicts, ino_index) = build_nodes(&files, &mut self.inodes);
        // A transaction ID is not a Unix timestamp. Keep unchanged sources
        // stable within a mount; remounts conservatively invalidate build caches.
        for node in &mut nodes {
            if let Some(old) = self.node(node.ino) {
                if old.object == node.object && old.modified_tx == node.modified_tx {
                    node.mtime = old.mtime;
                }
            }
        }
        self.inodes.retain_nodes(&nodes);
        self.nodes = nodes;
        self.ino_index = ino_index;
        self.omitted_conflicts = omitted_conflicts;
        self.apply_inode_overrides();
        self.append_detached_nodes();
        Ok(())
    }

    pub fn omitted_conflicts(&self) -> usize {
        self.omitted_conflicts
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

    fn allocate_handle(&mut self, key: String, flags: i32) -> u64 {
        let fh = self.next_fh;
        self.next_fh += 1;
        let access = flags & libc::O_ACCMODE;
        self.handles.insert(
            fh,
            OpenHandle {
                key,
                readable: access != libc::O_WRONLY,
                writable: access != libc::O_RDONLY,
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

    fn handle_readable(&self, fh: u64) -> bool {
        self.handles.get(&fh).is_none_or(|handle| handle.readable)
    }

    fn handle_writable(&self, fh: u64) -> bool {
        self.handles.get(&fh).is_none_or(|handle| handle.writable)
    }

    fn committed_file_size(&self, key: &str) -> u64 {
        self.nodes
            .iter()
            .find(|node| node.key == key)
            .map(|node| node.size)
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

    fn logical_size(&self, key: &str, committed_size: u64) -> u64 {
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
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut output = vec![0u8; len as usize];
        let committed_len = len.min(size.saturating_sub(offset));
        if committed_len > 0 {
            let base = self
                .volume
                .read_range(&self.worldline, key, offset, committed_len)?;
            output[..base.len()].copy_from_slice(&base);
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

    fn queue_write(&mut self, key: String, offset: u64, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let dirty = self.dirty.entry(key.clone()).or_default();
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
    fn object_for_key(&self, key: &str) -> Option<u64> {
        self.nodes
            .iter()
            .find(|node| node.key == key)
            .map(|node| node.object)
    }

    /// Apply a size/tx update to every node sharing the object's identity
    /// (hard links have distinct paths but one object), so a write or
    /// truncate performed through one link is immediately visible through
    /// all of them instead of leaving sibling nodes with stale sizes.
    fn update_object_nodes(&mut self, key: &str, size: u64, modified_tx: u64) {
        let object = self.object_for_key(key);
        let now = SystemTime::now();
        for node in &mut self.nodes {
            let same = match object {
                Some(object) if object != 0 => node.object == object,
                _ => node.key == key,
            };
            if same {
                node.size = size;
                node.modified_tx = modified_tx;
                node.mtime = now;
            }
        }
    }

    /// Attr counterpart of `update_object_nodes` (chmod/chown/xattr changes
    /// made through one hard link apply to the shared object).
    fn update_object_attrs(&mut self, key: &str, changes: &BTreeMap<String, Option<String>>) {
        let object = self.object_for_key(key);
        for node in &mut self.nodes {
            let same = match object {
                Some(object) if object != 0 => node.object == object,
                _ => node.key == key,
            };
            if same {
                for (attr, value) in changes {
                    match value {
                        Some(value) => {
                            node.attrs.insert(attr.clone(), value.clone());
                        }
                        None => {
                            node.attrs.remove(attr);
                        }
                    }
                }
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
        let Some(mut dirty) = self.dirty.remove(key) else {
            return Ok(());
        };
        let mut logical_size = self
            .nodes
            .iter()
            .find(|node| node.key == key)
            .map(|node| node.size)
            .unwrap_or(0);
        let mut modified_tx = 0u64;
        let mut merged = coalesce_writes(dirty.writes);
        while let Some(write) = merged.pop_front() {
            let len = write.data.len();
            logical_size = logical_size.max(write.end());
            match self
                .volume
                .write_range(&self.worldline, key, write.offset, &write.data)
            {
                Ok(tx) => {
                    modified_tx = tx;
                    dirty.bytes = dirty.bytes.saturating_sub(len);
                    self.dirty_bytes = self.dirty_bytes.saturating_sub(len);
                }
                Err(error) => {
                    merged.push_front(write);
                    dirty.writes = merged;
                    self.dirty.insert(key.to_string(), dirty);
                    return Err(error);
                }
            }
        }
        self.update_object_nodes(key, logical_size, modified_tx);
        Ok(())
    }

    /// Zero-fill a logical range in 1 MiB write_range commits (zero chunks
    /// deduplicate, so punched/zeroed ranges stay cheap).
    fn zero_range(&mut self, key: &str, offset: u64, len: u64) -> Result<()> {
        let mut written = 0u64;
        while written < len {
            let chunk = (len - written).min(1024 * 1024) as usize;
            self.volume
                .write_range(&self.worldline, key, offset + written, &vec![0u8; chunk])?;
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
            let size = self
                .volume
                .list(&self.worldline, &key)
                .ok()
                .and_then(|files| {
                    files
                        .iter()
                        .find(|file| file.path == key)
                        .map(|file| file.size)
                })
                .unwrap_or(0);
            let index = self.nodes.len();
            self.nodes.push(FuseNode::file(
                ino,
                ROOT_INO,
                0,
                size,
                1,
                key,
                BTreeMap::new(),
            ));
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
        const MARKER: &str = "\u{1}agentfs/exchange-pending";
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
        if self.flush_dirty_prefix(&source_key).is_err()
            || self.flush_dirty_prefix(&target_key).is_err()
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
        match self
            .volume
            .exchange_prefixes(&self.worldline, &source_key, &target_key)
        {
            Ok(_) => {
                self.swap_handle_prefixes(&source_key, &target_key);
                match self.refresh() {
                    Ok(()) => reply.ok(),
                    Err(_) => reply.error(libc::EIO),
                }
            }
            Err(error) => {
                self.rollback_inode_overrides(&recorded_overrides);
                match error {
                    crate::Error::ReadOnly => reply.error(libc::EROFS),
                    crate::Error::FileNotFound(_, _) => reply.error(libc::ENOENT),
                    _ => reply.error(libc::EIO),
                }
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

    fn numeric_attr(node: &FuseNode, key: &str, default: u32, radix: u32) -> u32 {
        node.attrs
            .get(key)
            .and_then(|value| u32::from_str_radix(value, radix).ok())
            .unwrap_or(default)
    }

    fn attr(&self, ino: u64, node: &FuseNode) -> FileAttr {
        let default_uid = unsafe { libc::getuid() };
        let default_gid = unsafe { libc::getgid() };
        let uid = Self::numeric_attr(node, POSIX_UID_ATTR, default_uid, 10);
        let gid = Self::numeric_attr(node, POSIX_GID_ATTR, default_gid, 10);
        let time = node.mtime;
        let directory_links = node
            .children
            .values()
            .filter(|child| {
                self.nodes
                    .get(**child)
                    .is_some_and(|node| node.kind == NodeKind::Directory)
            })
            .count() as u32;
        let size = self.logical_size(&node.key, node.size);
        FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime: time,
            mtime: time,
            ctime: time,
            crtime: UNIX_EPOCH,
            kind: match node.kind {
                NodeKind::Directory => FileType::Directory,
                NodeKind::File => FileType::RegularFile,
                NodeKind::Symlink => FileType::Symlink,
                NodeKind::Fifo => FileType::NamedPipe,
            },
            perm: {
                let default = match (node.kind, self.writable) {
                    (NodeKind::Directory, true) => 0o755,
                    (NodeKind::Directory, false) => 0o555,
                    (NodeKind::File, true) => 0o644,
                    (NodeKind::File, false) => 0o444,
                    (NodeKind::Symlink, _) => 0o777,
                    (NodeKind::Fifo, true) => 0o644,
                    (NodeKind::Fifo, false) => 0o444,
                };
                Self::numeric_attr(node, POSIX_MODE_ATTR, default, 8) as u16
            },
            nlink: match node.kind {
                NodeKind::Directory => 2 + directory_links,
                NodeKind::File => self
                    .nodes
                    .iter()
                    .filter(|other| {
                        matches!(other.kind, NodeKind::File | NodeKind::Fifo)
                            && other.object == node.object
                            && node.object != 0
                    })
                    .count()
                    .max(1) as u32,
                NodeKind::Symlink => 1,
                NodeKind::Fifo => self
                    .nodes
                    .iter()
                    .filter(|other| {
                        matches!(other.kind, NodeKind::File | NodeKind::Fifo)
                            && other.object == node.object
                            && node.object != 0
                    })
                    .count()
                    .max(1) as u32,
            },
            uid,
            gid,
            rdev: 0,
            flags: 0,
            blksize: 4096,
        }
    }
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
        Ok(())
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let Some(parent_node) = self.node(parent) else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some(name) = name.to_str() else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some(child_index) = parent_node.children.get(name).copied() else {
            reply.error(libc::ENOENT);
            return;
        };
        let Some(child) = self.nodes.get(child_index) else {
            reply.error(libc::EIO);
            return;
        };
        let ino = child.ino;
        reply.entry(&TTL, &self.attr(ino, child), 0);
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        if let Some(node) = self.node(ino) {
            reply.attr(&TTL, &self.attr(ino, node));
            return;
        }
        if let Some(handle) = fh.and_then(|fh| self.handles.get(&fh)) {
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
        // destroy() has no reply channel, so a failed commit cannot be
        // returned to the kernel — but it must never be silent: name every
        // discarded file on stderr. Each key is attempted independently so
        // one failing file does not strand the rest.
        let keys: Vec<String> = self.dirty.keys().cloned().collect();
        for key in keys {
            if let Err(error) = self.flush_dirty(&key) {
                eprintln!(
                    "agentfs: ERROR: unmount could not commit dirty writes for {key} ({error:#}); they are discarded"
                );
            }
        }
        // Clean unmount: hand the writer leases back so the next mount does
        // not have to wait for them to expire.
        self.volume.release_replication_coordinator();
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        match self.node(ino).map(|node| (node.kind, node.key.clone())) {
            Some((NodeKind::File, key)) => {
                if flags & libc::O_TRUNC != 0 && flags & libc::O_ACCMODE != libc::O_RDONLY {
                    if self.flush_object_dirty(&key).is_err() {
                        reply.error(libc::EIO);
                        return;
                    }
                    let tx = match self.volume.truncate_file_with_options(
                        &self.worldline,
                        &key,
                        0,
                        Default::default(),
                    ) {
                        Ok(tx) => tx,
                        Err(_) => {
                            reply.error(libc::EIO);
                            return;
                        }
                    };
                    self.update_object_nodes(&key, 0, tx);
                }
                let fh = self.allocate_handle(key, flags);
                reply.opened(fh, 0);
            }
            Some((NodeKind::Directory, _)) => reply.error(libc::EISDIR),
            Some((NodeKind::Symlink, _)) => reply.error(libc::ELOOP),
            // Linux normally handles FIFO open/read/write in the pipe layer
            // without forwarding them to FUSE. If a kernel does forward one,
            // fail rather than pretending a stored object is a pipe.
            Some((NodeKind::Fifo, _)) => reply.error(libc::ENXIO),
            None => reply.error(libc::ENOENT),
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
        match self
            .volume
            .read_range(&self.worldline, &node.key, 0, node.size)
        {
            Ok(target) => reply.data(&target),
            Err(_) => reply.error(libc::EIO),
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
        if self.child(parent, link_name).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(key) = self.child_key(parent, link_name) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        let mut write = WriteFile::new(key, target.as_os_str().as_bytes().to_vec());
        write
            .attrs
            .insert(POSIX_DIR_ATTR.to_string(), "symlink".to_string());
        write
            .attrs
            .insert(POSIX_MODE_ATTR.to_string(), "777".to_string());
        self.insert_owner_attrs(&mut write.attrs, req, parent);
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
        _atime: Option<TimeOrNow>,
        _mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<u64>,
        _crtime: Option<SystemTime>,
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
        if let Some(size) = size {
            if self.flush_object_dirty(&key).is_err() {
                reply.error(libc::EIO);
                return;
            }
            let tx = match self.volume.truncate_file_with_options(
                &self.worldline,
                &key,
                size,
                Default::default(),
            ) {
                Ok(tx) => tx,
                Err(error) => {
                    reply.error(match error {
                        crate::Error::FileNotFound(_, _) => libc::ENOENT,
                        _ => libc::EIO,
                    });
                    return;
                }
            };
            self.update_object_nodes(&key, size, tx);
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
        if !changes.is_empty() {
            if self
                .volume
                .update_file_attrs(&self.worldline, &key, changes.clone())
                .is_err()
            {
                reply.error(libc::EIO);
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
        if self.child(parent, name).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(key) = self.child_key(parent, name) else {
            reply.error(libc::ENOTDIR);
            return;
        };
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
        let Some((ino, node)) = self.child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind == NodeKind::Directory {
            reply.error(libc::EISDIR);
            return;
        }
        let key = node.key.clone();
        if self.flush_dirty(&key).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let result = if self.has_open_handles(&key) {
            let orphan = self.allocate_orphan_key();
            self.volume
                .rename_file(&self.worldline, &key, &orphan)
                .map(|_| {
                    self.retarget_open_handles(&key, &orphan);
                    self.detached.insert(orphan, ino);
                })
        } else {
            self.volume
                .delete_batch(&self.worldline, &[key])
                .map(|_| ())
        };
        match result {
            Ok(_) => match self.refresh() {
                Ok(()) => reply.ok(),
                Err(_) => reply.error(libc::EIO),
            },
            Err(crate::Error::ReadOnly) => reply.error(libc::EROFS),
            Err(_) => reply.error(libc::EIO),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let Some((_, node)) = self.child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        if !node.children.is_empty() {
            reply.error(libc::ENOTEMPTY);
            return;
        }
        // Implicit directories have no object to remove. Explicit directory markers do.
        if self
            .volume
            .list(&self.worldline, &node.key)
            .ok()
            .is_some_and(|files| {
                files.iter().any(|file| {
                    file.path == node.key
                        && file
                            .attrs
                            .get(POSIX_DIR_ATTR)
                            .is_some_and(|value| value == "dir")
                })
            })
            && self
                .volume
                .delete_batch(&self.worldline, std::slice::from_ref(&node.key))
                .is_err()
        {
            reply.error(libc::EIO);
            return;
        }
        match self.refresh() {
            Ok(()) => reply.ok(),
            Err(_) => reply.error(libc::EIO),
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
        if self.flush_object_dirty(&key).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let offset = offset as u64;
        let length = length as u64;
        let end = offset.saturating_add(length);
        let size = self.committed_file_size(&key);
        let truncate_to = |fuse: &mut Self, new_size: u64| -> Result<()> {
            fuse.volume
                .truncate_file_with_options(
                    &fuse.worldline.clone(),
                    &key.clone(),
                    new_size,
                    Default::default(),
                )
                .map(|_| ())
        };
        let result = if mode & libc::FALLOC_FL_PUNCH_HOLE != 0 {
            let zero_end = end.min(size);
            if zero_end > offset {
                self.zero_range(&key, offset, zero_end - offset)
            } else {
                Ok(())
            }
        } else if mode & libc::FALLOC_FL_ZERO_RANGE != 0 {
            let mut outcome = if length > 0 {
                self.zero_range(&key, offset, length)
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
                Err(_) => reply.error(libc::EIO),
            },
            Err(crate::Error::FileNotFound(_, _)) => reply.error(libc::ENOENT),
            Err(_) => reply.error(libc::EIO),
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
        let Some((_, source_node)) = self.node(ino).map(|node| (ino, node)) else {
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
        if self.child(newparent, newname).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let Some(target_key) = self.child_key(newparent, newname) else {
            reply.error(libc::ENOTDIR);
            return;
        };
        if self
            .volume
            .hard_link(&self.worldline, &source_node.key, &target_key)
            .is_err()
        {
            reply.error(libc::EIO);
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
        if let Some((target_ino, target_node)) = self.child(newparent, newname) {
            match (source_kind, target_node.kind) {
                (NodeKind::File | NodeKind::Symlink | NodeKind::Fifo, NodeKind::Directory) => {
                    reply.error(libc::EISDIR);
                    return;
                }
                (NodeKind::Directory, NodeKind::File | NodeKind::Symlink | NodeKind::Fifo) => {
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
        if self.flush_dirty_prefix(&source_key).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if target_key != source_key && self.flush_dirty(&target_key).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let target_orphan = if self.has_open_handles(&target_key) {
            Some(self.allocate_orphan_key())
        } else {
            None
        };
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
        match self.volume.rename_prefix_with_target_orphan(
            &self.worldline,
            &source_key,
            &target_key,
            target_orphan.as_deref(),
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
                    Err(_) => reply.error(libc::EIO),
                }
            }
            Err(error) => {
                // The rename never happened: the recorded overrides would
                // otherwise be applied by the next refresh to nodes that
                // still hold their old keys.
                self.rollback_inode_overrides(&recorded_overrides);
                match error {
                    crate::Error::ReadOnly => reply.error(libc::EROFS),
                    crate::Error::FileNotFound(_, _) => reply.error(libc::ENOENT),
                    _ => reply.error(libc::EIO),
                }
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
        match self.queue_write(key, offset as u64, data) {
            Ok(()) => reply.written(data.len() as u32),
            Err(crate::Error::ReadOnly) => reply.error(libc::EROFS),
            Err(_) => reply.error(libc::EIO),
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
        match self.flush_dirty(&key) {
            Ok(()) => reply.ok(),
            Err(_) => reply.error(libc::EIO),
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
        let result = self.flush_dirty(&key).and_then(|_| {
            if key.starts_with(ORPHAN_PREFIX) && !self.has_open_handles(&key) {
                self.detached.remove(&key);
                self.volume
                    .delete_batch(&self.worldline, &[key])
                    .map(|_| ())
            } else {
                Ok(())
            }
        });
        match result {
            Ok(()) => reply.ok(),
            Err(_) => reply.error(libc::EIO),
        }
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, fh: u64, _datasync: bool, reply: ReplyEmpty) {
        let Some(key) = self.handle_key(ino, fh) else {
            reply.error(libc::ENOENT);
            return;
        };
        match self.flush_dirty(&key) {
            Ok(()) => reply.ok(),
            Err(_) => reply.error(libc::EIO),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        // Capacity is the host filesystem holding the volume (slabs and
        // journal live there), so report its statvfs verbatim; fall back
        // to file-count-only zeros if the host probe fails.
        let root = self.volume.root();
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
        // Namespace mutations are journaled synchronously before their
        // replies, so a directory sync only needs to drain pending file
        // writeback beneath it (all of it for the root).
        let Some(node) = self.node(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if node.kind != NodeKind::Directory {
            reply.error(libc::ENOTDIR);
            return;
        }
        let result = if node.key.is_empty() {
            self.flush_all_dirty()
        } else {
            self.flush_dirty_prefix(&node.key.clone())
        };
        match result {
            Ok(()) => reply.ok(),
            Err(_) => reply.error(libc::EIO),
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
        if !exists {
            if let Err(error) = self.volume.put_batch(&self.worldline, {
                let mut write = WriteFile::new(&key, Vec::new());
                write.attrs.insert(
                    POSIX_MODE_ATTR.to_string(),
                    format!("{:o}", (mode & !umask) & 0o7777),
                );
                self.insert_owner_attrs(&mut write.attrs, req, parent);
                vec![write]
            }) {
                reply.error(match error {
                    crate::Error::ReadOnly => libc::EROFS,
                    _ => libc::EIO,
                });
                return;
            }
        } else if flags & libc::O_TRUNC != 0 {
            if self.flush_object_dirty(&key).is_err() {
                reply.error(libc::EIO);
                return;
            }
            if self
                .volume
                .truncate_file_with_options(&self.worldline, &key, 0, Default::default())
                .is_err()
            {
                reply.error(libc::EIO);
                return;
            }
        }
        let indexed = if exists {
            self.refresh()
        } else {
            self.index_created_file(parent, &key)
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
        let fh = self.allocate_handle(key.clone(), flags);
        reply.created(&TTL, &attr, 0, fh, 0);
    }

    fn mknod(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _rdev: u32,
        reply: ReplyEntry,
    ) {
        // Regular files and FIFOs are representable. Device and socket
        // nodes are still refused rather than faked: their device or socket
        // semantics cannot be honored by stored objects.
        let file_type = mode & libc::S_IFMT;
        let is_fifo = file_type == libc::S_IFIFO;
        if file_type != libc::S_IFREG && !is_fifo {
            reply.error(libc::EPERM);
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
        let mut write = WriteFile::new(key, Vec::new());
        if is_fifo {
            write
                .attrs
                .insert(POSIX_DIR_ATTR.to_string(), "fifo".to_string());
        }
        write.attrs.insert(
            POSIX_MODE_ATTR.to_string(),
            format!("{:o}", (mode & !umask) & 0o7777),
        );
        self.insert_owner_attrs(&mut write.attrs, req, parent);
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
        let offset = offset as u64;
        if size == 0 {
            reply.data(&[]);
            return;
        }
        let committed_size = self.committed_file_size(&key);
        let logical_size = self.logical_size(&key, committed_size);
        if offset >= logical_size {
            reply.data(&[]);
            return;
        }
        let len = (size as u64).min(logical_size - offset);
        match self.read_with_dirty(&key, offset, len, committed_size) {
            Ok(bytes) => reply.data(&bytes),
            Err(_) => reply.error(libc::EIO),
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
        let exists = node.attrs.contains_key(&storage_key);
        if flags & libc::XATTR_CREATE != 0 && exists {
            reply.error(libc::EEXIST);
            return;
        }
        if flags & libc::XATTR_REPLACE != 0 && !exists {
            reply.error(libc::ENODATA);
            return;
        }
        let mut changes = BTreeMap::new();
        changes.insert(storage_key.clone(), Some(hex_encode(value)));
        if self
            .volume
            .update_file_attrs(&self.worldline, &key, changes)
            .is_err()
        {
            reply.error(libc::EIO);
            return;
        }
        self.update_object_attrs(
            &key,
            &BTreeMap::from([(storage_key, Some(hex_encode(value)))]),
        );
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
        let Some(encoded) = node.attrs.get(&storage_key) else {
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
        let mut names = Vec::new();
        for key in node.attrs.keys() {
            if let Some(name) = key.strip_prefix(XATTR_ATTR_PREFIX) {
                names.extend_from_slice(name.as_bytes());
                names.push(0);
            }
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
        if !node.attrs.contains_key(&storage_key) {
            reply.error(libc::ENODATA);
            return;
        }
        let key = node.key.clone();
        let mut changes = BTreeMap::new();
        changes.insert(storage_key.clone(), None);
        if self
            .volume
            .update_file_attrs(&self.worldline, &key, changes)
            .is_err()
        {
            reply.error(libc::EIO);
            return;
        }
        self.update_object_attrs(&key, &BTreeMap::from([(storage_key, None)]));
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
        if self.flush_dirty(&src_key).is_err() || self.flush_dirty(&dst_key).is_err() {
            reply.error(libc::EIO);
            return;
        }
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
            match self.volume.clone_file_content(
                &self.worldline,
                &src_key,
                &dst_key,
                crate::Durability::DataAndJournal,
            ) {
                Ok(_) => {
                    if self.refresh().is_err() {
                        reply.error(libc::EIO);
                        return;
                    }
                    reply.written(src_committed as u32);
                    return;
                }
                Err(_) => {
                    reply.error(libc::EIO);
                    return;
                }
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
            let data = match self.read_with_dirty(&src_key, offset_in + copied, want, src_committed)
            {
                Ok(data) => data,
                Err(_) => {
                    reply.error(libc::EIO);
                    return;
                }
            };
            if data.is_empty() {
                break;
            }
            if self
                .queue_write(dst_key.clone(), offset_out + copied, &data)
                .is_err()
            {
                reply.error(libc::EIO);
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
        let size = self.logical_size(&key, self.committed_file_size(&key)) as i64;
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
        if self.omitted_conflicts != 0 || key.starts_with(ORPHAN_PREFIX) {
            return self.refresh();
        }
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
        Ok(())
    }
}

/// Mount a blocking read-only POSIX projection. This call owns the FUSE session
/// until the filesystem is unmounted or the process exits.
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
            MountOption::FSName("agentfs".to_string()),
            MountOption::AutoUnmount,
        ],
    )?;
    Ok(())
}

/// Mount a blocking writable POSIX projection. File data uses bounded writeback
/// caching and is committed through atomic journaled copy-on-write transactions
/// at flush, fsync, release, or memory-pressure boundaries. Namespace mutations
/// are committed synchronously before success is returned.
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
            MountOption::FSName("agentfs".to_string()),
            MountOption::AutoUnmount,
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::AgentFuse;
    use crate::{FileInfo, Volume};
    use std::collections::BTreeMap;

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

    #[test]
    fn dirty_writeback_flushes_ordered_overlapping_writes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        Volume::create(&root).unwrap();
        let volume = Volume::open(&root).unwrap();
        volume.put("main", "file", Vec::new()).unwrap();
        let mut fs = AgentFuse::writable_snapshot(std::sync::Arc::new(volume), "main").unwrap();
        fs.queue_write("file".into(), 0, b"abcdef").unwrap();
        fs.queue_write("file".into(), 6, b"ghij").unwrap();
        fs.queue_write("file".into(), 1, b"XY").unwrap();
        assert_eq!(fs.read_with_dirty("file", 0, 10, 0).unwrap(), b"aXYdefghij");
        fs.flush_dirty("file").unwrap();
        let reader = Volume::open_read_only(&root).unwrap();
        assert_eq!(reader.get("main", "file").unwrap(), b"aXYdefghij");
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
}
