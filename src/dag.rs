use crate::volume::{normalize_path, validate_worldline_name};
use crate::{
    Error, MergePreference, Provenance, QueryFilter, QueryHit, Result, StreamingWorldlineBatch,
    StreamingWrite, Volume, WriteOptions,
};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DagOp {
    /// Create literal bytes from UTF-8 text or hex.
    Const {
        id: String,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        hex: Option<String>,
    },
    /// Read bytes. Sees staged writes from earlier topological levels.
    Read {
        id: String,
        path: String,
        #[serde(default)]
        worldline: Option<String>,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Slice another operation's byte output.
    Slice {
        id: String,
        input: String,
        offset: u64,
        len: u64,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Concatenate byte outputs in the given order.
    Concat {
        id: String,
        inputs: Vec<String>,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Replace every occurrence of needle bytes. Needle and replacement are UTF-8 text in v0.
    Replace {
        id: String,
        input: String,
        needle: String,
        replacement: String,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// BLAKE3-hash another operation's bytes. Output is the raw 32-byte digest.
    Hash {
        id: String,
        input: String,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Lowercase-hex encode bytes as ASCII text.
    HexEncode {
        id: String,
        input: String,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Decode lowercase or uppercase hex text into bytes.
    HexDecode {
        id: String,
        input: String,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Reverse byte order.
    Reverse {
        id: String,
        input: String,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Execute a fuel-metered WebAssembly transform stored in the volume.
    ///
    /// The guest ABI is documented in README.md: exported memory, `alloc`, and
    /// `transform`; the packed i64 result is `(output_ptr << 32) | output_len`.
    /// With no `effects`, the guest is importless. Listing paths in `effects`
    /// allows the guest to import `agentfs.read_file` and read exactly those
    /// logical paths (bounded by `max_file_bytes` and a fixed read count);
    /// effectful executions bypass the deterministic-compute memo cache
    /// because their outputs depend on mutable volume state.
    Wasm {
        id: String,
        input: String,
        module: String,
        #[serde(default)]
        worldline: Option<String>,
        #[serde(default)]
        fuel: Option<u64>,
        #[serde(default)]
        max_memory: Option<u64>,
        #[serde(default)]
        max_output: Option<u64>,
        #[serde(default)]
        effects: Vec<String>,
        #[serde(default)]
        max_file_bytes: Option<u64>,
        /// Logical paths the guest may write via `agentfs.write_file`.
        /// Non-empty makes the op a mutation (serialized, staged into the
        /// overlay like `write` ops); writes are provenance-tagged with the
        /// operation id. Bounded cumulatively by `max_write_bytes`.
        #[serde(default)]
        write_effects: Vec<String>,
        #[serde(default)]
        max_write_bytes: Option<u64>,
        /// Allow the guest to import `agentfs.tx` and read the volume's
        /// current journal transaction id, captured when the operation
        /// executes. Like file effects, this bypasses the memo cache.
        #[serde(default)]
        tx: bool,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Query logical volume state. Query results are newline-separated paths when used as bytes.
    Query {
        id: String,
        #[serde(default)]
        worldline: Option<String>,
        #[serde(default)]
        path_contains: Option<String>,
        #[serde(default)]
        tag_key: Option<String>,
        #[serde(default)]
        tag_value: Option<String>,
        #[serde(default)]
        contains: Option<String>,
        #[serde(default)]
        identifier: Option<String>,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Stage a write. It becomes visible to later graph levels and commits in a batch flush.
    Write {
        id: String,
        path: String,
        #[serde(default)]
        worldline: Option<String>,
        #[serde(default)]
        input: Option<String>,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        hex: Option<String>,
        #[serde(default)]
        attrs: BTreeMap<String, String>,
        #[serde(default)]
        provenance: Vec<Provenance>,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Stage a delete. It becomes visible to later graph levels and commits in a batch flush.
    Delete {
        id: String,
        path: String,
        #[serde(default)]
        worldline: Option<String>,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Flush staged writes, then fork a worldline.
    Fork {
        id: String,
        source: String,
        target: String,
        #[serde(default)]
        depends_on: Vec<String>,
    },
    /// Flush staged writes, then merge a worldline.
    Merge {
        id: String,
        source: String,
        target: String,
        #[serde(default = "default_merge_preference")]
        preference: MergePreference,
        #[serde(default)]
        depends_on: Vec<String>,
    },
}

fn default_merge_preference() -> MergePreference {
    MergePreference::Strict
}

impl DagOp {
    fn id(&self) -> &str {
        match self {
            DagOp::Const { id, .. }
            | DagOp::Read { id, .. }
            | DagOp::Slice { id, .. }
            | DagOp::Concat { id, .. }
            | DagOp::Replace { id, .. }
            | DagOp::Hash { id, .. }
            | DagOp::HexEncode { id, .. }
            | DagOp::HexDecode { id, .. }
            | DagOp::Reverse { id, .. }
            | DagOp::Wasm { id, .. }
            | DagOp::Query { id, .. }
            | DagOp::Write { id, .. }
            | DagOp::Delete { id, .. }
            | DagOp::Fork { id, .. }
            | DagOp::Merge { id, .. } => id,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            DagOp::Const { .. } => "const",
            DagOp::Read { .. } => "read",
            DagOp::Slice { .. } => "slice",
            DagOp::Concat { .. } => "concat",
            DagOp::Replace { .. } => "replace",
            DagOp::Hash { .. } => "hash",
            DagOp::HexEncode { .. } => "hex_encode",
            DagOp::HexDecode { .. } => "hex_decode",
            DagOp::Reverse { .. } => "reverse",
            DagOp::Wasm { .. } => "wasm",
            DagOp::Query { .. } => "query",
            DagOp::Write { .. } => "write",
            DagOp::Delete { .. } => "delete",
            DagOp::Fork { .. } => "fork",
            DagOp::Merge { .. } => "merge",
        }
    }

    fn is_pure(&self) -> bool {
        match self {
            DagOp::Wasm { write_effects, .. } => write_effects.is_empty(),
            DagOp::Const { .. }
            | DagOp::Read { .. }
            | DagOp::Slice { .. }
            | DagOp::Concat { .. }
            | DagOp::Replace { .. }
            | DagOp::Hash { .. }
            | DagOp::HexEncode { .. }
            | DagOp::HexDecode { .. }
            | DagOp::Reverse { .. }
            | DagOp::Query { .. } => true,
            _ => false,
        }
    }

    fn dependencies(&self) -> Vec<String> {
        let mut out = Vec::new();
        match self {
            DagOp::Read { depends_on, .. } | DagOp::Query { depends_on, .. } => {
                out.extend(depends_on.iter().cloned())
            }
            DagOp::Slice {
                input, depends_on, ..
            } => {
                out.push(input.clone());
                out.extend(depends_on.iter().cloned());
            }
            DagOp::Concat {
                inputs, depends_on, ..
            } => {
                out.extend(inputs.iter().cloned());
                out.extend(depends_on.iter().cloned());
            }
            DagOp::Replace {
                input, depends_on, ..
            }
            | DagOp::Hash {
                input, depends_on, ..
            }
            | DagOp::HexEncode {
                input, depends_on, ..
            }
            | DagOp::HexDecode {
                input, depends_on, ..
            }
            | DagOp::Reverse {
                input, depends_on, ..
            }
            | DagOp::Wasm {
                input, depends_on, ..
            } => {
                out.push(input.clone());
                out.extend(depends_on.iter().cloned());
            }
            DagOp::Write {
                input, depends_on, ..
            } => {
                if let Some(input) = input {
                    out.push(input.clone());
                }
                out.extend(depends_on.iter().cloned());
            }
            DagOp::Delete { depends_on, .. }
            | DagOp::Fork { depends_on, .. }
            | DagOp::Merge { depends_on, .. } => out.extend(depends_on.iter().cloned()),
            DagOp::Const { .. } => {}
        }
        out
    }
}

/// Above this size, DAG byte values spill to temporary spool files instead
/// of living entirely in memory.
const SPOOL_THRESHOLD: u64 = 1024 * 1024;

/// Per-execution spool directory for large DAG byte values. Files are removed
/// when the execution finishes; blob paths are unique across parallel ops.
struct Spool {
    dir: tempfile::TempDir,
    next: AtomicU64,
}

impl Spool {
    fn new() -> Result<Self> {
        Ok(Self {
            dir: tempfile::tempdir()?,
            next: AtomicU64::new(1),
        })
    }

    fn path(&self) -> PathBuf {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.dir.path().join(format!("blob-{id}"))
    }
}

/// A DAG byte value: either memory-resident (at most `SPOOL_THRESHOLD` bytes)
/// or backed by a spool file for streaming reads, ranges, copies, and writes.
#[derive(Clone, Debug)]
enum Blob {
    Memory(Vec<u8>),
    Spooled { path: PathBuf, len: u64 },
}

impl Blob {
    fn len(&self) -> u64 {
        match self {
            Blob::Memory(bytes) => bytes.len() as u64,
            Blob::Spooled { len, .. } => *len,
        }
    }

    fn from_bytes(spool: &Spool, bytes: Vec<u8>) -> Result<Self> {
        if bytes.len() as u64 <= SPOOL_THRESHOLD {
            return Ok(Blob::Memory(bytes));
        }
        let path = spool.path();
        std::fs::write(&path, &bytes)?;
        Ok(Blob::Spooled {
            len: bytes.len() as u64,
            path,
        })
    }

    fn from_reader(
        spool: &Spool,
        mut reader: impl Read,
        expected_len: Option<u64>,
    ) -> Result<Self> {
        if let Some(len) = expected_len {
            if len <= SPOOL_THRESHOLD {
                let mut bytes = Vec::with_capacity(len as usize);
                reader.read_to_end(&mut bytes)?;
                return Ok(Blob::Memory(bytes));
            }
        }
        let path = spool.path();
        let mut file = std::fs::File::create(&path)?;
        let mut len = 0u64;
        let mut block = vec![0u8; 64 * 1024];
        loop {
            let n = reader.read(&mut block)?;
            if n == 0 {
                break;
            }
            file.write_all(&block[..n])?;
            len += n as u64;
        }
        file.sync_data()?;
        Ok(Blob::Spooled { path, len })
    }

    fn read_all(&self) -> Result<Vec<u8>> {
        match self {
            Blob::Memory(bytes) => Ok(bytes.clone()),
            Blob::Spooled { path, .. } => Ok(std::fs::read(path)?),
        }
    }

    fn read_range(&self, offset: u64, len: u64) -> Result<Vec<u8>> {
        let blob_len = self.len();
        let end = offset.checked_add(len).ok_or(Error::RangeOutOfBounds {
            offset,
            end: u64::MAX,
            len: blob_len,
        })?;
        if end > blob_len {
            return Err(Error::RangeOutOfBounds {
                offset,
                end,
                len: blob_len,
            });
        }
        match self {
            Blob::Memory(bytes) => Ok(bytes[offset as usize..end as usize].to_vec()),
            Blob::Spooled { path, .. } => {
                use std::io::{Read as _, Seek, SeekFrom};
                let mut file = std::fs::File::open(path)?;
                file.seek(SeekFrom::Start(offset))?;
                let mut out = vec![0u8; len as usize];
                file.read_exact(&mut out)?;
                Ok(out)
            }
        }
    }

    fn open_reader(&self) -> Result<Box<dyn Read + Send>> {
        match self {
            Blob::Memory(bytes) => Ok(Box::new(std::io::Cursor::new(bytes.clone()))),
            Blob::Spooled { path, .. } => {
                Ok(Box::new(std::fs::File::open(path).map_err(Error::from)?))
            }
        }
    }

    fn copy_to(&self, out: &mut impl Write) -> std::io::Result<()> {
        match self {
            Blob::Memory(bytes) => out.write_all(bytes),
            Blob::Spooled { path, .. } => {
                let mut file = std::fs::File::open(path)?;
                std::io::copy(&mut file, out)?;
                Ok(())
            }
        }
    }

    fn concat(spool: &Spool, inputs: &[Blob]) -> Result<Self> {
        let total = inputs.iter().map(Blob::len).sum::<u64>();
        if total <= SPOOL_THRESHOLD {
            let mut bytes = Vec::with_capacity(total as usize);
            for input in inputs {
                input.copy_to(&mut bytes)?;
            }
            return Ok(Blob::Memory(bytes));
        }
        let path = spool.path();
        let mut file = std::fs::File::create(&path)?;
        for input in inputs {
            input.copy_to(&mut file)?;
        }
        file.sync_data()?;
        Ok(Blob::Spooled { path, len: total })
    }
}

/// Streaming blob writer that starts in memory and spills to a spool file
/// inside the execution spool directory once output exceeds the threshold.
struct BlobBuilder {
    dir: PathBuf,
    state: BlobBuilderState,
}

enum BlobBuilderState {
    Memory(Vec<u8>),
    Spool {
        path: PathBuf,
        file: std::fs::File,
        len: u64,
    },
}

impl BlobBuilder {
    fn new(dir: &std::path::Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
            state: BlobBuilderState::Memory(Vec::new()),
        }
    }

    fn finish(self) -> Result<Blob> {
        match self.state {
            BlobBuilderState::Memory(bytes) => Ok(Blob::Memory(bytes)),
            BlobBuilderState::Spool { path, file, len } => {
                file.sync_data()?;
                Ok(Blob::Spooled { path, len })
            }
        }
    }

    fn len(&self) -> u64 {
        match &self.state {
            BlobBuilderState::Memory(bytes) => bytes.len() as u64,
            BlobBuilderState::Spool { len, .. } => *len,
        }
    }
}

impl Write for BlobBuilder {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match &mut self.state {
            BlobBuilderState::Memory(bytes) => {
                if bytes.len() as u64 + buf.len() as u64 > SPOOL_THRESHOLD {
                    let path = self.dir.join(format!(
                        "spill-{}-{}",
                        std::process::id(),
                        SPILL_COUNTER.fetch_add(1, Ordering::Relaxed)
                    ));
                    let mut file = std::fs::File::create(&path)?;
                    file.write_all(bytes)?;
                    let len = bytes.len() as u64;
                    file.write_all(buf)?;
                    self.state = BlobBuilderState::Spool {
                        path,
                        file,
                        len: len + buf.len() as u64,
                    };
                    Ok(buf.len())
                } else {
                    bytes.extend_from_slice(buf);
                    Ok(buf.len())
                }
            }
            BlobBuilderState::Spool { file, len, .. } => {
                file.write_all(buf)?;
                *len += buf.len() as u64;
                Ok(buf.len())
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match &mut self.state {
            BlobBuilderState::Memory(_) => Ok(()),
            BlobBuilderState::Spool { file, .. } => file.flush(),
        }
    }
}

static SPILL_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
enum OpValue {
    Empty,
    Bytes(Blob),
    Paths(Vec<String>),
}

impl OpValue {
    fn as_bytes(&self) -> Result<Vec<u8>> {
        match self {
            OpValue::Empty => Ok(Vec::new()),
            OpValue::Bytes(blob) => blob.read_all(),
            OpValue::Paths(paths) => Ok(paths.join("\n").into_bytes()),
        }
    }

    fn len(&self) -> usize {
        match self {
            OpValue::Empty => 0,
            OpValue::Bytes(blob) => blob.len() as usize,
            OpValue::Paths(paths) => paths.len(),
        }
    }
}

#[derive(Clone, Debug)]
enum OverlayEntry {
    Upsert {
        blob: Blob,
        attrs: BTreeMap<String, String>,
        provenance: Vec<Provenance>,
    },
    Delete,
}

type Overlay = BTreeMap<String, BTreeMap<String, OverlayEntry>>;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct DagOperationReport {
    pub id: String,
    pub op: String,
    pub output_units: usize,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct DagReport {
    pub operations: Vec<DagOperationReport>,
    pub transactions: Vec<(String, u64)>,
}

/// Hard bound on operations per submitted graph, checked before execution
/// so an oversized submission is rejected without partial commits.
const MAX_DAG_OPERATIONS: usize = 100_000;
/// Hard bound on canonical graph JSON bytes. The graph is journaled in a
/// `DagExecution` record after execution; bounding it up front keeps that
/// record far below the 512 MiB journal frame cap (whose failure after
/// commits would misreport a successful execution).
const MAX_DAG_GRAPH_BYTES: usize = 64 * 1024 * 1024;

/// Execute a dependency-aware operation graph against a volume.
///
/// Pure operations in each topological level run in parallel. Writes and deletes are
/// staged in a logical overlay; fork/merge flush that overlay as a barrier. Final
/// flushes use one atomic mixed upsert/delete commit per worldline.
pub fn execute_dag(
    volume: &Volume,
    operations: &[DagOp],
    options: WriteOptions,
) -> Result<DagReport> {
    if operations.is_empty() {
        return Err(Error::InvalidDag("operation list is empty".into()));
    }
    if operations.len() > MAX_DAG_OPERATIONS {
        return Err(Error::InvalidDag(format!(
            "operation graph has {} operations; limit is {MAX_DAG_OPERATIONS}",
            operations.len()
        )));
    }
    let graph_bytes = serde_json::to_vec(operations)
        .map_err(|error| Error::InvalidDag(format!("cannot serialize DAG for journal: {error}")))?;
    if graph_bytes.len() > MAX_DAG_GRAPH_BYTES {
        return Err(Error::InvalidDag(format!(
            "operation graph JSON is {} bytes; limit is {MAX_DAG_GRAPH_BYTES}",
            graph_bytes.len()
        )));
    }
    let levels = topological_levels(operations)?;
    let spool = Spool::new()?;
    let mut values: HashMap<String, OpValue> = HashMap::new();
    let mut overlay = Overlay::new();
    let mut transactions = Vec::new();
    let mut reports = Vec::new();

    for level in levels {
        let (pure, mutations): (Vec<usize>, Vec<usize>) = level
            .into_iter()
            .partition(|index| operations[*index].is_pure());

        let pure_results: Vec<(usize, Result<(OpValue, DagOperationReport)>)> = pure
            .par_iter()
            .map(|index| {
                (
                    *index,
                    execute_pure(&operations[*index], volume, &values, &overlay, &spool),
                )
            })
            .collect();
        for (index, result) in pure_results {
            let (value, report) = result?;
            values.insert(operations[index].id().to_string(), value);
            reports.push((index, report));
        }

        for index in mutations {
            let (value, report) = execute_mutation(
                &operations[index],
                volume,
                &values,
                &mut overlay,
                &mut transactions,
                options,
                &spool,
            )?;
            values.insert(operations[index].id().to_string(), value);
            reports.push((index, report));
        }
    }

    flush_overlay(volume, &mut overlay, options, &mut transactions)?;
    reports.sort_by_key(|(index, _)| *index);

    if !volume.is_read_only() {
        let graph_json = serde_json::to_string(operations).map_err(|error| {
            Error::InvalidDag(format!("cannot serialize DAG for journal: {error}"))
        })?;
        let graph_hash = blake3::hash(graph_json.as_bytes()).to_hex().to_string();
        volume.record_dag_execution(
            graph_hash,
            graph_json,
            transactions.clone(),
            options.durability,
        )?;
    }

    Ok(DagReport {
        operations: reports.into_iter().map(|(_, report)| report).collect(),
        transactions,
    })
}

fn topological_levels(operations: &[DagOp]) -> Result<Vec<Vec<usize>>> {
    let mut ids = HashMap::new();
    for (index, op) in operations.iter().enumerate() {
        let id = op.id();
        if id.is_empty() || id.chars().any(char::is_control) {
            return Err(Error::InvalidDag(format!("invalid operation id `{id}`")));
        }
        if ids.insert(id.to_string(), index).is_some() {
            return Err(Error::InvalidDag(format!("duplicate operation id `{id}`")));
        }
    }

    let mut dependencies: Vec<BTreeSet<usize>> = Vec::with_capacity(operations.len());
    let mut dependents: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); operations.len()];
    for (index, op) in operations.iter().enumerate() {
        let mut deps = BTreeSet::new();
        for dependency in op.dependencies() {
            let Some(dep_index) = ids.get(&dependency).copied() else {
                return Err(Error::InvalidDag(format!(
                    "operation `{}` depends on missing operation `{dependency}`",
                    op.id()
                )));
            };
            if dep_index == index {
                return Err(Error::InvalidDag(format!(
                    "operation `{}` depends on itself",
                    op.id()
                )));
            }
            deps.insert(dep_index);
            dependents[dep_index].insert(index);
        }
        dependencies.push(deps);
    }

    validate_mutation_conflicts(operations, &dependencies)?;

    let mut remaining_indegree: Vec<usize> = dependencies.iter().map(BTreeSet::len).collect();
    let mut current: Vec<usize> = remaining_indegree
        .iter()
        .enumerate()
        .filter_map(|(index, degree)| (*degree == 0).then_some(index))
        .collect();
    let mut levels = Vec::new();
    let mut processed = 0usize;

    while processed < operations.len() {
        if current.is_empty() {
            return Err(Error::InvalidDag(
                "dependency graph contains a cycle".into(),
            ));
        }
        processed += current.len();
        levels.push(current.clone());
        let mut next = Vec::new();
        for index in current {
            for dependent in &dependents[index] {
                remaining_indegree[*dependent] -= 1;
                if remaining_indegree[*dependent] == 0 {
                    next.push(*dependent);
                }
            }
        }
        next.sort_unstable();
        next.dedup();
        current = next;
    }

    Ok(levels)
}

fn validate_mutation_conflicts(
    operations: &[DagOp],
    dependencies: &[BTreeSet<usize>],
) -> Result<()> {
    let mut mutations = Vec::new();
    let mut reads = Vec::new();
    let mut queries = Vec::new();
    let mut forks = Vec::new();
    let mut merges = Vec::new();

    for (index, op) in operations.iter().enumerate() {
        match op {
            DagOp::Write {
                path, worldline, ..
            }
            | DagOp::Delete {
                path, worldline, ..
            } => {
                let worldline = worldline_or_main(worldline.as_deref());
                validate_worldline_name(worldline)?;
                mutations.push((index, (worldline.to_string(), normalize_path(path)?)));
            }
            DagOp::Read {
                path, worldline, ..
            } => {
                let worldline = worldline_or_main(worldline.as_deref());
                validate_worldline_name(worldline)?;
                reads.push((index, (worldline.to_string(), normalize_path(path)?)));
            }
            DagOp::Wasm {
                module,
                worldline,
                effects,
                write_effects,
                ..
            } => {
                let worldline = worldline_or_main(worldline.as_deref());
                validate_worldline_name(worldline)?;
                reads.push((index, (worldline.to_string(), normalize_path(module)?)));
                for path in effects {
                    reads.push((index, (worldline.to_string(), normalize_path(path)?)));
                }
                for path in write_effects {
                    mutations.push((index, (worldline.to_string(), normalize_path(path)?)));
                }
            }
            DagOp::Query { worldline, .. } => {
                let worldline = worldline_or_main(worldline.as_deref());
                validate_worldline_name(worldline)?;
                queries.push((index, worldline.to_string()));
            }
            DagOp::Fork { source, target, .. } => {
                validate_worldline_name(source)?;
                validate_worldline_name(target)?;
                forks.push((index, source.clone(), target.clone()));
            }
            DagOp::Merge { source, target, .. } => {
                validate_worldline_name(source)?;
                validate_worldline_name(target)?;
                merges.push((index, source.clone(), target.clone()));
            }
            _ => {}
        }
    }

    let unordered = |left: usize, right: usize| {
        !depends_transitively(dependencies, left, right)
            && !depends_transitively(dependencies, right, left)
    };

    for left in 0..mutations.len() {
        for right in left + 1..mutations.len() {
            let (left_index, left_key) = &mutations[left];
            let (right_index, right_key) = &mutations[right];
            if left_key == right_key && unordered(*left_index, *right_index) {
                return Err(Error::InvalidDag(format!(
                    "operations `{}` and `{}` mutate {}:{} without a dependency ordering",
                    operations[*left_index].id(),
                    operations[*right_index].id(),
                    left_key.0,
                    left_key.1
                )));
            }
        }
    }

    for (read_index, read_key) in &reads {
        for (mutation_index, mutation_key) in &mutations {
            if read_key == mutation_key && unordered(*read_index, *mutation_index) {
                return Err(Error::InvalidDag(format!(
                    "read `{}` and mutation `{}` both touch {}:{} without a dependency ordering",
                    operations[*read_index].id(),
                    operations[*mutation_index].id(),
                    read_key.0,
                    read_key.1
                )));
            }
        }
    }

    for (query_index, query_worldline) in &queries {
        for (mutation_index, (mutation_worldline, _)) in &mutations {
            if query_worldline == mutation_worldline && unordered(*query_index, *mutation_index) {
                return Err(Error::InvalidDag(format!(
                    "query `{}` and mutation `{}` both affect worldline `{query_worldline}` without a dependency ordering",
                    operations[*query_index].id(),
                    operations[*mutation_index].id()
                )));
            }
        }
    }

    // Forks copy an entire namespace and merges read/write entire namespaces, so
    // ordering cannot be inferred from individual paths inside those worldlines.
    for (fork_index, source, target) in &forks {
        for (mutation_index, (worldline, _)) in &mutations {
            if (worldline == source || worldline == target)
                && unordered(*fork_index, *mutation_index)
            {
                return Err(Error::InvalidDag(format!(
                    "mutation `{}` and fork `{}` both affect worldline `{worldline}` without a dependency ordering",
                    operations[*mutation_index].id(),
                    operations[*fork_index].id()
                )));
            }
        }
        for (read_index, (worldline, _)) in &reads {
            if worldline == target && unordered(*fork_index, *read_index) {
                return Err(Error::InvalidDag(format!(
                    "read `{}` and fork `{}` both affect worldline `{worldline}` without a dependency ordering",
                    operations[*read_index].id(),
                    operations[*fork_index].id()
                )));
            }
        }
        for (query_index, worldline) in &queries {
            if worldline == target && unordered(*fork_index, *query_index) {
                return Err(Error::InvalidDag(format!(
                    "query `{}` and fork `{}` both affect worldline `{worldline}` without a dependency ordering",
                    operations[*query_index].id(),
                    operations[*fork_index].id()
                )));
            }
        }
    }

    for (merge_index, source, target) in &merges {
        for (mutation_index, (worldline, _)) in &mutations {
            if (worldline == source || worldline == target)
                && unordered(*merge_index, *mutation_index)
            {
                return Err(Error::InvalidDag(format!(
                    "mutation `{}` and merge `{}` both affect worldline `{worldline}` without a dependency ordering",
                    operations[*mutation_index].id(),
                    operations[*merge_index].id()
                )));
            }
        }
        for (read_index, (worldline, _)) in &reads {
            if worldline == target && unordered(*merge_index, *read_index) {
                return Err(Error::InvalidDag(format!(
                    "read `{}` and merge `{}` both affect worldline `{worldline}` without a dependency ordering",
                    operations[*read_index].id(),
                    operations[*merge_index].id()
                )));
            }
        }
        for (query_index, worldline) in &queries {
            if worldline == target && unordered(*merge_index, *query_index) {
                return Err(Error::InvalidDag(format!(
                    "query `{}` and merge `{}` both affect worldline `{worldline}` without a dependency ordering",
                    operations[*query_index].id(),
                    operations[*merge_index].id()
                )));
            }
        }
    }

    Ok(())
}

fn depends_transitively(dependencies: &[BTreeSet<usize>], index: usize, ancestor: usize) -> bool {
    fn visit(
        dependencies: &[BTreeSet<usize>],
        index: usize,
        ancestor: usize,
        seen: &mut BTreeSet<usize>,
    ) -> bool {
        if !seen.insert(index) {
            return false;
        }
        dependencies[index].iter().any(|dependency| {
            *dependency == ancestor || visit(dependencies, *dependency, ancestor, seen)
        })
    }
    visit(dependencies, index, ancestor, &mut BTreeSet::new())
}

fn execute_pure(
    op: &DagOp,
    volume: &Volume,
    values: &HashMap<String, OpValue>,
    overlay: &Overlay,
    spool: &Spool,
) -> Result<(OpValue, DagOperationReport)> {
    let (value, detail) = match op {
        DagOp::Const { text, hex, .. } => {
            let bytes = literal_bytes(text.as_deref(), hex.as_deref(), None, values)?;
            let blob = Blob::from_bytes(spool, bytes)?;
            (
                OpValue::Bytes(blob.clone()),
                format!("{} bytes", blob.len()),
            )
        }
        DagOp::Read {
            path, worldline, ..
        } => {
            let blob = read_logical_blob(volume, overlay, worldline.as_deref(), path, spool)?;
            (
                OpValue::Bytes(blob.clone()),
                format!("{} bytes", blob.len()),
            )
        }
        DagOp::Slice {
            input, offset, len, ..
        } => {
            let blob = input_blob(input, values, spool)?;
            let end = offset.saturating_add(*len);
            if end > blob.len() {
                return Err(Error::InvalidDag(format!(
                    "slice `{input}` range [{offset}, {end}) exceeds {} bytes",
                    blob.len()
                )));
            }
            let sliced = Blob::from_bytes(spool, blob.read_range(*offset, *len)?)?;
            (
                OpValue::Bytes(sliced.clone()),
                format!("{} bytes", sliced.len()),
            )
        }
        DagOp::Concat { inputs, .. } => {
            let mut blobs = Vec::with_capacity(inputs.len());
            for input in inputs {
                blobs.push(input_blob(input, values, spool)?);
            }
            let blob = Blob::concat(spool, &blobs)?;
            (
                OpValue::Bytes(blob.clone()),
                format!("{} bytes", blob.len()),
            )
        }
        DagOp::Replace {
            input,
            needle,
            replacement,
            ..
        } => {
            if needle.is_empty() {
                return Err(Error::InvalidDag("replace needle cannot be empty".into()));
            }
            let blob = input_blob(input, values, spool)?;
            let mut reader = blob.open_reader()?;
            let needle_bytes = needle.as_bytes();
            let mut out = BlobBuilder::new(spool.dir.path());
            let mut pending: Vec<u8> = Vec::new();
            let mut block = vec![0u8; 64 * 1024];
            loop {
                let n = reader.read(&mut block)?;
                pending.extend_from_slice(&block[..n]);
                let mut consumed = 0usize;
                while let Some(rel) = memchr::memmem::find(&pending[consumed..], needle_bytes) {
                    let hit = consumed + rel;
                    out.write_all(&pending[consumed..hit])?;
                    out.write_all(replacement.as_bytes())?;
                    consumed = hit + needle_bytes.len();
                }
                // Emit the unwritten span up to a needle-length tail that
                // could start a match completed by the next block. Bytes
                // before `consumed` were already emitted by the match loop.
                let retain_from = consumed.max(
                    pending
                        .len()
                        .saturating_sub(needle_bytes.len().saturating_sub(1)),
                );
                if retain_from > consumed {
                    out.write_all(&pending[consumed..retain_from])?;
                }
                if retain_from > 0 {
                    pending.drain(..retain_from);
                }
                if n == 0 {
                    break;
                }
            }
            out.write_all(&pending)?;
            let blob = out.finish()?;
            (
                OpValue::Bytes(blob.clone()),
                format!("{} bytes", blob.len()),
            )
        }
        DagOp::Hash { input, .. } => {
            let blob = input_blob(input, values, spool)?;
            let mut reader = blob.open_reader()?;
            let mut hasher = blake3::Hasher::new();
            let mut block = vec![0u8; 64 * 1024];
            loop {
                let n = reader.read(&mut block)?;
                if n == 0 {
                    break;
                }
                hasher.update(&block[..n]);
            }
            let digest = hasher.finalize().as_bytes().to_vec();
            (OpValue::Bytes(Blob::Memory(digest)), "32 bytes".to_string())
        }
        DagOp::HexEncode { input, .. } => {
            let blob = input_blob(input, values, spool)?;
            let mut reader = blob.open_reader()?;
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut out = BlobBuilder::new(spool.dir.path());
            let mut block = vec![0u8; 32 * 1024];
            let mut encoded_block = vec![0u8; 64 * 1024];
            loop {
                let n = reader.read(&mut block)?;
                if n == 0 {
                    break;
                }
                for (i, byte) in block[..n].iter().enumerate() {
                    encoded_block[2 * i] = HEX[(byte >> 4) as usize];
                    encoded_block[2 * i + 1] = HEX[(byte & 0x0f) as usize];
                }
                out.write_all(&encoded_block[..2 * n])?;
            }
            let len = out.len();
            let blob = out.finish()?;
            (OpValue::Bytes(blob), format!("{len} bytes"))
        }
        DagOp::HexDecode { input, .. } => {
            let blob = input_blob(input, values, spool)?;
            let mut reader = blob.open_reader()?;
            let mut out = BlobBuilder::new(spool.dir.path());
            let mut pending_nibble: Option<u8> = None;
            let mut block = vec![0u8; 64 * 1024];
            loop {
                let n = reader.read(&mut block)?;
                if n == 0 {
                    break;
                }
                let mut decoded: Vec<u8> = Vec::with_capacity(n / 2 + 1);
                for byte in &block[..n] {
                    let digit = (*byte as char)
                        .to_digit(16)
                        .ok_or_else(|| Error::InvalidDag("invalid hex byte".into()))?
                        as u8;
                    match pending_nibble {
                        None => pending_nibble = Some(digit),
                        Some(high) => {
                            decoded.push((high << 4) | digit);
                            pending_nibble = None;
                        }
                    }
                }
                out.write_all(&decoded)?;
            }
            if pending_nibble.is_some() {
                return Err(Error::InvalidDag("hex data has odd length".into()));
            }
            let len = out.len();
            let blob = out.finish()?;
            (OpValue::Bytes(blob), format!("{len} bytes"))
        }
        DagOp::Reverse { input, .. } => {
            let blob = input_blob(input, values, spool)?;
            let reversed = reverse_blob(&blob, spool)?;
            (
                OpValue::Bytes(reversed.clone()),
                format!("{} bytes", reversed.len()),
            )
        }
        DagOp::Wasm { .. } => execute_wasm_op(
            volume,
            overlay as *const Overlay as *mut Overlay,
            values,
            spool,
            op,
        )?,
        DagOp::Query {
            worldline,
            path_contains,
            tag_key,
            tag_value,
            contains,
            identifier,
            limit,
            ..
        } => {
            let hits = query_logical(
                volume,
                overlay,
                worldline_or_main(worldline.as_deref()),
                QueryFilter {
                    path_contains: path_contains.clone(),
                    tag_key: tag_key.clone(),
                    tag_value: tag_value.clone(),
                    contains: contains.clone().map(String::into_bytes),
                    identifier: identifier.clone(),
                    limit: *limit,
                },
            )?;
            let paths: Vec<String> = hits.into_iter().map(|hit| hit.path).collect();
            (
                OpValue::Paths(paths.clone()),
                format!("{} hits", paths.len()),
            )
        }
        other => {
            return Err(Error::InvalidDag(format!(
                "operation `{}` is not pure",
                other.id()
            )))
        }
    };
    let output_units = value.len();
    Ok((
        value,
        DagOperationReport {
            id: op.id().to_string(),
            op: op.kind().to_string(),
            output_units,
            detail,
        },
    ))
}

/// Shared WASM execution for pure (read-effects only) and mutation
/// (write-effects) contexts. `overlay` is a raw pointer because the pure
/// path holds it shared while the mutation path holds it exclusively; the
/// writer trampoline is only installed when `write_effects` is non-empty,
/// which classification guarantees never happens on the pure path.
fn execute_wasm_op(
    volume: &Volume,
    overlay: *mut Overlay,
    values: &HashMap<String, OpValue>,
    spool: &Spool,
    op: &DagOp,
) -> Result<(OpValue, String)> {
    let DagOp::Wasm {
        input,
        module,
        worldline,
        fuel,
        max_memory,
        max_output,
        effects,
        max_file_bytes,
        write_effects,
        max_write_bytes,
        tx,
        ..
    } = op
    else {
        return Err(Error::InvalidDag(format!(
            "operation `{}` is not a wasm operation",
            op.id()
        )));
    };
    let overlay_ref = unsafe { &*overlay };
    let input = input_bytes(input, values)?;
    let module_bytes =
        read_logical_blob(volume, overlay_ref, worldline.as_deref(), module, spool)?.read_all()?;
    let fuel = fuel.unwrap_or(crate::wasm_compute::DEFAULT_FUEL);
    let max_memory = max_memory.unwrap_or(crate::wasm_compute::DEFAULT_MAX_MEMORY as u64);
    let max_output = max_output.unwrap_or(crate::wasm_compute::DEFAULT_MAX_OUTPUT as u64);
    let has_read_effects = !effects.is_empty();
    let has_write_effects = !write_effects.is_empty();
    let (output, cache_detail) = if has_read_effects || has_write_effects || *tx {
        // Outputs depend on mutable volume state: never memoize.
        let worldline_name = worldline_or_main(worldline.as_deref()).to_string();
        let tx_value = if *tx {
            Some(volume.stats(&worldline_name)?.last_tx)
        } else {
            None
        };
        let mut reader_ctx = WasmFileReader {
            volume,
            overlay: overlay as *const Overlay,
            worldline: worldline_name.clone(),
        };
        let mut writer_ctx = WasmFileWriter {
            overlay,
            worldline: worldline_name,
            spool,
            op_id: op.id().to_string(),
        };
        let mut effects_ctx = crate::wasm_compute::EffectsContext::new(
            effects.iter().cloned().collect(),
            max_file_bytes.unwrap_or(16 * 1024 * 1024),
            64,
            wasm_file_reader_trampoline,
            &mut reader_ctx as *mut WasmFileReader as *mut (),
        );
        if has_write_effects {
            effects_ctx = effects_ctx.with_writer(
                write_effects.iter().cloned().collect(),
                max_write_bytes.unwrap_or(16 * 1024 * 1024),
                wasm_file_writer_trampoline,
                &mut writer_ctx as *mut WasmFileWriter as *mut (),
            );
        }
        if let Some(tx_value) = tx_value {
            effects_ctx = effects_ctx.with_tx(tx_value);
        }
        let output = crate::wasm_compute::execute_wasm_transform(
            &module_bytes,
            &input,
            Some(fuel),
            Some(max_memory),
            Some(max_output),
            Some(effects_ctx),
        )?;
        let detail = if has_write_effects {
            "read+write effects, uncached"
        } else if *tx {
            "tx, uncached"
        } else {
            "effects, uncached"
        };
        (output, detail)
    } else if let Some(output) =
        volume.wasm_cache_get(&module_bytes, &input, fuel, max_memory, max_output)
    {
        (output, "memo hit")
    } else {
        let output = crate::wasm_compute::execute_wasm_transform(
            &module_bytes,
            &input,
            Some(fuel),
            Some(max_memory),
            Some(max_output),
            None,
        )?;
        volume.wasm_cache_insert(&module_bytes, &input, fuel, max_memory, max_output, &output)?;
        (output, "memo miss")
    };
    let output_len = output.len();
    Ok((
        OpValue::Bytes(Blob::from_bytes(spool, output)?),
        format!("{output_len} bytes via wasm, {cache_detail}"),
    ))
}

fn execute_mutation(
    op: &DagOp,
    volume: &Volume,
    values: &HashMap<String, OpValue>,
    overlay: &mut Overlay,
    transactions: &mut Vec<(String, u64)>,
    options: WriteOptions,
    spool: &Spool,
) -> Result<(OpValue, DagOperationReport)> {
    match op {
        DagOp::Write {
            path,
            worldline,
            input,
            text,
            hex,
            attrs,
            provenance,
            ..
        } => {
            let worldline = worldline_or_main(worldline.as_deref());
            validate_worldline_name(worldline)?;
            let path = normalize_path(path)?;
            let blob = match input {
                Some(input) => input_blob(input, values, spool)?,
                None => Blob::from_bytes(
                    spool,
                    literal_bytes(text.as_deref(), hex.as_deref(), None, values)?,
                )?,
            };
            let mut provenance = provenance.clone();
            provenance.push(Provenance {
                kind: "agentfs.operation".into(),
                reference: op.id().to_string(),
            });
            if let Some(input) = input {
                provenance.push(Provenance {
                    kind: "agentfs.derived_from".into(),
                    reference: input.clone(),
                });
            }
            overlay.entry(worldline.to_string()).or_default().insert(
                path.clone(),
                OverlayEntry::Upsert {
                    blob: blob.clone(),
                    attrs: attrs.clone(),
                    provenance,
                },
            );
            Ok((OpValue::Bytes(blob), report(op, format!("staged {path}"))))
        }
        DagOp::Delete {
            path, worldline, ..
        } => {
            let worldline = worldline_or_main(worldline.as_deref());
            validate_worldline_name(worldline)?;
            let path = normalize_path(path)?;
            let committed_exists = match volume.stat(worldline, &path) {
                Ok(_) => true,
                Err(Error::FileNotFound(_, _)) => false,
                Err(error) => return Err(error),
            };
            let entries = overlay.entry(worldline.to_string()).or_default();
            match entries.get(&path) {
                Some(OverlayEntry::Upsert { .. }) if !committed_exists => {
                    entries.remove(&path);
                }
                Some(OverlayEntry::Upsert { .. }) => {
                    entries.insert(path.clone(), OverlayEntry::Delete);
                }
                Some(OverlayEntry::Delete) => {
                    return Err(Error::FileNotFound(path.clone(), worldline.into()));
                }
                None => {
                    if !committed_exists {
                        return Err(Error::FileNotFound(path.clone(), worldline.into()));
                    }
                    entries.insert(path.clone(), OverlayEntry::Delete);
                }
            }
            Ok((OpValue::Empty, report(op, format!("staged delete {path}"))))
        }
        DagOp::Fork { source, target, .. } => {
            flush_overlay(volume, overlay, options, transactions)?;
            let tx = volume.fork(source, target)?;
            transactions.push((target.clone(), tx));
            Ok((OpValue::Empty, report(op, format!("forked at tx {tx}"))))
        }
        DagOp::Merge {
            source,
            target,
            preference,
            ..
        } => {
            flush_overlay(volume, overlay, options, transactions)?;
            let merge = volume.merge(source, target, *preference)?;
            let detail = format!(
                "merge tx {:?}, {} conflicts, {} upserts, {} deletes",
                merge.tx,
                merge.conflicts.len(),
                merge.upserts,
                merge.deletes
            );
            if let Some(tx) = merge.tx {
                transactions.push((target.clone(), tx));
            }
            Ok((OpValue::Empty, report(op, detail)))
        }
        DagOp::Wasm { .. } => {
            let (value, detail) = execute_wasm_op(volume, overlay, values, spool, op)?;
            Ok((value, report(op, detail)))
        }
        other => Err(Error::InvalidDag(format!(
            "operation `{}` is not a mutation",
            other.id()
        ))),
    }
}

fn flush_overlay(
    volume: &Volume,
    overlay: &mut Overlay,
    options: WriteOptions,
    transactions: &mut Vec<(String, u64)>,
) -> Result<()> {
    let pending = std::mem::take(overlay);
    // Phase 1: plan batches and open every blob reader. Readers must outlive
    // the streaming commit call, so they stay in this scope.
    type StagedWrite = (String, BTreeMap<String, String>, Vec<Provenance>);
    let mut plan: Vec<(String, Vec<StagedWrite>, Vec<String>)> = Vec::new();
    let mut blobs: Vec<Blob> = Vec::new();
    for (worldline, entries) in pending {
        let mut staged: Vec<(String, BTreeMap<String, String>, Vec<Provenance>)> = Vec::new();
        let mut deletes = Vec::new();
        for (path, entry) in entries {
            match entry {
                OverlayEntry::Upsert {
                    blob,
                    attrs,
                    provenance,
                } => {
                    blobs.push(blob);
                    staged.push((path, attrs, provenance));
                }
                OverlayEntry::Delete => deletes.push(path),
            }
        }
        if staged.is_empty() && deletes.is_empty() {
            continue;
        }
        plan.push((worldline, staged, deletes));
    }
    if plan.is_empty() {
        return Ok(());
    }
    let mut readers: Vec<Box<dyn Read + Send>> = Vec::with_capacity(blobs.len());
    for blob in &blobs {
        readers.push(blob.open_reader()?);
    }
    drop(blobs);

    // Phase 2: build writes borrowing the readers disjointly.
    let mut batches = Vec::with_capacity(plan.len());
    let mut affected_worldlines = Vec::with_capacity(plan.len());
    let mut reader_iter = readers.iter_mut();
    for (worldline, staged, deletes) in plan {
        affected_worldlines.push(worldline.clone());
        let mut writes = Vec::with_capacity(staged.len());
        for (path, attrs, provenance) in staged {
            let reader = reader_iter.next().expect("one reader per staged write");
            let mut write = StreamingWrite::new(path, reader.as_mut());
            write.attrs = attrs;
            write.provenance = provenance;
            writes.push(write);
        }
        batches.push(StreamingWorldlineBatch::new(worldline, writes, deletes));
    }
    if batches.is_empty() {
        return Ok(());
    }
    let tx = volume.commit_streaming_group_with_options(batches, options)?;
    for worldline in affected_worldlines {
        transactions.push((worldline, tx));
    }
    Ok(())
}

fn query_logical(
    volume: &Volume,
    overlay: &Overlay,
    worldline: &str,
    filter: QueryFilter,
) -> Result<Vec<QueryHit>> {
    validate_worldline_name(worldline)?;
    let mut logical: BTreeMap<String, (u64, BTreeMap<String, String>)> = volume
        .list(worldline, "")?
        .into_iter()
        .map(|file| (file.path, (file.size, file.attrs)))
        .collect();

    if let Some(entries) = overlay.get(worldline) {
        for (path, entry) in entries {
            match entry {
                OverlayEntry::Upsert { blob, attrs, .. } => {
                    let mut merged = logical
                        .get(path)
                        .map(|(_, existing)| existing.clone())
                        .unwrap_or_default();
                    merged.extend(attrs.clone());
                    logical.insert(path.clone(), (blob.len(), merged));
                }
                OverlayEntry::Delete => {
                    logical.remove(path);
                }
            }
        }
    }

    let candidates: Vec<(String, u64)> = logical
        .into_iter()
        .filter(|(path, (_, attrs))| {
            if let Some(needle) = &filter.path_contains {
                if !path.contains(needle) {
                    return false;
                }
            }
            if let Some(key) = &filter.tag_key {
                match attrs.get(key) {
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
        .map(|(path, (size, _))| (path, size))
        .collect();

    let results: Vec<Result<Option<QueryHit>>> = candidates
        .par_iter()
        .map(|(path, size)| {
            if let Some(needle) = &filter.contains {
                if needle.is_empty() {
                    return Ok(Some(QueryHit {
                        path: path.clone(),
                        size: *size,
                        score: 1,
                        snippet: None,
                    }));
                }
                // Committed paths stream through the volume's bounded matcher;
                // overlay-staged blobs stream through the same generic
                // matcher over their blob reader (no materialization).
                if !overlay
                    .get(worldline)
                    .is_some_and(|entries| entries.contains_key(path))
                {
                    return Ok(volume.query_contains_path(worldline, path, needle)?.map(
                        |(score, snippet)| QueryHit {
                            path: path.clone(),
                            size: *size,
                            score,
                            snippet: Some(snippet),
                        },
                    ));
                }
                let blob = match overlay.get(worldline).and_then(|entries| entries.get(path)) {
                    Some(OverlayEntry::Upsert { blob, .. }) => blob.clone(),
                    Some(OverlayEntry::Delete) => {
                        return Err(Error::FileNotFound(path.clone(), worldline.into()))
                    }
                    None => {
                        return Ok(volume.query_contains_path(worldline, path, needle)?.map(
                            |(score, snippet)| QueryHit {
                                path: path.clone(),
                                size: *size,
                                score,
                                snippet: Some(snippet),
                            },
                        ));
                    }
                };
                let mut blob_reader = blob.open_reader()?;
                let found = crate::reader::stream_contains(&mut blob_reader, needle)?;
                Ok(found.map(|(score, snippet)| QueryHit {
                    path: path.clone(),
                    size: *size,
                    score,
                    snippet: Some(snippet),
                }))
            } else if let Some(identifier) = &filter.identifier {
                // Mirror Volume::query: identifier is the alternative content
                // matcher when no substring needle is given — dropping it here
                // would return every candidate regardless of content.
                if identifier.len() < 2 {
                    return Ok(None);
                }
                let overlaid = overlay.get(worldline).and_then(|entries| entries.get(path));
                let found = match overlaid {
                    Some(OverlayEntry::Upsert { blob, .. }) => {
                        let mut blob_reader = blob.open_reader()?;
                        crate::reader::stream_identifier_match(
                            &mut blob_reader,
                            identifier.as_bytes(),
                        )?
                    }
                    Some(OverlayEntry::Delete) => {
                        return Err(Error::FileNotFound(path.clone(), worldline.into()))
                    }
                    None => volume.query_identifier_path(worldline, path, identifier)?,
                };
                Ok(found.then_some(QueryHit {
                    path: path.clone(),
                    size: *size,
                    score: 1,
                    snippet: None,
                }))
            } else {
                Ok(Some(QueryHit {
                    path: path.clone(),
                    size: *size,
                    score: 1,
                    snippet: None,
                }))
            }
        })
        .collect();

    let mut hits = Vec::new();
    for result in results {
        if let Some(hit) = result? {
            hits.push(hit);
        }
    }
    hits.sort_by(|left, right| left.path.cmp(&right.path));
    if let Some(limit) = filter.limit {
        hits.truncate(limit);
    }
    Ok(hits)
}

fn read_logical_blob(
    volume: &Volume,
    overlay: &Overlay,
    worldline: Option<&str>,
    path: &str,
    spool: &Spool,
) -> Result<Blob> {
    let worldline = worldline_or_main(worldline);
    validate_worldline_name(worldline)?;
    let path = normalize_path(path)?;
    if let Some(entry) = overlay
        .get(worldline)
        .and_then(|entries| entries.get(&path))
    {
        return match entry {
            OverlayEntry::Upsert { blob, .. } => Ok(blob.clone()),
            OverlayEntry::Delete => Err(Error::FileNotFound(path, worldline.into())),
        };
    }
    let meta = volume.meta(worldline, &path)?;
    let reader = crate::VolumeReader::new(volume, meta.clone());
    Blob::from_reader(spool, reader, Some(meta.size))
}

/// Reader state behind the WASM `agentfs.read_file` trampoline. Lives on
/// the `execute_pure` stack frame for the duration of the synchronous guest
/// execution that uses its pointer.
struct WasmFileReader<'a> {
    volume: &'a Volume,
    overlay: *const Overlay,
    worldline: String,
}

fn wasm_file_reader_trampoline(ctx: *mut (), path: &str) -> Result<Vec<u8>> {
    // SAFETY: `ctx` is the `WasmFileReader` owned by the calling
    // `execute_pure` frame, which outlives the synchronous guest execution.
    let reader = unsafe { &*ctx.cast::<WasmFileReader<'_>>() };
    let overlay = unsafe { &*reader.overlay };
    read_logical_bytes(reader.volume, overlay, Some(&reader.worldline), path)
}

/// Writer state behind the WASM `agentfs.write_file` trampoline. Stages
/// guest writes into the DAG overlay (same provenance discipline as `write`
/// ops) for the atomic flush that follows the graph.
struct WasmFileWriter<'a> {
    overlay: *mut Overlay,
    worldline: String,
    spool: &'a Spool,
    op_id: String,
}

fn wasm_file_writer_trampoline(ctx: *mut (), path: &str, data: &[u8]) -> Result<()> {
    // SAFETY: `ctx` is the `WasmFileWriter` owned by the calling mutation
    // frame, which outlives the synchronous guest execution.
    let writer = unsafe { &mut *ctx.cast::<WasmFileWriter<'_>>() };
    let path = normalize_path(path)?;
    let blob = Blob::from_bytes(writer.spool, data.to_vec())?;
    let overlay = unsafe { &mut *writer.overlay };
    overlay.entry(writer.worldline.clone()).or_default().insert(
        path.clone(),
        OverlayEntry::Upsert {
            blob,
            attrs: BTreeMap::new(),
            provenance: vec![
                Provenance {
                    kind: "agentfs.operation".into(),
                    reference: writer.op_id.clone(),
                },
                Provenance {
                    kind: "agentfs.wasm_write".into(),
                    reference: path,
                },
            ],
        },
    );
    Ok(())
}

fn read_logical_bytes(
    volume: &Volume,
    overlay: &Overlay,
    worldline: Option<&str>,
    path: &str,
) -> Result<Vec<u8>> {
    let worldline = worldline_or_main(worldline);
    validate_worldline_name(worldline)?;
    let path = normalize_path(path)?;
    if let Some(entry) = overlay
        .get(worldline)
        .and_then(|entries| entries.get(&path))
    {
        return match entry {
            OverlayEntry::Upsert { blob, .. } => blob.read_all(),
            OverlayEntry::Delete => Err(Error::FileNotFound(path, worldline.into())),
        };
    }
    volume.get(worldline, &path)
}

fn input_blob(input: &str, values: &HashMap<String, OpValue>, spool: &Spool) -> Result<Blob> {
    match values.get(input) {
        Some(OpValue::Bytes(blob)) => Ok(blob.clone()),
        Some(OpValue::Paths(paths)) => Blob::from_bytes(spool, paths.join("\n").into_bytes()),
        Some(OpValue::Empty) => Ok(Blob::Memory(Vec::new())),
        None => Err(Error::InvalidDag(format!(
            "operation input `{input}` has no value"
        ))),
    }
}

fn input_bytes(input: &str, values: &HashMap<String, OpValue>) -> Result<Vec<u8>> {
    match values.get(input) {
        Some(value) => value.as_bytes(),
        None => Err(Error::InvalidDag(format!(
            "operation input `{input}` has no value"
        ))),
    }
}

fn literal_bytes(
    text: Option<&str>,
    hex: Option<&str>,
    input: Option<&str>,
    values: &HashMap<String, OpValue>,
) -> Result<Vec<u8>> {
    let count = text.is_some() as usize + hex.is_some() as usize + input.is_some() as usize;
    if count != 1 {
        return Err(Error::InvalidDag(format!(
            "exactly one of text, hex, or input is required; got {count}"
        )));
    }
    if let Some(text) = text {
        return Ok(text.as_bytes().to_vec());
    }
    if let Some(hex) = hex {
        return decode_hex(hex);
    }
    input_bytes(input.expect("exactly one input kind"), values)
}

fn decode_hex(hex: &str) -> Result<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return Err(Error::InvalidDag("hex data has odd length".into()));
    }
    let raw = hex.as_bytes();
    let mut out = Vec::with_capacity(raw.len() / 2);
    for pair in raw.chunks(2) {
        // Byte-based (not str slicing) so multibyte UTF-8 input errors
        // instead of panicking on a non-char-boundary split.
        let pair =
            std::str::from_utf8(pair).map_err(|_| Error::InvalidDag("invalid hex byte".into()))?;
        let byte = u8::from_str_radix(pair, 16)
            .map_err(|_| Error::InvalidDag("invalid hex byte".into()))?;
        out.push(byte);
    }
    Ok(out)
}

/// Reverse a blob without materializing spooled inputs: read a spooled file
/// backwards block by block, reversing each block.
fn reverse_blob(blob: &Blob, spool: &Spool) -> Result<Blob> {
    match blob {
        Blob::Memory(bytes) => {
            let mut reversed = bytes.clone();
            reversed.reverse();
            Blob::from_bytes(spool, reversed)
        }
        Blob::Spooled { path, len } => {
            use std::io::{Read as _, Seek, SeekFrom};
            let mut file = std::fs::File::open(path)?;
            let mut out = BlobBuilder::new(spool.dir.path());
            let mut pos = *len;
            let mut block = vec![0u8; 64 * 1024];
            while pos > 0 {
                let chunk = (block.len() as u64).min(pos);
                file.seek(SeekFrom::Start(pos - chunk))?;
                file.read_exact(&mut block[..chunk as usize])?;
                block[..chunk as usize].reverse();
                out.write_all(&block[..chunk as usize])?;
                pos -= chunk;
            }
            out.finish()
        }
    }
}

fn worldline_or_main(worldline: Option<&str>) -> &str {
    worldline.unwrap_or("main")
}

fn report(op: &DagOp, detail: String) -> DagOperationReport {
    DagOperationReport {
        id: op.id().to_string(),
        op: op.kind().to_string(),
        output_units: 0,
        detail,
    }
}
