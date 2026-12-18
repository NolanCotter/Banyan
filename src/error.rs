use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error(
        "invalid virtual path `{0}`: paths must be non-empty and contain no `.` or `..` components"
    )]
    InvalidPath(String),
    #[error(
        "invalid name `{0}`: names must be non-empty and contain no `/` or control characters"
    )]
    InvalidName(String),
    #[error("volume already exists at `{0}`")]
    VolumeExists(String),
    #[error("not an banyan volume at `{0}`")]
    NotVolume(String),
    #[error("volume root `{0}` is not empty")]
    RootNotEmpty(String),
    #[error("volume at `{0}` is already locked by another writable process")]
    VolumeLocked(String),
    #[error("worldline `{0}` was not found")]
    WorldlineNotFound(String),
    #[error("worldline `{0}` already exists")]
    WorldlineExists(String),
    #[error("file `{0}` was not found in worldline `{1}`")]
    FileNotFound(String, String),
    #[error("duplicate virtual path `{0}` in batch")]
    DuplicatePath(String),
    #[error("virtual path `{0}` cannot be both upserted and deleted in one batch")]
    ConflictingBatchPath(String),
    #[error("invalid operation DAG: {0}")]
    InvalidDag(String),
    #[error("sandboxed computation failed: {0}")]
    Compute(String),
    #[error("capability denied: {0}")]
    CapabilityDenied(String),
    #[error("invalid capability token: {0}")]
    InvalidCapabilityToken(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("{0}: {1}")]
    BranchPolicy(String, &'static str, i32),
    #[error("empty write batch")]
    EmptyBatch,
    #[error("volume was opened read-only at a historical transaction")]
    ReadOnly,
    #[error("chunk {0} is missing from the slab index")]
    MissingChunk(String),
    #[error("slab {slab_id} is corrupt at offset {offset}: {reason}")]
    CorruptSlab {
        slab_id: u64,
        offset: u64,
        reason: String,
    },
    #[error("journal is corrupt: {0}")]
    CorruptJournal(String),
    #[error("manifest is corrupt: {0}")]
    CorruptManifest(String),
    #[error("read range [{offset}, {end}) is outside file of length {len}")]
    RangeOutOfBounds { offset: u64, end: u64, len: u64 },
    #[error("checksum mismatch for chunk {0}")]
    ChecksumMismatch(String),
    #[error("object at {path} changed before the mutation committed: expected object {expected}, found {actual:?}")]
    StaleObject {
        path: String,
        expected: u64,
        actual: Option<u64>,
    },
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Bincode(#[from] bincode::Error),
}
