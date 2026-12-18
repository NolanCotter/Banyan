mod capability;
mod chunker;
mod compute_cache;
mod dag;
mod erasure;
mod error;
mod fuse;
mod index;
mod journal;
mod reader;
mod slab;
mod types;
mod uring;
mod volume;
mod wasm_compute;

pub use capability::{Capability, KeySource, ScopedVolume, VolumeOpenOptions};
pub use dag::{execute_dag, DagOp, DagOperationReport, DagReport};
pub use erasure::{erasure_decode, erasure_encode, ErasureCoded, ErasureError};
pub use error::{Error, Result};
pub use fuse::{mount_readonly, mount_writable, AgentFuse};
pub use reader::VolumeReader;
pub use types::{
    BackupReport, ChunkDesc, DagExecutionRecord, DiffEntry, DiffKind, DoctorReport, Durability,
    FileInfo, FileMeta, GcOptions, GcReport, ImmediateChild, MergePreference, MergeReport,
    ObjectExpectation, PhysicalUsage, PromotionReport, Provenance, PruneReport, QueryFilter,
    QueryHit, RepairOptions, RepairReport, ReplicationApplyReport, ReplicationChunk,
    ReplicationCoordinator, ReplicationFrame, ReplicationReport, StreamingWorldlineBatch,
    StreamingWrite, VerifyReport, VolumeStats, WorldlineBatch, WriteFile, WriteOptions, CHUNK_SIZE,
    MAX_CHUNK_SIZE, MIN_CHUNK_SIZE, REPLICATION_FRAME_VERSION,
};
pub use volume::{
    volume_identity_at, BranchLimits, Volume, REPLICATION_FENCED_FILE, VOLUME_ID_FILE,
    VOLUME_ID_FILE_LEN,
};
