use agentfs::{
    execute_dag, volume_identity_at, Capability, DagOp, Durability, MergePreference, Provenance,
    QueryFilter, ReplicationApplyReport, ReplicationCoordinator, ReplicationFrame, StreamingWrite,
    Volume, VolumeOpenOptions, WriteFile, WriteOptions,
};
use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Parser)]
#[command(
    name = "afs",
    version,
    about = "agent-native copy-on-write filesystem prototype"
)]
struct Cli {
    /// Open a read-only historical view at or before this transaction.
    #[arg(long, global = true)]
    at: Option<u64>,
    /// Use an external CRC-protected volume key file instead of an in-volume key.
    #[arg(long, global = true)]
    key_file: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create a new volume in an empty directory.
    Init { volume: PathBuf },
    /// Store one file from a host file or stdin.
    Put {
        volume: PathBuf,
        path: String,
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(long = "attr")]
        attrs: Vec<String>,
        #[arg(long = "provenance")]
        provenance: Vec<String>,
        #[arg(long, default_value = "main")]
        worldline: String,
        #[arg(long)]
        relaxed: bool,
    },
    /// Read a file to a host path or stdout.
    Get {
        volume: PathBuf,
        path: String,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Mount one worldline as a blocking POSIX/FUSE projection (writable
    /// unless --read-only or --at is given).
    Mount {
        volume: PathBuf,
        mountpoint: PathBuf,
        #[arg(long, default_value = "main")]
        worldline: String,
        #[arg(long)]
        read_only: bool,
        /// Synchronously replicate every writable commit to direct remote replica volumes. Repeatable.
        #[arg(long)]
        sync_ssh: Vec<String>,
        /// Acknowledge synchronous writes after this many replicas commit instead of all of them. Must be a majority of the --sync-ssh destinations; lagging replicas catch up at the next mount startup. Defaults to all destinations.
        #[arg(long)]
        sync_ssh_quorum: Option<usize>,
        /// Accept a different replica set than the one recorded on the replicas.
        #[arg(long)]
        adopt_sync_membership: bool,
        /// Remote afs binary used by --sync-ssh.
        #[arg(long, default_value = "afs")]
        sync_remote_afs: String,
        /// Remote external key used by --sync-ssh.
        #[arg(long)]
        sync_remote_key_file: Option<String>,
        #[arg(long)]
        sync_ssh_port: Option<u16>,
        #[arg(long)]
        sync_identity_file: Option<PathBuf>,
    },
    /// Read a byte range to a host path or stdout.
    ReadRange {
        volume: PathBuf,
        path: String,
        #[arg(long)]
        offset: u64,
        #[arg(long)]
        len: u64,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Recursively import a host directory as one or more atomic batch commits.
    Import {
        volume: PathBuf,
        source: PathBuf,
        #[arg(long, default_value = "/")]
        prefix: String,
        #[arg(long, default_value = "main")]
        worldline: String,
        #[arg(long, default_value_t = 256)]
        batch: usize,
        #[arg(long)]
        relaxed: bool,
    },
    /// Export a virtual prefix to a host directory.
    Export {
        volume: PathBuf,
        output: PathBuf,
        #[arg(long, default_value = "/")]
        prefix: String,
        #[arg(long, default_value = "main")]
        worldline: String,
        /// Replace existing host files instead of refusing to overwrite.
        #[arg(long)]
        force: bool,
    },
    /// List files under a virtual prefix.
    Ls {
        volume: PathBuf,
        #[arg(default_value = "")]
        prefix: String,
        #[arg(long, default_value = "main")]
        worldline: String,
        #[arg(long)]
        json: bool,
    },
    /// Show file metadata.
    Stat {
        volume: PathBuf,
        path: String,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Delete files.
    Rm {
        volume: PathBuf,
        paths: Vec<String>,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Set an attribute on a file.
    Tag {
        volume: PathBuf,
        path: String,
        key: String,
        value: String,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Query path, tags, and content in parallel.
    Query {
        volume: PathBuf,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long)]
        contains: Option<String>,
        #[arg(long)]
        identifier: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long, default_value = "main")]
        worldline: String,
        #[arg(long)]
        json: bool,
    },
    /// Execute a dependency-aware operation DAG from JSON.
    Dag {
        volume: PathBuf,
        /// DAG JSON file. Reads stdin when omitted.
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(long)]
        relaxed: bool,
    },
    /// Issue a signed bearer capability token for one worldline.
    IssueToken {
        volume: PathBuf,
        worldline: String,
        /// Grant read and query only. Without this flag a full worldline capability is issued.
        #[arg(long)]
        read_only: bool,
        /// Optional expiration, in seconds from now.
        #[arg(long)]
        expires_in_seconds: Option<u64>,
    },
    /// Revoke a bearer capability token in one journaled transaction.
    RevokeToken { volume: PathBuf, token: String },
    /// Show journaled DAG execution intent records.
    DagHistory { volume: PathBuf },
    /// Create a cheap copy-on-write worldline.
    Fork {
        volume: PathBuf,
        source: String,
        target: String,
    },
    /// List worldlines.
    Worldlines {
        volume: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Diff two worldlines.
    Diff {
        volume: PathBuf,
        left: String,
        right: String,
        #[arg(long)]
        json: bool,
    },
    /// Three-way merge one worldline into another.
    Merge {
        volume: PathBuf,
        source: String,
        target: String,
        #[arg(long, value_enum, default_value_t = MergePref::Strict)]
        prefer: MergePref,
    },
    /// Inspect transaction height, canonical state digest, and lineage without deep verification.
    Inspect { volume: PathBuf },
    /// Volume statistics.
    Stats {
        volume: PathBuf,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Verify every chunk against its content hash.
    Verify { volume: PathBuf },
    /// Claim the next replica writer epoch for synchronous replication fencing.
    #[command(hide = true)]
    ReplicationClaim {
        volume: PathBuf,
        /// Break an active lease (operator-confirmed takeover only).
        #[arg(long)]
        break_lease: bool,
        /// Member of the static replica set this replica belongs to. Repeatable.
        #[arg(long)]
        member: Vec<String>,
        /// Accept a different replica set than the one already recorded.
        #[arg(long)]
        adopt_membership: bool,
        /// Enter the joint C_old,new membership state.
        #[arg(long, conflicts_with = "joint_finalize")]
        joint_begin: bool,
        /// Leave the joint state, committing to the given --member set.
        #[arg(long)]
        joint_finalize: bool,
    },
    /// Renew the current replication lease (remote protocol endpoint).
    #[command(hide = true)]
    ReplicationRenew { volume: PathBuf },
    /// Release the current replication lease (remote protocol endpoint).
    #[command(hide = true)]
    ReplicationRelease { volume: PathBuf },
    /// Run a persistent replication agent on stdin/stdout (remote protocol endpoint).
    #[command(hide = true)]
    ReplicationAgent { volume: PathBuf },
    /// Prepare one bincode replication frame without committing it (remote protocol endpoint).
    #[command(hide = true)]
    ReplicationPrepare {
        volume: PathBuf,
        /// Frame file. Reads stdin when omitted.
        #[arg(long)]
        file: Option<PathBuf>,
    },
    /// Commit the currently prepared replication transaction (remote protocol endpoint).
    #[command(hide = true)]
    ReplicationCommit { volume: PathBuf },
    /// Abort the currently prepared replication transaction (remote protocol endpoint).
    #[command(hide = true)]
    ReplicationAbort { volume: PathBuf },
    /// Print a health report (chunk verification, head transaction, slab
    /// and journal inventory, writer-lock state); exits nonzero if any
    /// chunk fails verification.
    Doctor { volume: PathBuf },
    /// Repair rebuildable state reported by doctor: removes corrupt
    /// derived indexes and manifests (after a fresh checkpoint); with
    /// --reclaim-slabs also removes slab files the chunk index does not
    /// reference. Namespace truth is never rewritten.
    Repair {
        volume: PathBuf,
        /// Also reclaim slab files unreferenced by the chunk index.
        #[arg(long)]
        reclaim_slabs: bool,
    },
    /// Copy live chunks forward and reclaim dead slab space.
    Gc {
        volume: PathBuf,
        /// Rewrite every slab with dead chunks, ignoring live-ratio grading.
        #[arg(long)]
        force: bool,
        /// Also reclaim chunks reachable only from retained history
        /// (time-travel versions and merge bases).
        #[arg(long)]
        reclaim_history: bool,
    },
    /// Create or incrementally update a crash-safe backup volume.
    Backup {
        volume: PathBuf,
        destination: PathBuf,
        /// Coordinate with a live writer through snapshot.lock instead of
        /// requiring the source volume to be closed.
        #[arg(long)]
        live: bool,
    },
    /// Synchronize a volume to a destination replica and verify every chunk.
    /// With --watch, repeat continuously (reopening the source each round so
    /// other writers are only blocked during each sync).
    Replicate {
        volume: PathBuf,
        destination: PathBuf,
        /// Coordinate with a live writer through snapshot.lock instead of
        /// requiring the source volume to be closed.
        #[arg(long)]
        live: bool,
        /// Seconds between sync rounds in watch mode (0 = one-shot).
        #[arg(long, default_value_t = 0)]
        watch: u64,
    },
    /// Replicate over SSH into immutable remote generations, verify the new
    /// generation remotely, then atomically switch the destination symlink.
    /// The source writer is paused only while the remote generation is staged.
    ReplicateSsh {
        volume: PathBuf,
        /// SSH destination in the form [user@]host:/absolute/replica/path.
        destination: String,
        /// Path or command name for afs on the remote host. `$HOME/...` is expanded remotely.
        #[arg(long, default_value = "$HOME/.local/bin/afs")]
        remote_afs: String,
        /// External operator key path on the remote host. Required whenever
        /// --key-file is used locally; `$HOME/...` is expanded remotely.
        #[arg(long)]
        remote_key_file: Option<String>,
        /// SSH port.
        #[arg(long)]
        ssh_port: Option<u16>,
        /// SSH identity file on the local host.
        #[arg(long)]
        identity_file: Option<PathBuf>,
        /// After successful publication, retain only the newest N valid remote
        /// generations. The newly published generation is always preserved;
        /// omitting this option retains every generation.
        #[arg(long)]
        keep_generations: Option<usize>,
        /// Explicitly permit one-time binding to a legacy remote generation
        /// that has no volume.id. Never permits a conflicting volume.id.
        #[arg(long)]
        adopt_unidentified_replica: bool,
        /// Seconds between replication rounds in watch mode (0 = one-shot).
        /// Use --keep-generations to bound rollback storage in long-running watch mode.
        #[arg(long, default_value_t = 0)]
        watch: u64,
    },
    /// Restore the currently published SSH replica generation into a fresh
    /// local volume directory, verifying every chunk before atomic publication.
    RestoreSsh {
        /// SSH replica symlink in the form [user@]host:/absolute/replica/path.
        source: String,
        /// Fresh local destination directory. It must not already exist.
        destination: PathBuf,
        /// Path or command name for afs on the remote host. `$HOME/...` is expanded remotely.
        #[arg(long, default_value = "$HOME/.local/bin/afs")]
        remote_afs: String,
        /// External operator key path on the remote host. Required whenever
        /// --key-file is used locally; `$HOME/...` is expanded remotely.
        #[arg(long)]
        remote_key_file: Option<String>,
        /// SSH port.
        #[arg(long)]
        ssh_port: Option<u16>,
        /// SSH identity file on the local host.
        #[arg(long)]
        identity_file: Option<PathBuf>,
    },
    /// Fence a synchronous replica set and promote its newest
    /// majority-agreed replica into a fresh local primary directory.
    FailoverSsh {
        /// Local path of the old primary volume. It must not be writer-locked.
        volume: PathBuf,
        /// Fresh local directory that will become the new primary.
        target: PathBuf,
        /// Direct synchronous replica volumes in the form
        /// [user@]host:/absolute/replica. Repeatable.
        #[arg(long)]
        replica: Vec<String>,
        /// Path or command name for afs on the remote hosts. `$HOME/...` is expanded remotely.
        #[arg(long, default_value = "$HOME/.local/bin/afs")]
        remote_afs: String,
        /// External operator key path on the remote hosts. Required whenever
        /// --key-file is used locally; `$HOME/...` is expanded remotely.
        #[arg(long)]
        remote_key_file: Option<String>,
        #[arg(long)]
        ssh_port: Option<u16>,
        #[arg(long)]
        identity_file: Option<PathBuf>,
        /// Break an active replica lease. Only use after confirming the
        /// previous primary is dead; otherwise wait for the lease to expire.
        #[arg(long)]
        break_lease: bool,
        /// Accept a different replica set than the one recorded on the replicas.
        #[arg(long)]
        adopt_membership: bool,
    },
    /// Inspect SSH replication health and transaction lag without mutating either side.
    StatusSsh {
        volume: PathBuf,
        /// SSH replica symlink in the form [user@]host:/absolute/replica/path.
        destination: String,
        /// Path or command name for afs on the remote host. `$HOME/...` is expanded remotely.
        #[arg(long, default_value = "$HOME/.local/bin/afs")]
        remote_afs: String,
        /// External operator key path on the remote host. Required whenever
        /// --key-file is used locally; `$HOME/...` is expanded remotely.
        #[arg(long)]
        remote_key_file: Option<String>,
        #[arg(long)]
        ssh_port: Option<u16>,
        #[arg(long)]
        identity_file: Option<PathBuf>,
    },
    /// Inspect synchronous direct replica volumes (heads, digests, leases,
    /// prepared transactions, writer locks) without mutating them.
    StatusSyncSsh {
        volume: PathBuf,
        /// Direct synchronous replica volumes in the form
        /// [user@]host:/absolute/replica. Repeatable.
        #[arg(long)]
        replica: Vec<String>,
        /// Path or command name for afs on the remote hosts. `$HOME/...` is expanded remotely.
        #[arg(long, default_value = "$HOME/.local/bin/afs")]
        remote_afs: String,
        /// External operator key path on the remote hosts. Required whenever
        /// --key-file is used locally; `$HOME/...` is expanded remotely.
        #[arg(long)]
        remote_key_file: Option<String>,
        #[arg(long)]
        ssh_port: Option<u16>,
        #[arg(long)]
        identity_file: Option<PathBuf>,
    },
    /// Split one host file into Reed-Solomon erasure shards
    /// (k data + m parity) with an integrity manifest.
    ErasureEncode {
        input: PathBuf,
        /// Fresh (or empty) shard directory to create.
        output: PathBuf,
        #[arg(long, default_value_t = 4)]
        data: usize,
        #[arg(long, default_value_t = 2)]
        parity: usize,
    },
    /// Reconstruct one host file from any k available shards, verifying
    /// the manifest's BLAKE3 digest before publishing the output.
    ErasureDecode {
        /// Shard directory produced by `erasure-encode`.
        input: PathBuf,
        output: PathBuf,
    },
    /// Spread one directory tree across erasure shard sites
    /// (`site-NN/` directories, k data + m parity), one shard per site.
    ErasureSpread {
        input: PathBuf,
        /// Site base directory expanded into `site-NN` children — a local
        /// path or `[user@]host:/absolute/path`. Omit when passing
        /// explicit `--site` destinations instead.
        output: Option<String>,
        /// Explicit shard site, repeatable in shard order: a local
        /// directory or `[user@]host:/absolute/path` reached over ssh.
        #[arg(long, conflicts_with = "output")]
        site: Vec<String>,
        #[arg(long, default_value_t = 4)]
        data: usize,
        #[arg(long, default_value_t = 2)]
        parity: usize,
        /// SSH port for remote sites.
        #[arg(long)]
        ssh_port: Option<u16>,
        /// SSH identity file for remote sites.
        #[arg(long)]
        ssh_identity: Option<PathBuf>,
        /// Writer identity recorded in the lease and manifests (unique
        /// per process by default).
        #[arg(long)]
        writer: Option<String>,
        /// Writer lease duration in milliseconds (default 120000). A
        /// crashed holder's lease is fair game for takeover once expired.
        #[arg(long)]
        lease_ttl_ms: Option<u64>,
        /// Milliseconds to wait for a contended lease before refusing
        /// (default 300000).
        #[arg(long)]
        lease_wait_ms: Option<u64>,
    },
    /// Reconstruct a spread tree from any k available shard sites,
    /// verifying every file's manifest digest.
    ErasureGather {
        /// `SITE-BASE OUTPUT` — the base is a local directory or
        /// `[user@]host:/absolute/path` containing `site-NN` children —
        /// or just `OUTPUT` when `--site` supplies the sites directly.
        #[arg(num_args = 1..=2, value_name = "PATHS")]
        args: Vec<String>,
        /// Explicit shard site, repeatable in spread order (any subset or
        /// reordering works: `.site-index` markers carry the real index).
        #[arg(long)]
        site: Vec<String>,
        /// SSH port for remote sites.
        #[arg(long)]
        ssh_port: Option<u16>,
        /// SSH identity file for remote sites.
        #[arg(long)]
        ssh_identity: Option<PathBuf>,
    },
    /// Inspect a spread's sites for safe-to-remove residue — shadowed
    /// manifest generations, orphaned shards, expired coordination —
    /// and delete it only when no live writer can still need it.
    ErasurePrune {
        /// `SITE-BASE` — a local directory or `[user@]host:/absolute/path`
        /// containing `site-NN` children. Omit when passing explicit
        /// `--site` destinations instead.
        output: Option<String>,
        /// Explicit shard site, repeatable: a local directory or
        /// `[user@]host:/absolute/path` reached over ssh.
        #[arg(long, conflicts_with = "output")]
        site: Vec<String>,
        /// Actually delete. Default is a dry-run report; refuses while
        /// any live lease or intent exists on any site.
        #[arg(long)]
        apply: bool,
        /// Freeze window for proving expired coordination objects dead
        /// before deleting: match the spread writers' `--lease-ttl-ms`.
        #[arg(long)]
        freeze_ms: Option<u64>,
        /// SSH port for remote sites.
        #[arg(long)]
        ssh_port: Option<u16>,
        /// SSH identity file for remote sites.
        #[arg(long)]
        ssh_identity: Option<PathBuf>,
    },
    /// Promote a verified replica to live, refusing while the source is
    /// still writable by another process.
    Promote {
        replica: PathBuf,
        #[arg(long)]
        source: PathBuf,
    },
    /// Move the volume master key between in-volume storage and an external
    /// key file without changing key material, chunks, or token validity.
    MigrateKey {
        volume: PathBuf,
        /// Move from the external key back into the volume (default moves out).
        #[arg(long)]
        in_volume: bool,
    },
    /// Re-encrypt every chunk under a fresh volume key (old key retired
    /// after the copy-forward rewrite; crash-safe at every step).
    RotateKey { volume: PathBuf },
    /// Explicitly adopt a fresh persistent lineage identity for a legacy
    /// pre-identity volume. Idempotent for already identified volumes.
    AdoptVolumeId { volume: PathBuf },
    /// Write a namespace manifest and rotate the journal.
    Checkpoint { volume: PathBuf },
    /// Discard journal segments fully covered by a checkpoint at or before
    /// TX. Destroys time-travel/ancestry history before TX (recorded in a
    /// durable watermark); requires a checkpoint at or after TX.
    PruneJournal {
        volume: PathBuf,
        #[arg(long)]
        before: u64,
    },
    /// Benchmark batch ingest, parallel reads, query, and optionally host-file baseline.
    Bench {
        volume: PathBuf,
        #[arg(long, default_value_t = 10_000)]
        files: usize,
        #[arg(long, default_value_t = 4096)]
        size: usize,
        #[arg(long)]
        baseline: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum MergePref {
    Strict,
    Source,
    Target,
    Text,
    Json,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let at = cli.at;
    let key_file = cli.key_file.clone();
    let options = key_file
        .as_ref()
        .map(|path| VolumeOpenOptions::external_key_file(path.clone()))
        .unwrap_or_default();
    match cli.command {
        Commands::Init { volume } => {
            Volume::create_with_options(&volume, &options)?;
            println!("initialized {}", volume.display());
        }
        Commands::Put {
            volume,
            path,
            file,
            attrs,
            provenance,
            worldline,
            relaxed,
        } => {
            let parsed_attrs = parse_attrs(&attrs)?;
            let parsed_provenance = parse_provenance(&provenance)?;
            let volume = open_volume(&volume, at, &options)?;
            let tx = if let Some(file) = file {
                if parsed_attrs.is_empty() && parsed_provenance.is_empty() {
                    let mut input = fs::File::open(&file)
                        .with_context(|| format!("opening {}", file.display()))?;
                    volume.put_reader_with_options(
                        &worldline,
                        &path,
                        &mut input,
                        write_options(relaxed),
                    )?
                } else {
                    let mut input = fs::File::open(&file)
                        .with_context(|| format!("opening {}", file.display()))?;
                    let mut write = StreamingWrite::new(path, &mut input);
                    write.attrs = parsed_attrs;
                    write.provenance = parsed_provenance;
                    volume.commit_streaming_batch_with_options(
                        &worldline,
                        vec![write],
                        Vec::new(),
                        write_options(relaxed),
                    )?
                }
            } else {
                let mut input = std::io::stdin().lock();
                let mut write = StreamingWrite::new(path, &mut input);
                write.attrs = parsed_attrs;
                write.provenance = parsed_provenance;
                volume.commit_streaming_batch_with_options(
                    &worldline,
                    vec![write],
                    Vec::new(),
                    write_options(relaxed),
                )?
            };
            println!("tx {tx}");
        }
        Commands::Get {
            volume,
            path,
            out,
            worldline,
        } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let mut reader = volume.open_reader(&worldline, &path)?;
            write_stream_output(out, &mut reader)?;
        }
        Commands::Mount {
            volume,
            mountpoint,
            worldline,
            read_only,
            sync_ssh,
            sync_ssh_quorum,
            adopt_sync_membership,
            sync_remote_afs,
            sync_remote_key_file,
            sync_ssh_port,
            sync_identity_file,
        } => {
            if read_only || at.is_some() {
                if !sync_ssh.is_empty() || sync_ssh_quorum.is_some() {
                    return Err(anyhow!("--sync-ssh requires a writable mount without --at"));
                }
                let volume = if let Some(tx) = at {
                    Volume::open_at_with_options(&volume, tx, &options)?
                } else {
                    Volume::open_read_only_with_options(&volume, &options)?
                };
                agentfs::mount_readonly(std::sync::Arc::new(volume), worldline, &mountpoint)
                    .with_context(|| format!("mounting {}", mountpoint.display()))?;
            } else {
                let volume = std::sync::Arc::new(Volume::open_with_options(&volume, &options)?);
                let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                #[allow(clippy::type_complexity)]
                let mut sync_shutdown: Option<(
                    std::sync::Arc<SshReplicationCoordinator>,
                    std::sync::Arc<std::sync::atomic::AtomicBool>,
                )> = None;
                let mut renewal_handle: Option<std::thread::JoinHandle<()>> = None;
                let mut reintegration_handle: Option<std::thread::JoinHandle<()>> = None;
                if !sync_ssh.is_empty() {
                    let sync_config = SshRestoreConfig {
                        remote_afs: &sync_remote_afs,
                        remote_key_file: sync_remote_key_file.as_deref(),
                        ssh_port: sync_ssh_port,
                        identity_file: sync_identity_file.as_deref(),
                        local_external_key: matches!(
                            options.key_source,
                            agentfs::KeySource::External(_)
                        ),
                    };
                    let unique: std::collections::BTreeSet<_> = sync_ssh.iter().collect();
                    if unique.len() != sync_ssh.len() {
                        return Err(anyhow!(
                            "duplicate --sync-ssh destinations do not provide replication redundancy"
                        ));
                    }
                    let quorum = validate_sync_quorum(sync_ssh.len(), sync_ssh_quorum)?;
                    let allow_catch_up = quorum < sync_ssh.len();
                    // Probe, claim, validate, reconcile, and spawn every
                    // replica in parallel: startup latency is the failover
                    // time an operator waits through, and the per-replica
                    // steps are independent ssh round trips and volume
                    // opens. Classification is unchanged: a replica that
                    // cannot be probed at all is unknown state and may be
                    // skipped as a degraded minority in quorum mode, while
                    // one that answers but is inconsistent is a split-brain
                    // signal and always fails closed.
                    let volume_ref = &volume;
                    let sync_ssh_ref = &sync_ssh;
                    let outcomes = std::thread::scope(|scope| {
                        let workers: Vec<_> = sync_ssh_ref
                            .iter()
                            .map(|destination| {
                                scope.spawn(move || {
                                    if let Err(error) =
                                        probe_sync_replica_transport(destination, sync_config)
                                    {
                                        return ReplicaStartup::Degraded(format!(
                                            "{destination}: {error:#}"
                                        ));
                                    }
                                    match open_reconciled_sync_replica(
                                        volume_ref,
                                        destination,
                                        sync_config,
                                        allow_catch_up,
                                        sync_ssh_ref,
                                        adopt_sync_membership,
                                    ) {
                                        Ok(replica) => ReplicaStartup::Connected(replica),
                                        Err(error) => ReplicaStartup::Fatal(error.context(
                                            format!(
                                                "reachable synchronous replica {destination} failed validation or reconciliation"
                                            ),
                                        )),
                                    }
                                })
                            })
                            .collect();
                        workers
                            .into_iter()
                            .map(|worker| worker.join().expect("replica startup worker panicked"))
                            .collect::<Vec<_>>()
                    });
                    // Outcomes arrive in declaration order, so zipping with
                    // sync_ssh rebuilds the configured replica set exactly.
                    let mut slots: Vec<(String, ReplicaSlot)> = Vec::new();
                    let mut connected: Vec<std::sync::Arc<SshReplicationEndpoint>> = Vec::new();
                    let mut degraded = Vec::new();
                    let mut fatal = Vec::new();
                    for (destination, outcome) in sync_ssh.iter().zip(outcomes) {
                        match outcome {
                            ReplicaStartup::Connected(replica) => {
                                let endpoint = std::sync::Arc::new(replica);
                                connected.push(endpoint.clone());
                                slots.push((destination.clone(), ReplicaSlot::Live(endpoint)));
                            }
                            ReplicaStartup::Degraded(warning) => {
                                degraded.push(warning);
                                slots.push((destination.clone(), ReplicaSlot::Degraded));
                            }
                            ReplicaStartup::Fatal(error) => fatal.push(error),
                        }
                    }
                    if let Some(error) = fatal.into_iter().next() {
                        for endpoint in &connected {
                            endpoint.release_inner();
                        }
                        return Err(error);
                    }
                    if connected.len() < quorum {
                        for endpoint in &connected {
                            endpoint.release_inner();
                        }
                        return Err(anyhow!(
                            "synchronous replication startup connected only {} of {} replicas, below quorum {}: refusing to write without a quorum intersection guarantee (degraded: {})",
                            connected.len(),
                            sync_ssh.len(),
                            quorum,
                            degraded.join("; ")
                        ));
                    }
                    for warning in &degraded {
                        eprintln!(
                            "agentfs: WARNING: synchronous replica unreachable at startup, degraded minority: {warning}"
                        );
                    }
                    let coordinator = std::sync::Arc::new(SshReplicationCoordinator {
                        slots: std::sync::Mutex::new(slots),
                        quorum,
                        fenced: std::sync::atomic::AtomicBool::new(false),
                    });
                    volume.set_replication_coordinator(Some(coordinator.clone()));
                    sync_shutdown = Some((coordinator.clone(), shutdown.clone()));
                    // Keep the writer's leases alive; if renewal cannot reach a
                    // quorum the coordinator fences itself and later writes fail
                    // instead of writing without a fencing guarantee. The loop
                    // wakes frequently so clean unmount is prompt: after the
                    // FUSE session ends, this writer stops renewing and releases
                    // its leases instead of making the next writer wait out the
                    // lease TTL.
                    let renewal_coordinator = coordinator.clone();
                    let renewal_shutdown = shutdown.clone();
                    renewal_handle = Some(std::thread::spawn(move || loop {
                        for _ in 0..40 {
                            if renewal_shutdown.load(std::sync::atomic::Ordering::Relaxed) {
                                return;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(500));
                        }
                        if renewal_shutdown.load(std::sync::atomic::Ordering::Relaxed) {
                            return;
                        }
                        if renewal_coordinator.renew().is_err() {
                            eprintln!(
                                "agentfs: synchronous replication lease renewal failed; further writes will be refused"
                            );
                        }
                    }));
                    // Reintegrate degraded replicas in the background for
                    // the whole life of the mount: a replica that was
                    // unreachable at startup, lost its agent mid-mount, or
                    // fell behind and recovered no longer has to wait for
                    // the next remount before the set regains redundancy.
                    let reintegration_coordinator = coordinator.clone();
                    let reintegration_volume = volume.clone();
                    let reintegration_shutdown = shutdown.clone();
                    let reintegration_destinations = sync_ssh.clone();
                    let reintegration_config = SyncReintegrationConfig {
                        remote_afs: sync_remote_afs.clone(),
                        remote_key_file: sync_remote_key_file.clone(),
                        ssh_port: sync_ssh_port,
                        identity_file: sync_identity_file.clone(),
                        local_external_key: matches!(
                            options.key_source,
                            agentfs::KeySource::External(_)
                        ),
                        membership: sync_ssh.clone(),
                        adopt_membership: adopt_sync_membership,
                    };
                    reintegration_handle = Some(std::thread::spawn(move || {
                        reintegration_loop(
                            reintegration_volume,
                            reintegration_coordinator,
                            reintegration_destinations,
                            reintegration_config,
                            reintegration_shutdown,
                        );
                    }));
                }
                let mount_result = agentfs::mount_writable(volume, worldline, &mountpoint)
                    .with_context(|| format!("mounting {}", mountpoint.display()));
                if let Some((coordinator, shutdown)) = sync_shutdown {
                    // Clean shutdown only: stop renewing and release this
                    // writer's leases so a restart or failover does not wait
                    // out the lease TTL. A crash or kill skips this path,
                    // which is exactly what lease expiry protects.
                    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
                    if let Some(handle) = reintegration_handle.take() {
                        let _ = handle.join();
                    }
                    if let Some(handle) = renewal_handle.take() {
                        // The renewal thread holds the last coordinator Arc
                        // clone; joining it (bounded by the shutdown flag)
                        // lets the endpoint destructors run below instead of
                        // being skipped at process exit, which would leak
                        // the persistent replication agents and the writer
                        // locks they hold on the replicas.
                        let _ = handle.join();
                    }
                    coordinator.release();
                    drop(coordinator);
                }
                mount_result?;
            }
        }
        Commands::ReadRange {
            volume,
            path,
            offset,
            len,
            out,
            worldline,
        } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let data = volume.read_range(&worldline, &path, offset, len)?;
            write_output(out, &data)?;
        }
        Commands::Import {
            volume,
            source,
            prefix,
            worldline,
            batch,
            relaxed,
        } => {
            import_command(
                &volume,
                &source,
                &prefix,
                &worldline,
                batch,
                relaxed,
                VolumeAccess {
                    at,
                    options: &options,
                },
            )?;
        }
        Commands::Export {
            volume,
            output,
            prefix,
            worldline,
            force,
        } => {
            export_command(
                &volume,
                &output,
                &prefix,
                &worldline,
                force,
                VolumeAccess {
                    at,
                    options: &options,
                },
            )?;
        }
        Commands::Ls {
            volume,
            prefix,
            worldline,
            json,
        } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let files = volume.list(&worldline, &prefix)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&files)?);
            } else {
                for file in files {
                    println!("{:>12} tx{:<8} {}", file.size, file.modified_tx, file.path);
                }
            }
        }
        Commands::Stat {
            volume,
            path,
            worldline,
        } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let info = volume.stat(&worldline, &path)?;
            println!("{}", serde_json::to_string_pretty(&info)?);
        }
        Commands::Rm {
            volume,
            paths,
            worldline,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            let tx = volume.delete_batch(&worldline, &paths)?;
            println!("tx {tx}");
        }
        Commands::Tag {
            volume,
            path,
            key,
            value,
            worldline,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            let tx = volume.set_attr(&worldline, &path, key, value)?;
            println!("tx {tx}");
        }
        Commands::Query {
            volume,
            path,
            tag,
            contains,
            identifier,
            limit,
            worldline,
            json,
        } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let (tag_key, tag_value) = parse_tag(tag)?;
            let hits = volume.query(
                &worldline,
                QueryFilter {
                    path_contains: path,
                    tag_key,
                    tag_value,
                    contains: contains.map(|value| value.into_bytes()),
                    identifier,
                    limit,
                },
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&hits)?);
            } else {
                for hit in hits {
                    if let Some(snippet) = hit.snippet {
                        println!(
                            "{}\t{}\t{}",
                            hit.path,
                            hit.score,
                            snippet.replace('\n', " ")
                        );
                    } else {
                        println!("{}\t{}", hit.path, hit.score);
                    }
                }
            }
        }
        Commands::Dag {
            volume,
            file,
            relaxed,
        } => {
            let json = read_dag_json(file.as_deref())?;
            let operations: Vec<DagOp> =
                serde_json::from_slice(&json).context("parsing operation DAG JSON")?;
            let volume = open_volume(&volume, at, &options)?;
            let report = execute_dag(&volume, &operations, write_options(relaxed))?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::IssueToken {
            volume,
            worldline,
            read_only,
            expires_in_seconds,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            let capability = if read_only {
                Capability::read_only(&worldline)
            } else {
                Capability::full(&worldline)
            };
            let expires_at = expires_in_seconds
                .map(|seconds| SystemTime::now() + std::time::Duration::from_secs(seconds));
            println!("{}", volume.issue_token(capability, expires_at)?);
        }
        Commands::RevokeToken { volume, token } => {
            let volume = open_volume(&volume, at, &options)?;
            println!("tx {}", volume.revoke_token(&token)?);
        }
        Commands::DagHistory { volume } => {
            let volume = open_read_volume(&volume, at, &options)?;
            println!("{}", serde_json::to_string_pretty(&volume.dag_history()?)?);
        }
        Commands::Fork {
            volume,
            source,
            target,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            let tx = volume.fork(&source, &target)?;
            println!("tx {tx}");
        }
        Commands::Worldlines { volume, json } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let names = volume.worldlines();
            if json {
                let mut out = Vec::new();
                for name in &names {
                    out.push(serde_json::json!({
                        "worldline": name,
                        "stats": volume.stats(name)?,
                    }));
                }
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                for name in names {
                    println!("{name}");
                }
            }
        }
        Commands::Diff {
            volume,
            left,
            right,
            json,
        } => {
            let volume = open_read_volume(&volume, at, &options)?;
            let diff = volume.diff(&left, &right)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&diff)?);
            } else {
                for entry in diff {
                    println!("{:?}\t{}", entry.kind, entry.path);
                }
            }
        }
        Commands::Merge {
            volume,
            source,
            target,
            prefer,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            let preference = match prefer {
                MergePref::Strict => MergePreference::Strict,
                MergePref::Source => MergePreference::Source,
                MergePref::Target => MergePreference::Target,
                MergePref::Text => MergePreference::Text,
                MergePref::Json => MergePreference::Json,
            };
            let report = volume.merge(&source, &target, preference)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Inspect { volume } => {
            let path = volume.clone();
            let volume = open_read_volume(&volume, at, &options)?;
            let last_tx = volume.head_tx();
            let state_digest = volume.state_digest();
            let prepared = volume.prepared_replication_frame()?;
            drop(volume);
            let writer_locked = if path.join("writer.lock").exists() {
                probe_writer_lock(&path)
            } else {
                Some(false)
            };
            let lease = read_replication_lease(&path)?;
            let report = VolumeInspection {
                last_tx,
                state_digest,
                volume_identity: volume_identity_at(&path)?,
                writer_locked,
                prepared_replication_tx: prepared.as_ref().map(|frame| frame.tx),
                prepared_replication_state_digest: prepared
                    .as_ref()
                    .map(|frame| frame.state_digest.clone()),
                replication_lease_epoch: lease.map(|lease| lease.epoch),
                replication_lease_expires_unix_ms: lease.map(|lease| lease.expires_unix_ms),
                replication_lease_active: lease.map(|lease| now_unix_ms() < lease.expires_unix_ms),
                replication_membership: read_replication_membership(&path)?
                    .map(|membership| membership.effective().to_vec())
                    .unwrap_or_default(),
            };
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Stats { volume, worldline } => {
            let volume = open_read_volume(&volume, at, &options)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&volume.stats(&worldline)?)?
            );
        }
        Commands::Verify { volume } => {
            let volume = open_read_volume(&volume, at, &options)?;
            println!("{}", serde_json::to_string_pretty(&volume.verify()?)?);
        }
        Commands::ReplicationClaim {
            volume,
            break_lease,
            member,
            adopt_membership,
            joint_begin,
            joint_finalize,
        } => {
            let _probe = Volume::open_read_only_with_options(&volume, &options)?;
            let joint = if joint_begin {
                Some(JointPhase::Begin)
            } else if joint_finalize {
                Some(JointPhase::Finalize)
            } else {
                None
            };
            let epoch = claim_replication_epoch_with_joint(
                &volume,
                break_lease,
                &member,
                adopt_membership,
                joint,
            )?;
            println!(
                "{}",
                serde_json::to_string(&serde_json::json!({ "epoch": epoch }))?
            );
        }
        Commands::ReplicationRenew { volume } => {
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes)?;
            let envelope: ReplicationLeaseEnvelope = bincode::deserialize(&bytes)?;
            renew_replication_lease(&volume, envelope.epoch)?;
            println!(
                "{}",
                serde_json::to_string(&serde_json::json!({ "renewed_epoch": envelope.epoch }))?
            );
        }
        Commands::ReplicationRelease { volume } => {
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes)?;
            let envelope: ReplicationLeaseEnvelope = bincode::deserialize(&bytes)?;
            release_replication_lease(&volume, envelope.epoch)?;
            println!(
                "{}",
                serde_json::to_string(&serde_json::json!({ "released_epoch": envelope.epoch }))?
            );
        }
        Commands::ReplicationAgent { volume } => {
            run_replication_agent(&volume, &options)?;
        }
        Commands::ReplicationPrepare { volume, file } => {
            let mut bytes = Vec::new();
            if let Some(file) = file {
                bytes = fs::read(file)?;
            } else {
                std::io::stdin().read_to_end(&mut bytes)?;
            }
            let envelope: ReplicationPrepareEnvelope = bincode::deserialize(&bytes)?;
            let _epoch_lock =
                lock_replication_epoch(&volume, rustix::fs::FlockOperation::LockShared)?;
            validate_replication_epoch(&volume, envelope.epoch)?;
            let volume = open_volume(&volume, at, &options)?;
            let report = volume.prepare_replication_frame(&envelope.frame)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::ReplicationCommit { volume } => {
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes)?;
            let envelope: ReplicationCommitEnvelope = bincode::deserialize(&bytes)?;
            let _epoch_lock =
                lock_replication_epoch(&volume, rustix::fs::FlockOperation::LockShared)?;
            validate_replication_epoch(&volume, envelope.epoch)?;
            let volume = open_volume(&volume, at, &options)?;
            let report = volume.commit_prepared_replication_frame()?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::ReplicationAbort { volume } => {
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes)?;
            let envelope: ReplicationAbortEnvelope = bincode::deserialize(&bytes)?;
            let _epoch_lock =
                lock_replication_epoch(&volume, rustix::fs::FlockOperation::LockShared)?;
            validate_replication_epoch(&volume, envelope.epoch)?;
            let volume = open_volume(&volume, at, &options)?;
            if volume.prepared_replication_frame()?.map(|frame| frame.tx) != Some(envelope.tx) {
                return Err(anyhow!(
                    "prepared replication transaction does not match abort tx {}",
                    envelope.tx
                ));
            }
            let frame = volume.abort_prepared_replication_frame()?;
            println!(
                "{}",
                serde_json::to_string(&serde_json::json!({ "aborted_tx": frame.tx }))?
            );
        }
        Commands::Doctor { volume } => {
            if at.is_some() {
                return Err(anyhow!(
                    "doctor does not accept --at (it reports on the volume head)"
                ));
            }
            let report = doctor_command(&volume, &options)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !report.inner.healthy {
                return Err(anyhow!(
                    "volume is unhealthy: {} bad chunks, {} missing chunk refs, \
                     {} journal gaps, {} corrupt manifests",
                    report.inner.bad_chunks,
                    report.inner.missing_chunk_refs,
                    report.inner.journal_gaps,
                    report.inner.corrupt_manifests
                ));
            }
        }
        Commands::Repair {
            volume,
            reclaim_slabs,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            let report = volume.repair_derived_state(agentfs::RepairOptions { reclaim_slabs })?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Gc {
            volume,
            force,
            reclaim_history,
        } => {
            let volume = open_volume(&volume, at, &options)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&volume.collect_garbage_with_options(
                    agentfs::GcOptions {
                        force,
                        reclaim_history,
                        ..Default::default()
                    }
                )?)?
            );
        }
        Commands::Backup {
            volume,
            destination,
            live,
        } => {
            if live {
                if at.is_some() {
                    return Err(agentfs::Error::InvalidInput(
                        "live backup does not accept --at (it snapshots the coordinated head)"
                            .into(),
                    )
                    .into());
                }
                println!(
                    "{}",
                    serde_json::to_string_pretty(&Volume::backup_live_to_with_options(
                        &volume,
                        &destination,
                        &options
                    )?)?
                );
            } else {
                let volume = open_volume(&volume, at, &options)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&volume.backup_to(&destination)?)?
                );
            }
        }
        Commands::Replicate {
            volume,
            destination,
            live,
            watch,
        } => {
            if at.is_some() {
                return Err(agentfs::Error::InvalidInput(
                    "replicate does not accept --at (replicas track the source head)".into(),
                )
                .into());
            }
            loop {
                let result = if live {
                    Volume::replicate_live_to_with_options(&volume, &destination, &options)
                } else {
                    Volume::open_with_options(&volume, &options)
                        .and_then(|source| source.replicate_to(&destination))
                };
                match result {
                    Ok(report) => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&report).unwrap_or_default()
                        );
                    }
                    Err(error) if watch == 0 => return Err(error.into()),
                    Err(error) => eprintln!("replicate failed: {error}"),
                }
                if watch == 0 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_secs(watch));
            }
        }
        Commands::ReplicateSsh {
            volume,
            destination,
            remote_afs,
            remote_key_file,
            ssh_port,
            identity_file,
            keep_generations,
            adopt_unidentified_replica,
            watch,
        } => {
            if at.is_some() {
                return Err(agentfs::Error::InvalidInput(
                    "replicate-ssh does not accept --at (replicas track the source head)".into(),
                )
                .into());
            }
            loop {
                let result = replicate_ssh_command(
                    &volume,
                    &destination,
                    SshReplicationConfig {
                        remote_afs: &remote_afs,
                        remote_key_file: remote_key_file.as_deref(),
                        ssh_port,
                        identity_file: identity_file.as_deref(),
                        local_external_key: key_file.is_some(),
                        keep_generations,
                        adopt_unidentified_replica,
                    },
                    &options,
                );
                match result {
                    Ok(report) => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&report).unwrap_or_default()
                        );
                    }
                    Err(error) if watch == 0 => return Err(error),
                    Err(error) => eprintln!("replicate-ssh failed: {error}"),
                }
                if watch == 0 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_secs(watch));
            }
        }
        Commands::RestoreSsh {
            source,
            destination,
            remote_afs,
            remote_key_file,
            ssh_port,
            identity_file,
        } => {
            if at.is_some() {
                return Err(agentfs::Error::InvalidInput(
                    "restore-ssh does not accept --at (restores track the published replica head)"
                        .into(),
                )
                .into());
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&restore_ssh_command(
                    &source,
                    &destination,
                    SshRestoreConfig {
                        remote_afs: &remote_afs,
                        remote_key_file: remote_key_file.as_deref(),
                        ssh_port,
                        identity_file: identity_file.as_deref(),
                        local_external_key: key_file.is_some(),
                    },
                    &options,
                )?)?
            );
        }
        Commands::FailoverSsh {
            volume,
            target,
            replica,
            remote_afs,
            remote_key_file,
            ssh_port,
            identity_file,
            break_lease,
            adopt_membership,
        } => {
            if at.is_some() {
                return Err(agentfs::Error::InvalidInput(
                    "failover-ssh does not accept --at (it promotes the agreed replica head)"
                        .into(),
                )
                .into());
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&failover_ssh_command(
                    &volume,
                    &replica,
                    &target,
                    SshRestoreConfig {
                        remote_afs: &remote_afs,
                        remote_key_file: remote_key_file.as_deref(),
                        ssh_port,
                        identity_file: identity_file.as_deref(),
                        local_external_key: key_file.is_some(),
                    },
                    &options,
                    break_lease,
                    adopt_membership,
                )?)?
            );
        }
        Commands::StatusSsh {
            volume,
            destination,
            remote_afs,
            remote_key_file,
            ssh_port,
            identity_file,
        } => {
            let report = status_ssh_command(
                &volume,
                &destination,
                SshRestoreConfig {
                    remote_afs: &remote_afs,
                    remote_key_file: remote_key_file.as_deref(),
                    ssh_port,
                    identity_file: identity_file.as_deref(),
                    local_external_key: key_file.is_some(),
                },
                &options,
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            let writer_risk = report.writer_locked != Some(false);
            if report.published_generation_mutated
                || report.same_height_state_divergent
                || writer_risk
            {
                return Err(anyhow!(
                    "remote replica is not a clean immutable asynchronous copy (published_generation_mutated={}, same_height_state_divergent={}, writer_locked={:?})",
                    report.published_generation_mutated,
                    report.same_height_state_divergent,
                    report.writer_locked
                ));
            }
        }
        Commands::StatusSyncSsh {
            volume,
            replica,
            remote_afs,
            remote_key_file,
            ssh_port,
            identity_file,
        } => {
            let (report, safe) = status_sync_ssh_command(
                &volume,
                &replica,
                SshRestoreConfig {
                    remote_afs: &remote_afs,
                    remote_key_file: remote_key_file.as_deref(),
                    ssh_port,
                    identity_file: identity_file.as_deref(),
                    local_external_key: key_file.is_some(),
                },
                &options,
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !safe {
                return Err(anyhow!(
                    "synchronous replica set is not in a safe state (see report)"
                ));
            }
        }
        Commands::ErasureEncode {
            input,
            output,
            data,
            parity,
        } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&erasure_encode_file(&input, &output, data, parity)?)?
            );
        }
        Commands::ErasureDecode { input, output } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&erasure_decode_file(&input, &output)?)?
            );
        }
        Commands::ErasureSpread {
            input,
            output,
            site,
            data,
            parity,
            ssh_port,
            ssh_identity,
            writer,
            lease_ttl_ms,
            lease_wait_ms,
        } => {
            let sites = match output {
                Some(base) => ErasureSite::parse(&base, ssh_port, ssh_identity.as_deref())?
                    .children(data + parity),
                None => site
                    .iter()
                    .map(|spec| ErasureSite::parse(spec, ssh_port, ssh_identity.as_deref()))
                    .collect::<Result<Vec<_>>>()?,
            };
            let options = ErasureSpreadOptions {
                writer: writer.unwrap_or_else(erasure_writer_id),
                lease_ttl_ms: lease_ttl_ms.unwrap_or(120_000),
                lease_wait_ms: lease_wait_ms.unwrap_or(300_000),
            };
            validate_erasure_writer(&options.writer)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&erasure_spread_opts(
                    &input, &sites, data, parity, &options
                )?)?
            );
        }
        Commands::ErasureGather {
            args,
            site,
            ssh_port,
            ssh_identity,
        } => {
            let sites = if site.is_empty() {
                if args.len() != 2 {
                    return Err(anyhow!(
                        "erasure-gather needs SITE-BASE and OUTPUT, or OUTPUT with --site"
                    ));
                }
                ErasureSite::parse(&args[0], ssh_port, ssh_identity.as_deref())?
                    .list_site_children()?
            } else {
                if args.len() != 1 {
                    return Err(anyhow!("erasure-gather --site takes only OUTPUT"));
                }
                gather_arg_sites(&site, ssh_port, ssh_identity.as_deref())?
            };
            let output = PathBuf::from(args.last().expect("arg count validated"));
            println!(
                "{}",
                serde_json::to_string_pretty(&erasure_gather_sites(&sites, &output)?)?
            );
        }
        Commands::ErasurePrune {
            output,
            site,
            apply,
            freeze_ms,
            ssh_port,
            ssh_identity,
        } => {
            let sites = match output {
                Some(base) => ErasureSite::parse(&base, ssh_port, ssh_identity.as_deref())?
                    .list_site_children()?
                    .into_iter()
                    .flatten()
                    .map(|(_, site)| site)
                    .collect(),
                None => site
                    .iter()
                    .map(|spec| ErasureSite::parse(spec, ssh_port, ssh_identity.as_deref()))
                    .collect::<Result<Vec<_>>>()?,
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&erasure_prune_sites(
                    &sites,
                    apply,
                    freeze_ms.unwrap_or(120_000),
                )?)?
            );
        }
        Commands::Promote { replica, source } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::promote_replica_with_options(
                    &source, &replica, &options
                )?)?
            );
        }
        Commands::PruneJournal { volume, before } => {
            let volume = open_volume(&volume, at, &options)?;
            let removed = volume.prune_journal_before(before)?;
            println!("removed {removed} journal segments before tx {before}");
        }
        Commands::MigrateKey { volume, in_volume } => {
            if in_volume {
                // Moving inward starts from an externally bound volume, so the
                // operator key is required just to open it.
                let volume = open_volume(&volume, at, &options)?;
                volume.migrate_key_to_internal()?;
                println!("key migrated into volume; external file left unchanged");
            } else {
                // Moving outward starts from an internally keyed volume. The
                // --key-file argument names the target key file, not a key the
                // unbound source volume is expected to already use.
                let volume = open_volume(&volume, at, &VolumeOpenOptions::default())?;
                let Some(path) = key_file.as_ref() else {
                    return Err(agentfs::Error::InvalidInput(
                        "migrate-key requires --key-file for the external destination".into(),
                    )
                    .into());
                };
                volume.migrate_key_to_external(path)?;
                println!("key migrated to {}", path.display());
            }
        }
        Commands::RotateKey { volume } => {
            let volume = open_volume(&volume, at, &options)?;
            volume.rotate_encryption_key()?;
            println!("encryption key rotated");
        }
        Commands::AdoptVolumeId { volume } => {
            let volume = open_volume(&volume, at, &options)?;
            let identity = volume.adopt_volume_identity()?;
            println!("volume identity {identity}");
        }
        Commands::Checkpoint { volume } => {
            let volume = open_volume(&volume, at, &options)?;
            let tx = volume.checkpoint()?;
            println!("checkpoint tx {tx}");
        }
        Commands::Bench {
            volume,
            files,
            size,
            baseline,
            json,
        } => {
            let report = bench_command(&volume, files, size, baseline, &options)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print_bench_report(&report);
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct VolumeInspection {
    last_tx: u64,
    state_digest: String,
    volume_identity: Option<String>,
    writer_locked: Option<bool>,
    #[serde(default)]
    prepared_replication_tx: Option<u64>,
    #[serde(default)]
    prepared_replication_state_digest: Option<String>,
    /// Epoch owning the current replica lease, if any.
    #[serde(default)]
    replication_lease_epoch: Option<u64>,
    /// Lease expiry (Unix milliseconds on the replica host's clock).
    #[serde(default)]
    replication_lease_expires_unix_ms: Option<u64>,
    /// Whether the lease had not expired when this report was taken.
    #[serde(default)]
    replication_lease_active: Option<bool>,
    /// Static replica set this replica is bound to, if recorded.
    #[serde(default)]
    replication_membership: Vec<String>,
}

#[derive(Serialize)]
struct DoctorCliReport {
    #[serde(flatten)]
    inner: agentfs::DoctorReport,
    /// Some(true) when a live writer holds the volume lock, Some(false)
    /// when the lock was free, None when it could not be probed.
    writer_locked: Option<bool>,
}

fn doctor_command(path: &Path, options: &VolumeOpenOptions) -> Result<DoctorCliReport> {
    let volume = Volume::open_read_only_with_options(path, options)?;
    let inner = volume.doctor()?;
    drop(volume);
    let writer_locked = probe_writer_lock(path);
    Ok(DoctorCliReport {
        inner,
        writer_locked,
    })
}

fn probe_writer_lock(path: &Path) -> Option<bool> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path.join("writer.lock"))
        .ok()?;
    match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Some(false),
        Err(_) => Some(true),
    }
}

const SSH_REPLICATION_RSYNC_INCLUDE_RULES: [&str; 10] = [
    "--include=/VOLUME",
    "--include=/volume.id",
    "--include=/key.meta",
    "--include=/prune.watermark",
    "--include=/journal/",
    "--include=/journal/????????????????.journal",
    "--include=/manifests/",
    "--include=/manifests/????????????????.manifest",
    "--include=/slabs/",
    "--include=/slabs/????????????????.slab",
];
const SSH_REPLICATION_INTERNAL_KEY_RULES: [&str; 3] = [
    "--include=/capability.key",
    "--include=/capability.key.prev",
    "--include=/capability.key.next",
];
const SSH_REPLICATION_RSYNC_EXCLUDE_RULE: &str = "--exclude=*";

fn ssh_replication_rsync_rules(include_internal_keys: bool) -> Vec<&'static str> {
    let mut rules = SSH_REPLICATION_RSYNC_INCLUDE_RULES.to_vec();
    if include_internal_keys {
        rules.extend(SSH_REPLICATION_INTERNAL_KEY_RULES);
    }
    rules.push(SSH_REPLICATION_RSYNC_EXCLUDE_RULE);
    rules
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SshDestination {
    target: String,
    path: String,
}

#[derive(Clone, Copy)]
struct SshReplicationConfig<'a> {
    remote_afs: &'a str,
    remote_key_file: Option<&'a str>,
    ssh_port: Option<u16>,
    identity_file: Option<&'a Path>,
    local_external_key: bool,
    keep_generations: Option<usize>,
    adopt_unidentified_replica: bool,
}

#[derive(Serialize)]
struct SshReplicationReport {
    target: String,
    destination: String,
    generation_path: String,
    source_last_tx: u64,
    destination_last_tx: u64,
    healthy: bool,
    verified_chunks: usize,
    bad_chunks: usize,
    transfer_seconds: f64,
    verification_seconds: f64,
    pruned_generations: Vec<String>,
    skipped_unchanged: bool,
}

#[derive(Clone, Copy)]
struct SshRestoreConfig<'a> {
    remote_afs: &'a str,
    remote_key_file: Option<&'a str>,
    ssh_port: Option<u16>,
    identity_file: Option<&'a Path>,
    local_external_key: bool,
}

#[derive(Serialize)]
struct SshRestoreReport {
    target: String,
    source_generation: String,
    destination: String,
    last_tx: u64,
    volume_identity: Option<String>,
    state_digest: String,
    healthy: bool,
    verified_chunks: usize,
    bad_chunks: usize,
    transfer_seconds: f64,
    verification_seconds: f64,
}

#[derive(Serialize)]
struct SshStatusReport {
    target: String,
    destination: String,
    generation_path: String,
    published_tx: u64,
    published_generation_mutated: bool,
    writer_locked: Option<bool>,
    source_last_tx: u64,
    replica_last_tx: u64,
    lag_transactions: u64,
    replica_ahead_transactions: u64,
    volume_identity: Option<String>,
    identity_matches_source: bool,
    source_state_digest: String,
    replica_state_digest: String,
    state_matches_source: bool,
    same_height_state_divergent: bool,
    healthy: bool,
    verified_chunks: usize,
    bad_chunks: usize,
}

fn parse_ssh_destination(input: &str) -> Result<SshDestination> {
    let (target, path) = input
        .split_once(':')
        .ok_or_else(|| anyhow!("SSH destination must be [user@]host:/absolute/path"))?;
    if target.is_empty() || target.contains('/') || target.starts_with('-') {
        return Err(anyhow!("SSH destination target must be [user@]host"));
    }
    if target.chars().any(char::is_whitespace) {
        return Err(anyhow!("SSH destination target cannot contain whitespace"));
    }
    let path = path.trim_end_matches('/');
    if path.is_empty() || path == "/" {
        return Err(anyhow!(
            "SSH destination path must be an absolute non-root replica path"
        ));
    }
    if !path.starts_with('/') {
        return Err(anyhow!(
            "SSH destination path must be absolute so generation symlinks are unambiguous"
        ));
    }
    if path.chars().any(char::is_control) || target.chars().any(char::is_control) {
        return Err(anyhow!("SSH destination cannot contain control characters"));
    }
    Ok(SshDestination {
        target: target.to_string(),
        path: path.to_string(),
    })
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn shell_quote_remote(value: &str) -> String {
    if let Some(rest) = value.strip_prefix("$HOME/") {
        // Concatenated shell words: the home expansion happens remotely while
        // the remainder remains fully quoted.
        format!("\"$HOME\"/{}", shell_quote(rest))
    } else {
        shell_quote(value)
    }
}

fn fixed_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .chars()
            .all(|ch| ch.is_ascii_digit() || ('a'..='f').contains(&ch))
}

fn generation_leaf(leaf: &str) -> Option<(u64, u64)> {
    let (tx, sequence) = leaf.split_once('-')?;
    if fixed_hex(tx, 16) && fixed_hex(sequence, 16) {
        Some((
            u64::from_str_radix(tx, 16).ok()?,
            u64::from_str_radix(sequence, 16).ok()?,
        ))
    } else {
        None
    }
}

fn generation_link(base: &str, link: &str) -> Option<u64> {
    let rest = link.strip_prefix(base)?.strip_prefix('/')?;
    generation_leaf(rest).map(|(tx, _)| tx)
}

fn remote_parent(path: &str) -> &str {
    match path.rfind('/') {
        Some(0) | None => "/",
        Some(index) => &path[..index],
    }
}

fn newest_hex_managed_file(directory: &Path, extension: &str) -> Result<Option<String>> {
    if !directory.is_dir() {
        return Ok(None);
    }
    let mut newest: Option<(u64, String)> = None;
    for entry in fs::read_dir(directory)
        .with_context(|| format!("reading managed directory {}", directory.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(hex) = name.strip_suffix(extension) else {
            continue;
        };
        if !fixed_hex(hex, 16) || !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            continue;
        }
        let Ok(id) = u64::from_str_radix(hex, 16) else {
            continue;
        };
        if newest.as_ref().is_none_or(|(current, _)| id > *current) {
            newest = Some((id, name.to_string()));
        }
    }
    Ok(newest.map(|(_, name)| name))
}

fn newest_appendable_replication_files(volume: &Path) -> Result<Vec<String>> {
    let mut files = Vec::new();
    if let Some(name) = newest_hex_managed_file(&volume.join("journal"), ".journal")? {
        files.push(format!("journal/{name}"));
    }
    if let Some(name) = newest_hex_managed_file(&volume.join("slabs"), ".slab")? {
        files.push(format!("slabs/{name}"));
    }
    Ok(files)
}

/// Bound on any single reply a peer command (ssh/rsync) can stream
/// into memory. Replies past the bound keep being drained — so the
/// peer never deadlocks on a full pipe — but are discarded and the
/// call errors: a peer streaming past 256 MiB is hostile or broken,
/// never a legitimate response.
const MAX_PEER_REPLY_BYTES: u64 = 256 << 20;

/// Pipe-activity bounds for remote exchanges. A stalled endpoint
/// produces no bytes at all, so byte caps alone cannot bound an
/// exchange: `REMOTE_STALL_TIMEOUT` kills a child that has moved
/// nothing in either direction for two minutes; `REMOTE_HARD_TIMEOUT`
/// is the absolute ceiling for coordination reads/listings (replies of
/// bounded size — a trickling endpoint must not hold one open forever).
/// Bulk transfers get no hard cap: a legitimate multi-GiB upload can
/// outlast any fixed deadline and only its progress is attestable.
const REMOTE_STALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
const REMOTE_HARD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

/// Drain `pipe` fully on a side thread, retaining only the first
/// `cap` bytes. Draining never stops early — a full pipe blocks the
/// peer mid-reply — so neither stream can deadlock the exchange, and
/// retained memory stays bounded no matter how much the peer writes.
/// Every byte read bumps `progress`: liveness of the exchange is
/// measured by traffic, not elapsed time.
fn drain_pipe_bounded(
    mut pipe: impl Read + Send + 'static,
    cap: u64,
    progress: std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> std::thread::JoinHandle<(Vec<u8>, bool)> {
    std::thread::spawn(move || {
        let mut retained = Vec::new();
        let mut truncated = false;
        let mut chunk = [0u8; 8192];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    progress.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                    let room = cap.saturating_sub(retained.len() as u64) as usize;
                    if room > 0 {
                        retained.extend_from_slice(&chunk[..n.min(room)]);
                    }
                    if n > room {
                        truncated = true;
                    }
                }
            }
        }
        (retained, truncated)
    })
}

/// Poll a spawned child to exit while its pipes drain on side threads.
/// Byte caps alone cannot bound an exchange — a peer that stops
/// answering produces no traffic — so liveness is judged by `progress`
/// (bytes moved in either direction): no progress for `stall`, or
/// `hard` total elapsed, kills the child under the caller's own
/// ownership (no pid-reuse hazard), which closes its pipes and ends
/// the drains. Returns `(status, timed_out)`.
fn wait_on_progress(
    child: &mut std::process::Child,
    progress: &std::sync::Arc<std::sync::atomic::AtomicU64>,
    stall: std::time::Duration,
    hard: Option<std::time::Duration>,
    context: &str,
) -> Result<(std::process::ExitStatus, bool)> {
    let start = Instant::now();
    let mut last_progress = progress.load(std::sync::atomic::Ordering::Relaxed);
    let mut last_move = start;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok((status, false)),
            Ok(None) => {}
            Err(error) => return Err(error).with_context(|| format!("waiting for {context}")),
        }
        let now = Instant::now();
        let moved = progress.load(std::sync::atomic::Ordering::Relaxed);
        if moved != last_progress {
            last_progress = moved;
            last_move = now;
        }
        let stalled = now.duration_since(last_move) >= stall;
        let expired = hard.is_some_and(|limit| now.duration_since(start) >= limit);
        if stalled || expired {
            let _ = child.kill();
            let status = child
                .wait()
                .with_context(|| format!("reaping timed-out {context}"))?;
            return Ok((status, true));
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

/// Spawn `command` and collect its reply with bounded memory: both
/// pipes drain concurrently, stdout retaining `cap` bytes, stderr the
/// error-message head. A truncated stdout reply is an error even when
/// the child exits successfully — the content cannot be trusted.
fn spawn_output_bounded(
    command: &mut Command,
    context: &str,
    cap: u64,
) -> Result<std::process::Output> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("launching {context}"))?;
    let progress = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let stdout_drain = drain_pipe_bounded(
        child.stdout.take().expect("piped stdout"),
        cap,
        progress.clone(),
    );
    let stderr_drain = drain_pipe_bounded(
        child.stderr.take().expect("piped stderr"),
        64 * 1024,
        progress.clone(),
    );
    let (status, timed_out) =
        wait_on_progress(&mut child, &progress, REMOTE_STALL_TIMEOUT, None, context)?;
    let (stdout, truncated) = stdout_drain.join().unwrap_or_default();
    let (stderr, _) = stderr_drain.join().unwrap_or_default();
    if timed_out {
        return Err(anyhow!(
            "{context}: endpoint stalled — no reply activity for {}s",
            REMOTE_STALL_TIMEOUT.as_secs()
        ));
    }
    if truncated {
        return Err(anyhow!(
            "{context} reply exceeded {cap} bytes — refusing to trust a truncated response"
        ));
    }
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

fn run_output(command: &mut Command, context: &str) -> Result<std::process::Output> {
    let output = spawn_output_bounded(command, context, MAX_PEER_REPLY_BYTES)?;
    if output.status.success() {
        return Ok(output);
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = stderr.trim().chars().take(1600).collect::<String>();
    let stdout = stdout.trim().chars().take(800).collect::<String>();
    Err(anyhow!(
        "{context} failed with status {}: {}{}{}",
        output.status,
        stderr,
        if stdout.is_empty() { "" } else { "; stdout: " },
        stdout
    ))
}

fn run_stdin_output(
    command: &mut Command,
    payload: &[u8],
    context: &str,
) -> Result<std::process::Output> {
    run_stdin_output_capped(command, payload, context, MAX_PEER_REPLY_BYTES)
}

/// `run_stdin_output` with a hard bound on collected reply bytes: the
/// pipes drain on side threads (discarding past the cap) so a peer that
/// floods either stream mid-upload can neither deadlock the exchange
/// nor grow memory without bound — `wait_with_output` buffers both
/// pipes to their true ends, and the remote end of an object upload is
/// a trust boundary that may stream forever.
fn run_stdin_output_capped(
    command: &mut Command,
    payload: &[u8],
    context: &str,
    cap: u64,
) -> Result<std::process::Output> {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("launching {context}"))?;
    let progress = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let stdout_drain = drain_pipe_bounded(
        child.stdout.take().expect("piped stdout"),
        cap,
        progress.clone(),
    );
    let stderr_drain = drain_pipe_bounded(
        child.stderr.take().expect("piped stderr"),
        64 * 1024,
        progress.clone(),
    );
    // The payload write goes on its own thread: a peer that stops
    // reading stdin mid-upload must not hold the exchange — bytes out
    // count toward the same liveness progress as bytes in.
    let payload = payload.to_vec();
    let stdin_progress = progress.clone();
    let mut stdin_pipe = child.stdin.take().expect("piped stdin");
    let stdin_writer = std::thread::spawn(move || {
        let mut written = 0usize;
        while written < payload.len() {
            match stdin_pipe.write(&payload[written..]) {
                Ok(0) => break,
                Ok(n) => {
                    written += n;
                    stdin_progress.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    drop(stdin_pipe);
                    return Err(error);
                }
            }
        }
        drop(stdin_pipe);
        Ok(())
    });
    let (status, timed_out) =
        wait_on_progress(&mut child, &progress, REMOTE_STALL_TIMEOUT, None, context)?;
    let write_result = stdin_writer
        .join()
        .unwrap_or_else(|_| Err(std::io::Error::other("stdin writer thread died")));
    let (stdout, truncated) = stdout_drain.join().unwrap_or_default();
    let (stderr, _) = stderr_drain.join().unwrap_or_default();
    if timed_out {
        return Err(anyhow!(
            "{context}: endpoint stalled — no exchange activity for {}s",
            REMOTE_STALL_TIMEOUT.as_secs()
        ));
    }
    write_result.with_context(|| format!("writing {context} input"))?;
    if truncated {
        return Err(anyhow!(
            "{context} reply exceeded {cap} bytes — refusing to trust a truncated response"
        ));
    }
    let output = std::process::Output {
        status,
        stdout,
        stderr,
    };
    if output.status.success() {
        return Ok(output);
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    Err(anyhow!(
        "{context} failed with status {}: {}{}{}",
        output.status,
        stderr.trim().chars().take(1600).collect::<String>(),
        if stdout.is_empty() { "" } else { "; stdout: " },
        stdout.trim().chars().take(800).collect::<String>()
    ))
}

fn ssh_command(
    target: &str,
    port: Option<u16>,
    identity_file: Option<&Path>,
    script: &str,
) -> Command {
    ssh_command_inner(target, port, identity_file, script, None)
}

fn ssh_control_command(
    target: &str,
    port: Option<u16>,
    identity_file: Option<&Path>,
    script: &str,
    control_path: &Path,
) -> Command {
    ssh_command_inner(target, port, identity_file, script, Some(control_path))
}

fn ssh_command_inner(
    target: &str,
    port: Option<u16>,
    identity_file: Option<&Path>,
    script: &str,
    control_path: Option<&Path>,
) -> Command {
    let mut command = Command::new("ssh");
    command
        .arg("-o")
        .arg("BatchMode=yes")
        .arg("-o")
        .arg("ConnectTimeout=10")
        .arg("-o")
        .arg("ServerAliveInterval=15")
        .arg("-o")
        .arg("ServerAliveCountMax=3");
    if let Some(control_path) = control_path {
        command
            .arg("-o")
            .arg("ControlMaster=auto")
            .arg("-o")
            .arg("ControlPersist=10m")
            .arg("-o")
            .arg(format!("ControlPath={}", control_path.display()));
    }
    if let Some(port) = port {
        command.arg("-p").arg(port.to_string());
    }
    if let Some(identity) = identity_file {
        command.arg("-i").arg(identity);
    }
    command.arg(target).arg(script);
    command
}

#[derive(Serialize, Deserialize)]
struct ReplicationPrepareEnvelope {
    epoch: u64,
    frame: ReplicationFrame,
}

#[derive(Serialize, Deserialize)]
struct ReplicationCommitEnvelope {
    epoch: u64,
    tx: u64,
}

#[derive(Serialize, Deserialize)]
struct ReplicationAbortEnvelope {
    epoch: u64,
    tx: u64,
}

#[derive(Serialize, Deserialize)]
struct ReplicationLeaseEnvelope {
    epoch: u64,
}

/// Persistent replication-agent protocol. One length-prefixed bincode frame
/// per message: an 8-byte little-endian length followed by the payload. The
/// agent keeps the replica volume open for the whole mount, so a replicated
/// transaction costs one round trip instead of a process spawn plus a full
/// volume open and journal scan.
#[derive(Serialize, Deserialize)]
enum ReplicationAgentRequest {
    Prepare { epoch: u64, frame: ReplicationFrame },
    Commit { epoch: u64, tx: u64 },
    Abort { epoch: u64, tx: u64 },
    Renew { epoch: u64 },
}

#[derive(Serialize, Deserialize)]
enum ReplicationAgentResponse {
    Ready { head_tx: u64 },
    Prepare(Result<ReplicationApplyReport, String>),
    Commit(Result<ReplicationApplyReport, String>),
    Abort(Result<u64, String>),
    Renew(Result<(), String>),
}

fn write_agent_frame<T: Serialize>(writer: &mut impl Write, value: &T) -> Result<()> {
    let payload = bincode::serialize(value)?;
    writer.write_all(&(payload.len() as u64).to_le_bytes())?;
    writer.write_all(&payload)?;
    writer.flush()?;
    Ok(())
}

fn read_agent_frame<T: for<'de> Deserialize<'de>>(reader: &mut impl Read) -> Result<T> {
    let mut len_bytes = [0u8; 8];
    reader.read_exact(&mut len_bytes)?;
    let len = u64::from_le_bytes(len_bytes);
    if len > (1u64 << 32) {
        return Err(anyhow!(
            "replication agent frame length {len} is implausible"
        ));
    }
    let mut payload = vec![0u8; len as usize];
    reader.read_exact(&mut payload)?;
    Ok(bincode::deserialize(&payload)?)
}

fn replication_agent_prepare(
    path: &Path,
    volume: &Volume,
    epoch: u64,
    frame: &ReplicationFrame,
) -> Result<ReplicationApplyReport> {
    let _epoch_lock = lock_replication_epoch(path, rustix::fs::FlockOperation::LockShared)?;
    validate_replication_epoch(path, epoch)?;
    Ok(volume.prepare_replication_frame(frame)?)
}

fn replication_agent_commit(
    path: &Path,
    volume: &Volume,
    epoch: u64,
    tx: u64,
) -> Result<ReplicationApplyReport> {
    let _epoch_lock = lock_replication_epoch(path, rustix::fs::FlockOperation::LockShared)?;
    validate_replication_epoch(path, epoch)?;
    if volume.prepared_replication_frame()?.map(|frame| frame.tx) != Some(tx) {
        return Err(anyhow!(
            "prepared replication transaction does not match commit tx {tx}"
        ));
    }
    Ok(volume.commit_prepared_replication_frame()?)
}

fn replication_agent_abort(path: &Path, volume: &Volume, epoch: u64, tx: u64) -> Result<u64> {
    let _epoch_lock = lock_replication_epoch(path, rustix::fs::FlockOperation::LockShared)?;
    validate_replication_epoch(path, epoch)?;
    if volume.prepared_replication_frame()?.map(|frame| frame.tx) != Some(tx) {
        return Err(anyhow!(
            "prepared replication transaction does not match abort tx {tx}"
        ));
    }
    Ok(volume.abort_prepared_replication_frame()?.tx)
}

/// Persistent replication agent loop. The volume is opened once and the
/// writer lock is held for the process lifetime: no local writer or stray
/// one-shot endpoint can interleave with this writer's replication stream,
/// and every transaction avoids a process spawn plus full volume open and
/// journal scan. EOF or a broken pipe ends the loop quietly.
fn run_replication_agent(path: &Path, options: &VolumeOpenOptions) -> Result<()> {
    let volume = open_volume(path, None, options)?;
    let mut stdin = std::io::stdin().lock();
    let mut stdout = std::io::stdout().lock();
    write_agent_frame(
        &mut stdout,
        &ReplicationAgentResponse::Ready {
            head_tx: volume.head_tx(),
        },
    )?;
    loop {
        let request: ReplicationAgentRequest = match read_agent_frame(&mut stdin) {
            Ok(request) => request,
            Err(_) => return Ok(()),
        };
        let response = match request {
            ReplicationAgentRequest::Prepare { epoch, frame } => ReplicationAgentResponse::Prepare(
                replication_agent_prepare(path, &volume, epoch, &frame)
                    .map_err(|error| format!("{error:#}")),
            ),
            ReplicationAgentRequest::Commit { epoch, tx } => ReplicationAgentResponse::Commit(
                replication_agent_commit(path, &volume, epoch, tx)
                    .map_err(|error| format!("{error:#}")),
            ),
            ReplicationAgentRequest::Abort { epoch, tx } => ReplicationAgentResponse::Abort(
                replication_agent_abort(path, &volume, epoch, tx)
                    .map_err(|error| format!("{error:#}")),
            ),
            ReplicationAgentRequest::Renew { epoch } => ReplicationAgentResponse::Renew(
                renew_replication_lease(path, epoch).map_err(|error| format!("{error:#}")),
            ),
        };
        if write_agent_frame(&mut stdout, &response).is_err() {
            return Ok(());
        }
    }
}

/// Local end of one persistent replication-agent connection.
struct ReplicationAgentProcess {
    child: std::process::Child,
    stdin: std::process::ChildStdin,
    stdout: std::io::BufReader<std::process::ChildStdout>,
}

impl ReplicationAgentProcess {
    fn request(&mut self, request: &ReplicationAgentRequest) -> Result<ReplicationAgentResponse> {
        write_agent_frame(&mut self.stdin, request).context("sending replication agent request")?;
        read_agent_frame(&mut self.stdout).context("reading replication agent response")
    }
}

impl Drop for ReplicationAgentProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Write-phase operations dispatched to one per-endpoint worker thread.
/// The worker owns the replication-agent connection and executes operations
/// strictly in queue order, so a slow replica can fall arbitrarily behind
/// in time without ever observing out-of-order transactions. Replies for
/// one transaction share a single channel: the write path only needs a
/// quorum of interchangeable successes, not per-endpoint attribution.
impl EndpointOp {
    /// Approximate heap footprint of the queued operation: the frame
    /// payloads dominate everything else. Used for the per-endpoint byte
    /// budget, not for exact accounting.
    fn queued_bytes(&self) -> usize {
        match self {
            EndpointOp::Prepare { frame, .. } => {
                frame.event.len()
                    + frame
                        .chunks
                        .iter()
                        .map(|chunk| chunk.payload.len())
                        .sum::<usize>()
                    + 256
            }
            _ => 256,
        }
    }
}

enum EndpointOp {
    Prepare {
        frame: ReplicationFrame,
        reply: std::sync::mpsc::Sender<Result<()>>,
    },
    Commit {
        tx: u64,
        reply: std::sync::mpsc::Sender<Result<()>>,
    },
    Abort {
        tx: u64,
        reply: std::sync::mpsc::Sender<Result<()>>,
    },
    Renew {
        reply: std::sync::mpsc::Sender<Result<()>>,
    },
}

/// Operations an endpoint worker may queue behind before the write path
/// stops offering new work. A full queue means the endpoint missed whole
/// transactions; contiguity then makes every later prepare fail until the
/// replica is caught up at the next mount startup, so the bound only
/// controls memory, not correctness.
/// Queue depth in operations. Count bounds small transactional work while
/// the byte budget below bounds memory: 256 operations is meaningful lag
/// tolerance for a transiently slow replica (network blips, restart
/// storms), and replicas that are persistently slower than the write rate
/// degrade and reintegrate later regardless of depth.
const ENDPOINT_QUEUE_DEPTH: usize = 256;
/// Per-endpoint cap on frame payload bytes in flight. This is the real
/// memory bound: worst-case frames carry up to the 16 MiB transaction
/// write cap each, so a pure count bound either tolerates too little lag
/// or risks too much memory. 64 MiB per endpoint absorbs several
/// maximum-sized transactions plus long runs of ordinary ones.
const ENDPOINT_QUEUE_MAX_BYTES: usize = 64 * 1024 * 1024;

fn read_replication_epoch(path: &Path) -> Result<Option<u64>> {
    let epoch_path = path.join("replication.epoch");
    match fs::symlink_metadata(&epoch_path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.file_type().is_file() => {
            return Err(anyhow!("replication epoch file is not a regular file"));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let bytes = fs::read(&epoch_path)?;
    let text = std::str::from_utf8(&bytes).context("replication epoch is not UTF-8")?;
    let epoch = text
        .strip_suffix('\n')
        .unwrap_or(text)
        .parse::<u64>()
        .context("replication epoch is malformed")?;
    Ok(Some(epoch))
}

fn replication_epoch_lock(path: &Path) -> Result<fs::File> {
    Ok(fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("replication.epoch.lock"))?)
}

fn lock_replication_epoch(path: &Path, operation: rustix::fs::FlockOperation) -> Result<fs::File> {
    let lock = replication_epoch_lock(path)?;
    rustix::fs::flock(&lock, operation)
        .map_err(|error| anyhow!("locking replication epoch failed: {error}"))?;
    Ok(lock)
}

/// Lease lifetime for a claimed replication epoch. A claim cannot be
/// superseded by another writer while its lease is valid (unless the
/// claim explicitly breaks the lease, an operator-confirmed action).
const REPLICATION_LEASE_TTL: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReplicationLease {
    epoch: u64,
    expires_unix_ms: u64,
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn read_replication_lease(path: &Path) -> Result<Option<ReplicationLease>> {
    let lease_path = path.join("replication.lease");
    match fs::symlink_metadata(&lease_path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.file_type().is_file() => {
            return Err(anyhow!("replication lease file is not a regular file"));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let bytes = fs::read(&lease_path)?;
    let text = std::str::from_utf8(&bytes).context("replication lease is not UTF-8")?;
    let mut lines = text.lines();
    let epoch = lines
        .next()
        .context("replication lease is empty")?
        .parse::<u64>()
        .context("replication lease epoch is malformed")?;
    let expires_unix_ms = lines
        .next()
        .context("replication lease has no expiry")?
        .parse::<u64>()
        .context("replication lease expiry is malformed")?;
    if lines.next().is_some() {
        return Err(anyhow!("replication lease has trailing data"));
    }
    Ok(Some(ReplicationLease {
        epoch,
        expires_unix_ms,
    }))
}

/// Write a lease atomically; the caller must hold the epoch lock.
fn write_replication_lease_locked(path: &Path, lease: &ReplicationLease) -> Result<()> {
    let temporary = path.join(format!(".replication.lease.tmp-{}", std::process::id()));
    fs::write(
        &temporary,
        format!("{}\n{}\n", lease.epoch, lease.expires_unix_ms),
    )?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, path.join("replication.lease"))?;
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

/// Replica-set membership recorded on a replica, canonicalized (sorted,
/// deduplicated) so ordering of `--sync-ssh`/`--replica` arguments never
/// matters. `Joint` is the intermediate C_old,new state of a two-phase
/// reconfiguration: while it is recorded, writers must be able to fence a
/// majority of *both* sets.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ReplicationMembership {
    Plain(Vec<String>),
    Joint { old: Vec<String>, new: Vec<String> },
}

/// Line separating the old and new sets in a joint membership file.
const JOINT_MEMBERSHIP_SEPARATOR: &str = "--new--";

impl ReplicationMembership {
    /// The set a writer should report/use (the new set while joint).
    fn effective(&self) -> &[String] {
        match self {
            Self::Plain(members) => members,
            Self::Joint { new, .. } => new,
        }
    }

    /// Whether `set` contains a majority of every configuration a writer
    /// must fence (one set when plain, both when joint).
    fn fences(&self, set: &[String]) -> bool {
        let majority_in = |members: &[String], set: &[String]| {
            members.iter().filter(|member| set.contains(member)).count() * 2 > members.len()
        };
        match self {
            Self::Plain(members) => majority_in(members, set),
            Self::Joint { old, new } => majority_in(old, set) && majority_in(new, set),
        }
    }
}

fn read_replication_membership(path: &Path) -> Result<Option<ReplicationMembership>> {
    let membership_path = path.join("replication.membership");
    match fs::symlink_metadata(&membership_path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.file_type().is_file() => {
            return Err(anyhow!("replication membership file is not a regular file"));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let text = fs::read_to_string(&membership_path)?;
    let lines: Vec<String> = text
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    let Some(separator) = lines
        .iter()
        .position(|line| line == JOINT_MEMBERSHIP_SEPARATOR)
    else {
        return Ok(Some(ReplicationMembership::Plain(lines)));
    };
    let old = lines[..separator].to_vec();
    let new = lines[separator + 1..].to_vec();
    if old.is_empty() || new.is_empty() {
        return Err(anyhow!("joint replication membership is missing a set"));
    }
    Ok(Some(ReplicationMembership::Joint { old, new }))
}

/// Write membership atomically; the caller must hold the epoch lock.
fn write_replication_membership_locked(
    path: &Path,
    membership: &ReplicationMembership,
) -> Result<()> {
    let temporary = path.join(format!(
        ".replication.membership.tmp-{}",
        std::process::id()
    ));
    let mut text = String::new();
    match membership {
        ReplicationMembership::Plain(members) => {
            for member in members {
                text.push_str(member);
                text.push('\n');
            }
        }
        ReplicationMembership::Joint { old, new } => {
            for member in old {
                text.push_str(member);
                text.push('\n');
            }
            text.push_str(JOINT_MEMBERSHIP_SEPARATOR);
            text.push('\n');
            for member in new {
                text.push_str(member);
                text.push('\n');
            }
        }
    }
    fs::write(&temporary, text)?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, path.join("replication.membership"))?;
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

fn canonical_membership(membership: &[String]) -> Vec<String> {
    let mut canonical: Vec<String> = membership.to_vec();
    canonical.sort();
    canonical.dedup();
    canonical
}

/// Explicit membership transition phase for a claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JointPhase {
    /// Enter the intermediate C_old,new state.
    Begin,
    /// Leave the intermediate state, committing to C_new.
    Finalize,
}

/// Claim the next epoch, refusing while another writer's lease is valid
/// unless `break_lease` is set (an operator-confirmed takeover).
///
/// A non-empty `membership` binds the replica to that static replica set.
/// Claiming with a different set is refused unless `adopt_membership` is
/// set. Reconfiguration should use the two-phase joint protocol
/// (`JointPhase`): begin records C_old,new (writers must fence a majority
/// of both sets), then finalize commits C_new. A one-shot adoption is
/// still accepted only when the new set can fence the old one.
#[cfg(test)]
fn claim_replication_epoch(
    path: &Path,
    break_lease: bool,
    membership: &[String],
    adopt_membership: bool,
) -> Result<u64> {
    claim_replication_epoch_with_joint(path, break_lease, membership, adopt_membership, None)
}

fn claim_replication_epoch_with_joint(
    path: &Path,
    break_lease: bool,
    membership: &[String],
    adopt_membership: bool,
    joint: Option<JointPhase>,
) -> Result<u64> {
    let _lock = lock_replication_epoch(path, rustix::fs::FlockOperation::LockExclusive)?;
    let canonical = canonical_membership(membership);
    let mut membership_write: Option<ReplicationMembership> = None;
    if !canonical.is_empty() {
        let recorded = read_replication_membership(path)?;
        match (&recorded, joint) {
            (None, _) => membership_write = Some(ReplicationMembership::Plain(canonical.clone())),
            (Some(ReplicationMembership::Plain(recorded)), Some(JointPhase::Begin)) => {
                if *recorded == canonical {
                    return Err(anyhow!(
                        "replica already belongs to {recorded:?}; nothing to transition"
                    ));
                }
                if !replication_reconfiguration_allowed(recorded, &canonical) {
                    return Err(replication_reconfiguration_error(recorded, &canonical));
                }
                membership_write = Some(ReplicationMembership::Joint {
                    old: recorded.clone(),
                    new: canonical.clone(),
                });
            }
            (Some(ReplicationMembership::Plain(recorded)), Some(JointPhase::Finalize)) => {
                return Err(anyhow!(
                    "replica is not in a joint membership transition (recorded {recorded:?})"
                ));
            }
            (Some(ReplicationMembership::Plain(recorded)), None) => {
                if *recorded != canonical {
                    if !adopt_membership {
                        return Err(anyhow!(
                            "replica is bound to replica set {recorded:?}; refusing reconfiguration to {canonical:?} without explicit adoption"
                        ));
                    }
                    if !replication_reconfiguration_allowed(recorded, &canonical) {
                        return Err(replication_reconfiguration_error(recorded, &canonical));
                    }
                    membership_write = Some(ReplicationMembership::Plain(canonical.clone()));
                }
            }
            (
                Some(joint_recorded @ ReplicationMembership::Joint { .. }),
                Some(JointPhase::Begin),
            ) => {
                return Err(anyhow!(
                    "replica is already in a joint transition ({joint_recorded:?})"
                ));
            }
            (Some(ReplicationMembership::Joint { old, new }), Some(JointPhase::Finalize)) => {
                if canonical != *new {
                    return Err(anyhow!(
                        "joint membership is transitioning to {new:?}; refusing to finalize to {canonical:?}"
                    ));
                }
                let joint_state = ReplicationMembership::Joint {
                    old: old.clone(),
                    new: new.clone(),
                };
                if !joint_state.fences(&canonical) {
                    return Err(anyhow!(
                        "finalizing to {canonical:?} would leave a majority of the old set unfenceable"
                    ));
                }
                membership_write = Some(ReplicationMembership::Plain(canonical.clone()));
            }
            (Some(joint_recorded @ ReplicationMembership::Joint { .. }), None) => {
                // While joint, a writer is only safe if it can fence a
                // majority of both configurations.
                if !joint_recorded.fences(&canonical) {
                    return Err(anyhow!(
                        "replica is in joint transition {joint_recorded:?}; replica set {canonical:?} cannot fence a majority of both sets"
                    ));
                }
            }
        }
    }
    let current = read_replication_epoch(path)?.unwrap_or(0);
    if let Some(lease) = read_replication_lease(path)? {
        let now = now_unix_ms();
        if !break_lease && lease.epoch >= current && now < lease.expires_unix_ms {
            return Err(anyhow!(
                "replication lease for epoch {} is held until {} ms; wait for it to expire or use an explicit break-lease takeover",
                lease.epoch,
                lease.expires_unix_ms
            ));
        }
    }
    let next = current
        .checked_add(1)
        .ok_or_else(|| anyhow!("replication epoch overflow"))?;
    let temporary = path.join(format!(".replication.epoch.tmp-{}", std::process::id()));
    fs::write(&temporary, format!("{next}\n"))?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, path.join("replication.epoch"))?;
    write_replication_lease_locked(
        path,
        &ReplicationLease {
            epoch: next,
            expires_unix_ms: now_unix_ms() + REPLICATION_LEASE_TTL.as_millis() as u64,
        },
    )?;
    if let Some(membership) = &membership_write {
        write_replication_membership_locked(path, membership)?;
    }
    Ok(next)
}

/// One-shot reconfiguration is only safe when the new set can fence the
/// old writer: it must contain a majority of the old set.
fn replication_reconfiguration_allowed(recorded: &[String], canonical: &[String]) -> bool {
    ReplicationMembership::Plain(recorded.to_vec()).fences(canonical)
}

fn replication_reconfiguration_error(recorded: &[String], canonical: &[String]) -> anyhow::Error {
    anyhow!(
        "refusing replica-set reconfiguration {recorded:?} -> {canonical:?}: the new set does not contain a majority of the old set, so it cannot fence the old writer; use the two-phase joint transition instead"
    )
}

/// Extend this writer's lease. Fails if the epoch was superseded or the
/// lease was released, which is exactly when the writer must stop.
fn renew_replication_lease(path: &Path, epoch: u64) -> Result<()> {
    let _lock = lock_replication_epoch(path, rustix::fs::FlockOperation::LockExclusive)?;
    validate_replication_epoch(path, epoch)?;
    let lease = read_replication_lease(path)?
        .ok_or_else(|| anyhow!("replication lease for epoch {epoch} is missing"))?;
    if lease.epoch != epoch {
        return Err(anyhow!(
            "replication lease belongs to epoch {} not {epoch}",
            lease.epoch
        ));
    }
    write_replication_lease_locked(
        path,
        &ReplicationLease {
            epoch,
            expires_unix_ms: now_unix_ms() + REPLICATION_LEASE_TTL.as_millis() as u64,
        },
    )
}

/// Release this writer's lease (clean shutdown). The epoch is not lowered.
fn release_replication_lease(path: &Path, epoch: u64) -> Result<()> {
    let _lock = lock_replication_epoch(path, rustix::fs::FlockOperation::LockExclusive)?;
    if read_replication_lease(path)?.is_some_and(|lease| lease.epoch == epoch) {
        match fs::remove_file(path.join("replication.lease")) {
            Ok(()) => fs::File::open(path)?.sync_all()?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn validate_replication_epoch(path: &Path, epoch: u64) -> Result<()> {
    let current = read_replication_epoch(path)?;
    if current != Some(epoch) {
        return Err(anyhow!(
            "stale replication writer epoch {epoch}; current replica epoch is {current:?}"
        ));
    }
    Ok(())
}

fn synchronous_control_path(
    remote: &SshDestination,
    config: SshRestoreConfig<'_>,
) -> Result<PathBuf> {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let uid = unsafe { libc::geteuid() };
    let directory = runtime.join(format!("agentfs-sync-{uid}"));
    // The directory name is predictable, so refuse a pre-planted symlink or
    // foreign-owned directory instead of following it into socket creation.
    match fs::create_dir(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            use std::os::unix::fs::MetadataExt as _;
            let metadata = fs::symlink_metadata(&directory)?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() || metadata.uid() != uid {
                return Err(anyhow!(
                    "refusing unsafe synchronous control directory {}",
                    directory.display()
                ));
            }
        }
        Err(error) => return Err(error.into()),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))?;
    }
    let key = format!(
        "{}:{}:{}:{:?}:{:?}:{}",
        remote.target,
        remote.path,
        config.remote_afs,
        config.remote_key_file,
        config.ssh_port,
        std::process::id()
    );
    let digest = blake3::hash(key.as_bytes()).to_hex();
    Ok(directory.join(format!("{}.sock", &digest.as_str()[..24])))
}

struct SshReplicationEndpoint {
    epoch: u64,
    control_path: PathBuf,
    target: String,
    path: String,
    remote_afs: String,
    remote_key_file: Option<String>,
    ssh_port: Option<u16>,
    identity_file: Option<PathBuf>,
    /// Operation queue of the per-endpoint worker thread, set once when the
    /// persistent agent spawns. `None` during startup validation and
    /// reconciliation, which deliberately use transient one-shot commands
    /// so the replica writer lock is observably free before this mount
    /// takes ownership of it.
    worker: std::sync::OnceLock<std::sync::mpsc::SyncSender<EndpointOp>>,
    /// Set by the endpoint worker when the agent transport breaks (the
    /// ssh process or pipe died, as opposed to the replica reporting a
    /// remote error): the agent cannot recover, so the reintegration loop
    /// replaces this endpoint instead of failing every later operation.
    poisoned: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Frame payload bytes sitting in the worker queue right now. Shared
    /// with the worker, which returns the bytes as it dequeues. This is
    /// the memory half of the queue bound; the count bound alone cannot
    /// represent both small-transaction lag tolerance and worst-case
    /// frame memory.
    in_flight_bytes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl SshReplicationEndpoint {
    /// Claim an epoch; `break_lease` is only for an operator-confirmed
    /// takeover of a replica whose previous writer is known to be dead.
    /// `membership` binds the replica to a static replica set, and
    /// `adopt_membership` accepts an explicit reconfiguration.
    fn new_with_options(
        destination: &str,
        config: SshRestoreConfig<'_>,
        break_lease: bool,
        membership: &[String],
        adopt_membership: bool,
    ) -> Result<Self> {
        let remote = parse_ssh_destination(destination)?;
        let control_path = synchronous_control_path(&remote, config)?;
        let mut coordinator = Self {
            epoch: 0,
            control_path,
            target: remote.target,
            path: remote.path,
            remote_afs: config.remote_afs.to_string(),
            remote_key_file: config.remote_key_file.map(str::to_string),
            ssh_port: config.ssh_port,
            identity_file: config.identity_file.map(Path::to_path_buf),
            worker: std::sync::OnceLock::new(),
            poisoned: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            in_flight_bytes: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let mut claim = coordinator.endpoint("replication-claim");
        if break_lease {
            claim.push_str(" --break-lease");
        }
        if adopt_membership {
            claim.push_str(" --adopt-membership");
        }
        for member in membership {
            claim.push_str(" --member ");
            claim.push_str(&shell_quote(member));
        }
        let mut ssh = ssh_control_command(
            &coordinator.target,
            coordinator.ssh_port,
            coordinator.identity_file.as_deref(),
            &claim,
            &coordinator.control_path,
        );
        let output = run_output(&mut ssh, "synchronous replication epoch claim")?;
        let claim: serde_json::Value = serde_json::from_slice(&output.stdout)
            .context("synchronous replication epoch claim output was not valid JSON")?;
        coordinator.epoch = claim
            .get("epoch")
            .and_then(serde_json::Value::as_u64)
            .filter(|epoch| *epoch > 0)
            .ok_or_else(|| {
                anyhow!("synchronous replication epoch claim returned no positive epoch")
            })?;
        Ok(coordinator)
    }

    fn endpoint(&self, verb: &str) -> String {
        let mut command = shell_quote_remote(&self.remote_afs);
        if let Some(key) = &self.remote_key_file {
            command.push_str(" --key-file ");
            command.push_str(&shell_quote_remote(key));
        }
        command.push(' ');
        command.push_str(verb);
        command.push(' ');
        command.push_str(&shell_quote(&self.path));
        command
    }

    /// Spawn the persistent replication agent and verify its handshake.
    /// Called once startup validation and reconciliation are complete: from
    /// here on this mount owns the replica, and the agent holds the volume
    /// open (including its writer lock) for the whole write phase.
    fn spawn_agent(&self) -> Result<()> {
        let mut ssh = ssh_control_command(
            &self.target,
            self.ssh_port,
            self.identity_file.as_deref(),
            &self.endpoint("replication-agent"),
            &self.control_path,
        );
        ssh.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = ssh.spawn().context("spawning remote replication agent")?;
        let stdin = child.stdin.take().expect("piped agent stdin");
        let stdout = child.stdout.take().expect("piped agent stdout");
        let mut process = ReplicationAgentProcess {
            child,
            stdin,
            stdout: std::io::BufReader::new(stdout),
        };
        match read_agent_frame::<ReplicationAgentResponse>(&mut process.stdout) {
            Ok(ReplicationAgentResponse::Ready { .. }) => {}
            Ok(_) => {
                let _ = process.child.kill();
                return Err(anyhow!(
                    "replication agent handshake returned an unexpected response"
                ));
            }
            Err(error) => {
                let _ = process.child.kill();
                return Err(anyhow!("replication agent handshake failed: {error:#}"));
            }
        }
        let epoch = self.epoch;
        let poisoned = self.poisoned.clone();
        let in_flight_bytes = self.in_flight_bytes.clone();
        let (sender, receiver) = std::sync::mpsc::sync_channel::<EndpointOp>(ENDPOINT_QUEUE_DEPTH);
        std::thread::spawn(move || {
            let mut agent = process;
            // A transport failure (broken pipe, dead ssh process) means the
            // agent is unrecoverable: every later request would fail the
            // same way. Poison the endpoint so the reintegration loop
            // replaces it instead of burning a round trip per operation
            // for the rest of the mount.
            let request = |agent: &mut ReplicationAgentProcess,
                           request: &ReplicationAgentRequest|
             -> Result<ReplicationAgentResponse> {
                agent.request(request).inspect_err(|_| {
                    poisoned.store(true, std::sync::atomic::Ordering::SeqCst);
                })
            };
            while let Ok(op) = receiver.recv() {
                in_flight_bytes.fetch_sub(op.queued_bytes(), std::sync::atomic::Ordering::SeqCst);
                match op {
                    EndpointOp::Prepare { frame, reply } => {
                        let result = request(
                            &mut agent,
                            &ReplicationAgentRequest::Prepare { epoch, frame },
                        )
                        .and_then(|response| match response {
                            ReplicationAgentResponse::Prepare(Ok(_)) => Ok(()),
                            ReplicationAgentResponse::Prepare(Err(error)) => {
                                Err(anyhow!("remote replication prepare failed: {error}"))
                            }
                            _ => Err(anyhow!("replication agent returned a mismatched response")),
                        });
                        let _ = reply.send(result);
                    }
                    EndpointOp::Commit { tx, reply } => {
                        let result =
                            request(&mut agent, &ReplicationAgentRequest::Commit { epoch, tx })
                                .and_then(|response| match response {
                                    ReplicationAgentResponse::Commit(Ok(report))
                                        if report.tx == tx =>
                                    {
                                        Ok(())
                                    }
                                    ReplicationAgentResponse::Commit(Ok(report)) => Err(anyhow!(
                                        "remote replication commit reported tx {} instead of {tx}",
                                        report.tx
                                    )),
                                    ReplicationAgentResponse::Commit(Err(error)) => {
                                        Err(anyhow!("remote replication commit failed: {error}"))
                                    }
                                    _ => Err(anyhow!(
                                        "replication agent returned a mismatched response"
                                    )),
                                });
                        let _ = reply.send(result);
                    }
                    EndpointOp::Abort { tx, reply } => {
                        let result =
                            request(&mut agent, &ReplicationAgentRequest::Abort { epoch, tx })
                                .and_then(|response| match response {
                                    ReplicationAgentResponse::Abort(Ok(_)) => Ok(()),
                                    ReplicationAgentResponse::Abort(Err(error)) => {
                                        Err(anyhow!("remote replication abort failed: {error}"))
                                    }
                                    _ => Err(anyhow!(
                                        "replication agent returned a mismatched response"
                                    )),
                                });
                        let _ = reply.send(result);
                    }
                    EndpointOp::Renew { reply } => {
                        let result = request(&mut agent, &ReplicationAgentRequest::Renew { epoch })
                            .and_then(|response| match response {
                                ReplicationAgentResponse::Renew(Ok(())) => Ok(()),
                                ReplicationAgentResponse::Renew(Err(error)) => {
                                    Err(anyhow!("remote replication lease renewal failed: {error}"))
                                }
                                _ => {
                                    Err(anyhow!("replication agent returned a mismatched response"))
                                }
                            });
                        let _ = reply.send(result);
                    }
                }
            }
            // The endpoint was dropped: `agent` (the persistent process)
            // dies here with its owner rather than leaking a writer lock.
        });
        let _ = self.worker.set(sender);
        Ok(())
    }

    /// Offer one operation to the endpoint worker. A full or closed queue
    /// is an error for the caller's quorum accounting, never a block: the
    /// whole point of the queue is that a slow replica must not stall
    /// writes the quorum does not need.
    fn enqueue(&self, op: EndpointOp) -> Result<()> {
        let Some(sender) = self.worker.get() else {
            return Err(anyhow!("replication endpoint has no agent worker"));
        };
        // Byte budget first: reserve with a compare-exchange loop so
        // concurrent writers cannot overshoot it, and hand the reservation
        // back if the count-bounded channel turns out to be full. Both
        // failure modes mean the replica is too far behind to help this
        // write and count as an immediate failure for quorum purposes.
        let bytes = op.queued_bytes();
        let mut in_flight = self
            .in_flight_bytes
            .load(std::sync::atomic::Ordering::SeqCst);
        loop {
            if in_flight + bytes > ENDPOINT_QUEUE_MAX_BYTES {
                return Err(anyhow!(
                    "replication endpoint byte budget exhausted ({in_flight} bytes in flight)"
                ));
            }
            match self.in_flight_bytes.compare_exchange_weak(
                in_flight,
                in_flight + bytes,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(observed) => in_flight = observed,
            }
        }
        match sender.try_send(op) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.in_flight_bytes
                    .fetch_sub(bytes, std::sync::atomic::Ordering::SeqCst);
                Err(anyhow!(
                    "replication endpoint queue is full or closed: {error}"
                ))
            }
        }
    }

    fn prepare_inner(&self, frame: &ReplicationFrame) -> Result<()> {
        if self.worker.get().is_some() {
            let (reply, wait) = std::sync::mpsc::channel();
            self.enqueue(EndpointOp::Prepare {
                frame: frame.clone(),
                reply,
            })?;
            return wait
                .recv()
                .context("replication endpoint worker dropped a prepare reply")?;
        }
        let payload = bincode::serialize(&ReplicationPrepareEnvelope {
            epoch: self.epoch,
            frame: frame.clone(),
        })?;
        let mut ssh = ssh_control_command(
            &self.target,
            self.ssh_port,
            self.identity_file.as_deref(),
            &self.endpoint("replication-prepare"),
            &self.control_path,
        );
        let output = run_stdin_output(&mut ssh, &payload, "remote replication prepare")?;
        let report: ReplicationApplyReport = serde_json::from_slice(&output.stdout)
            .context("remote replication prepare output was not valid JSON")?;
        if report.tx != frame.tx {
            return Err(anyhow!(
                "remote replication prepare reported tx {} instead of {}",
                report.tx,
                frame.tx
            ));
        }
        Ok(())
    }

    fn commit_inner(&self, tx: u64) -> Result<()> {
        if self.worker.get().is_some() {
            let (reply, wait) = std::sync::mpsc::channel();
            self.enqueue(EndpointOp::Commit { tx, reply })?;
            return wait
                .recv()
                .context("replication endpoint worker dropped a commit reply")?;
        }
        let mut ssh = ssh_control_command(
            &self.target,
            self.ssh_port,
            self.identity_file.as_deref(),
            &self.endpoint("replication-commit"),
            &self.control_path,
        );
        let payload = bincode::serialize(&ReplicationCommitEnvelope {
            epoch: self.epoch,
            tx,
        })?;
        let output = run_stdin_output(&mut ssh, &payload, "remote replication commit")?;
        let report: ReplicationApplyReport = serde_json::from_slice(&output.stdout)
            .context("remote replication commit output was not valid JSON")?;
        if report.tx != tx {
            return Err(anyhow!(
                "remote replication commit reported tx {} instead of {tx}",
                report.tx
            ));
        }
        Ok(())
    }

    fn release_inner(&self) {
        let Ok(payload) = bincode::serialize(&ReplicationLeaseEnvelope { epoch: self.epoch })
        else {
            return;
        };
        let mut ssh = ssh_control_command(
            &self.target,
            self.ssh_port,
            self.identity_file.as_deref(),
            &self.endpoint("replication-release"),
            &self.control_path,
        );
        let _ = run_stdin_output(&mut ssh, &payload, "remote replication lease release");
    }
}

impl SshReplicationEndpoint {
    fn abort_inner(&self, tx: u64) -> Result<()> {
        if self.worker.get().is_some() {
            let (reply, wait) = std::sync::mpsc::channel();
            self.enqueue(EndpointOp::Abort { tx, reply })?;
            return wait
                .recv()
                .context("replication endpoint worker dropped an abort reply")?;
        }
        let payload = bincode::serialize(&ReplicationAbortEnvelope {
            epoch: self.epoch,
            tx,
        })?;
        let mut ssh = ssh_control_command(
            &self.target,
            self.ssh_port,
            self.identity_file.as_deref(),
            &self.endpoint("replication-abort"),
            &self.control_path,
        );
        let output = run_stdin_output(&mut ssh, &payload, "remote replication abort")?;
        let report: serde_json::Value = serde_json::from_slice(&output.stdout)
            .context("remote replication abort output was not valid JSON")?;
        if report
            .get("aborted_tx")
            .and_then(serde_json::Value::as_u64)
            .is_none()
        {
            return Err(anyhow!(
                "remote replication abort output missing aborted_tx"
            ));
        }
        Ok(())
    }
}

impl Drop for SshReplicationEndpoint {
    fn drop(&mut self) {
        let mut exit = Command::new("ssh");
        exit.arg("-o")
            .arg(format!("ControlPath={}", self.control_path.display()))
            .arg("-O")
            .arg("exit")
            .arg(&self.target)
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let _ = exit.status();
    }
}

/// One configured synchronous replica destination. The slot count never
/// changes for the life of a mount: quorum is defined over the configured
/// set, so a degraded replica still counts toward the denominator even
/// though no operation can be dispatched to it.
enum ReplicaSlot {
    Live(std::sync::Arc<SshReplicationEndpoint>),
    /// Transport-unreachable at startup, diverged beyond catch-up, or an
    /// endpoint whose agent transport died mid-mount. The reintegration
    /// loop retries these in the background; writes never wait for them.
    Degraded,
}

struct SshReplicationCoordinator {
    /// Every configured destination in declaration order, live or not.
    /// Locked only long enough to snapshot the live endpoints or swap one
    /// slot — never across a network round trip.
    slots: std::sync::Mutex<Vec<(String, ReplicaSlot)>>,
    /// Replica commits required to acknowledge a write. Defaults to all
    /// replicas; a majority quorum lets minority replicas lag and catch
    /// up while the mount keeps writing.
    quorum: usize,
    /// Set when lease renewal can no longer reach a quorum: another writer
    /// may take over, so every later prepare/commit is refused.
    fenced: std::sync::atomic::AtomicBool,
}

/// Resolve and validate the synchronous-replication quorum. A majority is
/// required so two primaries can never both acknowledge the same
/// transaction height on disjoint replica subsets.
fn validate_sync_quorum(replicas: usize, quorum: Option<usize>) -> Result<usize> {
    let quorum = quorum.unwrap_or(replicas);
    if replicas == 0 || quorum == 0 || quorum > replicas || quorum * 2 <= replicas {
        return Err(anyhow!(
            "--sync-ssh-quorum must be a majority of the {replicas} --sync-ssh destinations (got {quorum})"
        ));
    }
    Ok(quorum)
}

impl SshReplicationCoordinator {
    fn fenced_error() -> agentfs::Error {
        agentfs::Error::InvalidInput(
            "synchronous replication lease lost (another writer may hold the replica set); refusing further writes"
                .into(),
        )
    }
}

impl SshReplicationCoordinator {
    /// Fan one operation out to every endpoint worker and wait only until
    /// the quorum outcome is decided — never for stragglers. Operations
    /// ride per-endpoint FIFO queues, so a slow replica receives them in
    /// issue order no matter how far it lags; a full or closed queue counts
    /// as an immediate failure instead of stalling the write. Waiting only
    /// ends early when success is already guaranteed or mathematically
    /// impossible; when neither is known yet the wait must continue,
    /// because correctness forbids guessing at quorum.
    /// Destinations whose slot is degraded, plus live endpoints whose
    /// agent transport died (poisoned): both are reintegration candidates.
    /// Poisoned endpoints are demoted here so their replacement can claim
    /// a fresh epoch without the dead agent's writer lock in the way.
    fn reintegration_candidates(&self) -> Vec<String> {
        let mut slots = self.slots.lock().expect("replication slots lock poisoned");
        let mut candidates = Vec::new();
        for (destination, slot) in slots.iter_mut() {
            match slot {
                ReplicaSlot::Degraded => candidates.push(destination.clone()),
                ReplicaSlot::Live(endpoint)
                    if endpoint.poisoned.load(std::sync::atomic::Ordering::SeqCst) =>
                {
                    *slot = ReplicaSlot::Degraded;
                    candidates.push(destination.clone());
                }
                ReplicaSlot::Live(_) => {}
            }
        }
        candidates
    }

    /// Install a reintegrated endpoint. The endpoint must already hold its
    /// epoch claim and agent; catch-up frames stream through its ordered
    /// queue after insertion, so no write-path synchronization is needed:
    /// the FIFO orders catch-up behind nothing and live operations behind
    /// catch-up in exactly issue order, and contiguity enforcement on the
    /// replica rejects any operation that arrives before its base.
    fn install_live_endpoint(
        &self,
        destination: &str,
        endpoint: std::sync::Arc<SshReplicationEndpoint>,
    ) {
        let mut slots = self.slots.lock().expect("replication slots lock poisoned");
        for (existing, slot) in slots.iter_mut() {
            if existing == destination {
                *slot = ReplicaSlot::Live(endpoint);
                return;
            }
        }
    }

    /// Demote a live endpoint whose catch-up failed irrecoverably this
    /// round; the next reintegration round starts it over.
    fn demote_endpoint(&self, destination: &str) {
        let mut slots = self.slots.lock().expect("replication slots lock poisoned");
        for (existing, slot) in slots.iter_mut() {
            if existing == destination {
                *slot = ReplicaSlot::Degraded;
                return;
            }
        }
    }

    fn live_endpoints(&self) -> Vec<std::sync::Arc<SshReplicationEndpoint>> {
        self.slots
            .lock()
            .expect("replication slots lock poisoned")
            .iter()
            .filter_map(|(_, slot)| match slot {
                ReplicaSlot::Live(endpoint) => Some(endpoint.clone()),
                ReplicaSlot::Degraded => None,
            })
            .collect()
    }

    fn scatter_quorum(
        &self,
        dispatch: impl Fn(&SshReplicationEndpoint, std::sync::mpsc::Sender<Result<()>>) -> Result<()>,
    ) -> (usize, Option<String>) {
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        let endpoints = self.live_endpoints();
        let mut dispatched = 0usize;
        for replica in &endpoints {
            if dispatch(replica, reply_tx.clone()).is_ok() {
                dispatched += 1;
            }
        }
        drop(reply_tx);
        let total = self
            .slots
            .lock()
            .expect("replication slots lock poisoned")
            .len();
        let mut successes = 0usize;
        let mut failures = total - dispatched;
        let mut first_error = None;
        while successes < self.quorum
            && failures <= total - self.quorum
            && successes + failures < total
        {
            match reply_rx.recv() {
                Ok(Ok(())) => successes += 1,
                Ok(Err(error)) => {
                    failures += 1;
                    if first_error.is_none() {
                        first_error = Some(format!("{error:#}"));
                    }
                }
                Err(_) => break,
            }
        }
        (successes, first_error)
    }
}

impl ReplicationCoordinator for SshReplicationCoordinator {
    fn prepare(&self, frame: &ReplicationFrame) -> agentfs::Result<()> {
        if self.fenced.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Self::fenced_error());
        }
        let (prepared, first_error) = self.scatter_quorum(|replica, reply| {
            replica.enqueue(EndpointOp::Prepare {
                frame: frame.clone(),
                reply,
            })
        });
        if prepared < self.quorum {
            // The primary has not journaled this transaction yet, so every
            // replica-side prepare can safely be aborted. Abort even endpoints
            // whose prepare reply was lost: their remote state is ambiguous and
            // a no-op/abort failure is harmless. Aborts ride the same FIFO
            // queue as the prepares they cancel, so they can never pass a
            // prepare still in flight. Any abort failure remains visible as a
            // pending prepare for fail-closed startup recovery.
            for replica in self.live_endpoints() {
                let (reply, _wait) = std::sync::mpsc::channel();
                let _ = replica.enqueue(EndpointOp::Abort {
                    tx: frame.tx,
                    reply,
                });
            }
            return Err(agentfs::Error::InvalidInput(format!(
                "SSH replication prepare failed ({prepared} of {} replicas prepared, quorum {}): {}",
                self.slots.lock().expect("replication slots lock poisoned").len(),
                self.quorum,
                first_error.unwrap_or_else(|| "quorum unreachable".to_string())
            )));
        }
        Ok(())
    }

    fn commit(&self, tx: u64) -> agentfs::Result<()> {
        if self.fenced.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Self::fenced_error());
        }
        let (committed, first_error) =
            self.scatter_quorum(|replica, reply| replica.enqueue(EndpointOp::Commit { tx, reply }));
        if committed < self.quorum {
            return Err(agentfs::Error::InvalidInput(format!(
                "SSH replication commit failed ({committed} of {} replicas committed, quorum {}): {}",
                self.slots.lock().expect("replication slots lock poisoned").len(),
                self.quorum,
                first_error.unwrap_or_else(|| "quorum unreachable".to_string())
            )));
        }
        Ok(())
    }

    fn renew(&self) -> agentfs::Result<()> {
        if self.fenced.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Self::fenced_error());
        }
        // Renewals ride the same ordered endpoint queues as writes and
        // complete at quorum without waiting for stragglers. Waiting for
        // every replica here would let one hung replica stall renewal
        // rounds past the lease TTL and fence a healthy writer.
        let (renewed, _) =
            self.scatter_quorum(|replica, reply| replica.enqueue(EndpointOp::Renew { reply }));
        if renewed < self.quorum {
            self.fenced.store(true, std::sync::atomic::Ordering::SeqCst);
            return Err(Self::fenced_error());
        }
        Ok(())
    }

    fn release(&self) {
        for replica in self.live_endpoints() {
            replica.release_inner();
        }
    }
}

/// Owned copy of the ssh tuning a mount uses for its synchronous replica
/// set, so the background reintegration thread can open replicas exactly
/// the way startup did without borrowing the CLI arguments.
#[derive(Clone)]
struct SyncReintegrationConfig {
    remote_afs: String,
    remote_key_file: Option<String>,
    ssh_port: Option<u16>,
    identity_file: Option<PathBuf>,
    local_external_key: bool,
    membership: Vec<String>,
    adopt_membership: bool,
}

impl SyncReintegrationConfig {
    fn ssh_config(&self) -> SshRestoreConfig<'_> {
        SshRestoreConfig {
            remote_afs: &self.remote_afs,
            remote_key_file: self.remote_key_file.as_deref(),
            ssh_port: self.ssh_port,
            identity_file: self.identity_file.as_deref(),
            local_external_key: self.local_external_key,
        }
    }
}

/// One reintegration round for a single degraded replica: probe, claim a
/// fresh epoch, validate identity and consistency, reconcile any prepared
/// transaction exactly the way startup does, spawn the persistent agent,
/// install the endpoint live, then stream catch-up frames through its
/// ordered queue until the replica reaches the current source head.
///
/// The streaming design is what makes reintegration safe under a moving
/// write load without any write-path locking: every operation for this
/// replica — catch-up or live — travels in one FIFO, the replica enforces
/// frame contiguity, and every round re-exports from the replica's actual
/// committed height, so holes left by live operations that arrived before
/// their base are refilled by later rounds. The loop only terminates when
/// the replica's committed height reaches the source head, which means no
/// hole can survive past it.
fn attempt_replica_reintegration(
    volume: &std::sync::Arc<Volume>,
    coordinator: &std::sync::Arc<SshReplicationCoordinator>,
    destination: &str,
    config: &SyncReintegrationConfig,
    shutdown: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<()> {
    let ssh_config = config.ssh_config();
    probe_sync_replica_transport(destination, ssh_config)?;
    let replica = SshReplicationEndpoint::new_with_options(
        destination,
        ssh_config,
        false,
        &config.membership,
        config.adopt_membership,
    )?;
    let inspection = validate_direct_sync_replica(volume, destination, ssh_config, true)?;
    if let Some(prepared_tx) = inspection.prepared_replication_tx {
        let prepared_digest = inspection.prepared_replication_state_digest.as_deref();
        if volume.head_tx() == prepared_tx
            && prepared_digest == Some(volume.state_digest().as_str())
        {
            replica.commit_inner(prepared_tx)?;
        } else if volume.head_tx() + 1 == prepared_tx {
            replica.abort_inner(prepared_tx)?;
        } else {
            return Err(anyhow!(
                "cannot reconcile prepared synchronous transaction {prepared_tx} during reintegration"
            ));
        }
    }
    replica.spawn_agent()?;
    let endpoint = std::sync::Arc::new(replica);
    coordinator.install_live_endpoint(destination, endpoint.clone());
    eprintln!(
        "agentfs: synchronous replica {destination} reintegrated; catching up from journal frames"
    );
    let result = stream_replica_catch_up(volume, &endpoint, destination, config, shutdown);
    if result.is_err() {
        coordinator.demote_endpoint(destination);
    }
    result
}

/// Feed a reintegrated replica every transaction it missed, round by
/// round, until its committed height reaches the source head. Progress is
/// measured by inspecting the replica rather than trusting operation
/// replies, because live writes interleaved into the same FIFO can leave
/// holes that only a fresh contiguous export provably refills.
fn stream_replica_catch_up(
    volume: &std::sync::Arc<Volume>,
    endpoint: &std::sync::Arc<SshReplicationEndpoint>,
    destination: &str,
    config: &SyncReintegrationConfig,
    shutdown: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<()> {
    let ssh_config = config.ssh_config();
    let remote = parse_ssh_destination(destination)?;
    let remote_afs_command = shell_quote_remote(ssh_config.remote_afs);
    loop {
        if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(anyhow!("mount is shutting down"));
        }
        if endpoint.poisoned.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(anyhow!("replica agent transport died during catch-up"));
        }
        let inspection = remote_volume_inspection(
            &remote.target,
            ssh_config.ssh_port,
            ssh_config.identity_file,
            &remote_afs_command,
            ssh_config.remote_key_file,
            &remote.path,
        )?;
        let head = volume.head_tx();
        if inspection.last_tx >= head {
            if inspection.state_digest != volume.state_digest() {
                return Err(anyhow!(
                    "reintegrated replica reached source height {} but digests differ; operator reconciliation required",
                    head
                ));
            }
            eprintln!(
                "agentfs: synchronous replica {destination} caught up at tx {head}; fully live"
            );
            return Ok(());
        }
        let frames = volume
            .replication_frames_since(inspection.last_tx, usize::MAX)
            .with_context(|| {
                format!("cannot export catch-up frames for reintegrating replica {destination}")
            })?;
        if frames.is_empty() {
            return Err(anyhow!(
                "replica lags at tx {} below head {head} but no frames export; history may be pruned",
                inspection.last_tx
            ));
        }
        let mut backlog = false;
        for frame in &frames {
            let (prepare_reply, _prepare_wait) = std::sync::mpsc::channel();
            if endpoint
                .enqueue(EndpointOp::Prepare {
                    frame: frame.clone(),
                    reply: prepare_reply,
                })
                .is_err()
            {
                backlog = true;
                break;
            }
            let (commit_reply, _commit_wait) = std::sync::mpsc::channel();
            if endpoint
                .enqueue(EndpointOp::Commit {
                    tx: frame.tx,
                    reply: commit_reply,
                })
                .is_err()
            {
                backlog = true;
                break;
            }
        }
        if backlog {
            // The bounded queue is full of older work; give the worker a
            // round-trip interval to drain before re-exporting. Nothing is
            // lost: the next round re-exports from the replica's actual
            // committed height either way.
            std::thread::sleep(std::time::Duration::from_secs(1));
            continue;
        }
        // Barrier: renewals share the endpoint FIFO, so a completed renewal
        // proves every catch-up operation enqueued before it has executed
        // (successfully or not). The next round's inspect then measures
        // exactly how far contiguity carried the replica.
        let (barrier_reply, barrier_wait) = std::sync::mpsc::channel();
        if endpoint
            .enqueue(EndpointOp::Renew {
                reply: barrier_reply,
            })
            .is_err()
        {
            std::thread::sleep(std::time::Duration::from_secs(1));
            continue;
        }
        // Poll the barrier in short slices so a clean unmount never waits
        // out a hung replica: shutdown means the whole endpoint is being
        // torn down anyway, and a genuinely stuck replica is retried by
        // the outer reintegration loop after demotion.
        let mut waited = std::time::Duration::ZERO;
        let slice = std::time::Duration::from_millis(500);
        loop {
            match barrier_wait.recv_timeout(slice) {
                Ok(_) => break,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
                        return Err(anyhow!("mount is shutting down"));
                    }
                    waited += slice;
                    if waited >= std::time::Duration::from_secs(120) {
                        return Err(anyhow!(
                            "replica catch-up barrier timed out; treating the endpoint as degraded"
                        ));
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(anyhow!("replica endpoint worker died during catch-up"));
                }
            }
        }
    }
}

/// Background loop driving replica reintegration for the life of a mount.
/// Runs on the same shutdown flag as lease renewal; failures leave the
/// replica degraded and are retried every interval, because most causes
/// (network partitions, restarted replica hosts, crashed agents) are
/// transient in production.
fn reintegration_loop(
    volume: std::sync::Arc<Volume>,
    coordinator: std::sync::Arc<SshReplicationCoordinator>,
    destinations: Vec<String>,
    config: SyncReintegrationConfig,
    shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    loop {
        for _ in 0..20 {
            if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        if coordinator.fenced.load(std::sync::atomic::Ordering::SeqCst) {
            // A fenced writer is about to lose its leases; reintegrating
            // replicas for it cannot help correctness any more.
            continue;
        }
        for destination in coordinator.reintegration_candidates() {
            if !destinations
                .iter()
                .any(|configured| configured == &destination)
            {
                continue;
            }
            if let Err(error) = attempt_replica_reintegration(
                &volume,
                &coordinator,
                &destination,
                &config,
                &shutdown,
            ) {
                eprintln!(
                    "agentfs: synchronous replica {destination} reintegration failed (retrying): {error:#}"
                );
            }
        }
    }
}

fn open_reconciled_sync_replica(
    volume: &Volume,
    destination: &str,
    config: SshRestoreConfig<'_>,
    allow_catch_up: bool,
    membership: &[String],
    adopt_membership: bool,
) -> Result<SshReplicationEndpoint> {
    // Fence before inspecting or reconciling. Otherwise an older writer could
    // commit into the replica in the gap between validation and the epoch
    // claim. The claim itself is metadata-only; validation still decides
    // whether this replica is safe to use afterward.
    let replica = SshReplicationEndpoint::new_with_options(
        destination,
        config,
        false,
        membership,
        adopt_membership,
    )?;
    let inspection = validate_direct_sync_replica(volume, destination, config, allow_catch_up)?;
    if let Some(prepared_tx) = inspection.prepared_replication_tx {
        let prepared_digest = inspection.prepared_replication_state_digest.as_deref();
        if volume.head_tx() == prepared_tx
            && prepared_digest == Some(volume.state_digest().as_str())
        {
            replica.commit_inner(prepared_tx)?;
        } else if volume.head_tx() + 1 == prepared_tx {
            replica.abort_inner(prepared_tx)?;
        } else {
            return Err(anyhow!(
                "cannot reconcile prepared synchronous transaction {prepared_tx}: source head {} digest {}",
                volume.head_tx(),
                volume.state_digest()
            ));
        }
        let reconciled = validate_direct_sync_replica(volume, destination, config, false)?;
        if reconciled.prepared_replication_tx.is_some() {
            return Err(anyhow!(
                "synchronous replica still has a prepared transaction after reconciliation"
            ));
        }
    } else if inspection.last_tx < volume.head_tx() {
        // Quorum mode: this replica lagged while the majority committed.
        // Catch it up from exported journal frames (each frame's base
        // digest is enforced by prepare on the replica) before accepting
        // writes through this mount. Pruned history fails closed here.
        if !allow_catch_up {
            return Err(anyhow!(
                "synchronous replica lags source (tx {} < {}); configure a quorum or resync the replica",
                inspection.last_tx,
                volume.head_tx()
            ));
        }
        let frames = volume
            .replication_frames_since(inspection.last_tx, usize::MAX)
            .with_context(|| {
                format!(
                    "cannot export catch-up frames for lagging synchronous replica {destination}"
                )
            })?;
        for frame in &frames {
            replica.prepare_inner(frame)?;
            replica.commit_inner(frame.tx)?;
        }
        let caught_up = validate_direct_sync_replica(volume, destination, config, false)?;
        if caught_up.prepared_replication_tx.is_some()
            || caught_up.last_tx != volume.head_tx()
            || caught_up.state_digest != volume.state_digest()
        {
            return Err(anyhow!(
                "synchronous replica did not reach source head after catch-up: replica tx {} digest {}",
                caught_up.last_tx,
                caught_up.state_digest
            ));
        }
    }
    // Validation and reconciliation used transient one-shot connections, so
    // the writer lock was observably free throughout. From here on this
    // mount owns the replica: the persistent agent holds the volume open
    // (and its writer lock) for the whole write phase, making every
    // replicated transaction one round trip instead of a process spawn
    // plus full volume open and journal scan.
    replica.spawn_agent()?;
    Ok(replica)
}

/// Outcome of one parallel replica startup attempt.
enum ReplicaStartup {
    Connected(SshReplicationEndpoint),
    /// Transport-unreachable: unknown state, degradable in quorum mode.
    Degraded(String),
    /// Reachable but inconsistent or unreconcilable: always fatal.
    Fatal(anyhow::Error),
}

/// Lightweight transport probe for a synchronous replica: proves the ssh
/// route works, the remote `afs` binary is executable, and the destination
/// is a real volume directory. Mount startup uses this to distinguish a
/// transport-unreachable replica (degradable in quorum mode) from a
/// reachable-but-inconsistent one (always fail-closed).
fn probe_sync_replica_transport(destination: &str, config: SshRestoreConfig<'_>) -> Result<()> {
    let remote = parse_ssh_destination(destination)?;
    let remote_afs_command = shell_quote_remote(config.remote_afs);
    let q_path = shell_quote(&remote.path);
    let preflight = format!(
        "set -e; \
         if ! {afs} --version >/dev/null 2>&1; then echo 'remote afs is not executable' >&2; exit 40; fi; \
         if [ -L {path} ]; then echo 'synchronous replica destination must not be a symlink' >&2; exit 41; fi; \
         if [ ! -d {path} ]; then echo 'synchronous replica destination is not a volume directory' >&2; exit 41; fi; \
         test -f {path}/VOLUME",
        afs = remote_afs_command,
        path = q_path,
    );
    let mut ssh = ssh_command(
        &remote.target,
        config.ssh_port,
        config.identity_file,
        &preflight,
    );
    run_output(&mut ssh, "synchronous replica preflight")?;
    Ok(())
}

/// Validate a direct-volume synchronous replica before a writable mount begins
/// committing through it. Unlike asynchronous managed generations, this path
/// must be a dedicated writable replica directory; mixing synchronous writes
/// with immutable rollback generations is deliberately rejected by validation.
fn validate_direct_sync_replica(
    volume: &Volume,
    destination: &str,
    config: SshRestoreConfig<'_>,
    allow_lagging: bool,
) -> Result<VolumeInspection> {
    if config.local_external_key != config.remote_key_file.is_some() {
        return Err(anyhow!(
            "external-key synchronous replication requires both local --key-file and --sync-remote-key-file; internal-key replication requires neither"
        ));
    }
    probe_sync_replica_transport(destination, config)?;
    let remote = parse_ssh_destination(destination)?;
    let remote_afs_command = shell_quote_remote(config.remote_afs);
    let q_path = shell_quote(&remote.path);

    let mut doctor = remote_afs_command.clone();
    if let Some(key) = config.remote_key_file {
        doctor.push_str(" --key-file ");
        doctor.push_str(&shell_quote_remote(key));
    }
    doctor.push_str(" doctor ");
    doctor.push_str(&q_path);
    let mut ssh = ssh_command(
        &remote.target,
        config.ssh_port,
        config.identity_file,
        &doctor,
    );
    let output = run_output(&mut ssh, "synchronous replica verification")?;
    let health = parse_remote_doctor_health(&output.stdout, &remote.path)?;
    if !health.healthy {
        return Err(anyhow!(
            "synchronous replica is not healthy (bad chunks {})",
            health.bad_chunks
        ));
    }
    validate_remote_doctor_identity(&output.stdout, volume.volume_identity().as_deref())?;
    let inspection = remote_volume_inspection(
        &remote.target,
        config.ssh_port,
        config.identity_file,
        &remote_afs_command,
        config.remote_key_file,
        &remote.path,
    )?;
    if inspection.writer_locked != Some(false) {
        return Err(anyhow!(
            "synchronous replica writer lock is held or unknown; refusing to coordinate writes"
        ));
    }
    let replica_self_consistent = health.destination_last_tx == inspection.last_tx
        && health.state_digest == inspection.state_digest;
    let exact_source_match = replica_self_consistent
        && inspection.last_tx == volume.head_tx()
        && inspection.state_digest == volume.state_digest();
    let valid_position = if let Some(prepared_tx) = inspection.prepared_replication_tx {
        let prepared_matches_source = inspection.prepared_replication_state_digest.as_deref()
            == Some(volume.state_digest().as_str());
        let committed_but_unfinished = replica_self_consistent
            && prepared_tx == volume.head_tx()
            && prepared_matches_source
            && (exact_source_match || inspection.last_tx + 1 == volume.head_tx());
        let abortable_uncommitted_prepare =
            exact_source_match && Some(prepared_tx) == volume.head_tx().checked_add(1);
        committed_but_unfinished || abortable_uncommitted_prepare
    } else {
        // Quorum mode also accepts a self-consistent lagging replica; the
        // caller catches it up from journal frames before writing, and
        // frame base digests prove it sits on this source's history.
        exact_source_match
            || (allow_lagging && replica_self_consistent && inspection.last_tx < volume.head_tx())
    };
    if !valid_position {
        return Err(anyhow!(
            "synchronous replica is not an exact or unambiguously reconcilable head/state match: source tx {} replica tx {} prepared {:?}",
            volume.head_tx(),
            inspection.last_tx,
            inspection.prepared_replication_tx
        ));
    }
    Ok(inspection)
}

fn ssh_transport(port: Option<u16>, identity_file: Option<&Path>) -> String {
    let mut transport = "ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3".to_string();
    if let Some(port) = port {
        transport.push_str(" -p ");
        transport.push_str(&port.to_string());
    }
    if let Some(identity) = identity_file {
        transport.push_str(" -i ");
        transport.push_str(&shell_quote(&identity.to_string_lossy()));
    }
    transport
}

fn json_u64(value: &serde_json::Value, field: &str) -> Result<u64> {
    value
        .get(field)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow!("remote doctor output missing numeric `{field}`"))
}

fn json_usize(value: &serde_json::Value, field: &str) -> Result<usize> {
    usize::try_from(json_u64(value, field)?)
        .map_err(|_| anyhow!("remote doctor `{field}` does not fit in usize"))
}

fn parse_volume_inspection(stdout: &[u8], context: &str) -> Result<VolumeInspection> {
    let inspection: VolumeInspection = serde_json::from_str(
        std::str::from_utf8(stdout).context("remote volume inspection output was not UTF-8")?,
    )
    .with_context(|| format!("remote volume inspection for {context} was not valid JSON"))?;
    if !fixed_hex(&inspection.state_digest, 64) {
        return Err(anyhow!(
            "remote volume inspection for {context} has a malformed state digest"
        ));
    }
    Ok(inspection)
}

fn remote_volume_inspection(
    target: &str,
    ssh_port: Option<u16>,
    identity_file: Option<&Path>,
    remote_afs_command: &str,
    remote_key_file: Option<&str>,
    volume: &str,
) -> Result<VolumeInspection> {
    let mut inspect = remote_afs_command.to_string();
    if let Some(path) = remote_key_file {
        inspect.push_str(" --key-file ");
        inspect.push_str(&shell_quote_remote(path));
    }
    inspect.push_str(" inspect ");
    inspect.push_str(&shell_quote(volume));
    let mut ssh = ssh_command(target, ssh_port, identity_file, &inspect);
    let output = run_output(&mut ssh, "remote volume inspection")?;
    parse_volume_inspection(&output.stdout, volume)
}

struct RemoteDoctorVerification {
    healthy: bool,
    bad_chunks: usize,
    verified_chunks: usize,
    destination_last_tx: u64,
    state_digest: String,
}

fn parse_remote_doctor_health(stdout: &[u8], context: &str) -> Result<RemoteDoctorVerification> {
    let remote: serde_json::Value = serde_json::from_str(
        std::str::from_utf8(stdout).context("remote doctor output was not UTF-8")?,
    )
    .context("remote doctor output was not JSON")?;
    let healthy = remote
        .get("healthy")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| anyhow!("remote doctor output missing boolean `healthy`"))?;
    let bad_chunks = json_usize(&remote, "bad_chunks")?;
    let missing_chunk_refs = json_usize(&remote, "missing_chunk_refs")?;
    let size_mismatch_files = json_usize(&remote, "size_mismatch_files")?;
    let missing_slab_files = json_usize(&remote, "missing_slab_files")?;
    let journal_gaps = json_usize(&remote, "journal_gaps")?;
    let corrupt_manifests = json_usize(&remote, "corrupt_manifests")?;
    let capability_key_ok = remote
        .get("capability_key_ok")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| anyhow!("remote doctor output missing boolean `capability_key_ok`"))?;
    let verified_chunks = json_usize(&remote, "chunks_checked")?;
    let destination_last_tx = json_u64(&remote, "last_tx")?;
    let state_digest = remote
        .get("state_digest")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("remote doctor output missing string `state_digest`"))?;
    if !fixed_hex(state_digest, 64) {
        return Err(anyhow!(
            "remote doctor `state_digest` is not 64 lowercase hex characters"
        ));
    }
    let structural_failure = missing_chunk_refs != 0
        || size_mismatch_files != 0
        || missing_slab_files != 0
        || journal_gaps != 0
        || corrupt_manifests != 0;
    if !healthy || bad_chunks != 0 || structural_failure || !capability_key_ok {
        return Err(anyhow!(
            "remote generation {context} failed verification (healthy={healthy}, bad_chunks={bad_chunks}, missing_chunk_refs={missing_chunk_refs}, size_mismatch_files={size_mismatch_files}, missing_slab_files={missing_slab_files}, journal_gaps={journal_gaps}, corrupt_manifests={corrupt_manifests}, capability_key_ok={capability_key_ok})"
        ));
    }
    Ok(RemoteDoctorVerification {
        healthy,
        bad_chunks,
        verified_chunks,
        destination_last_tx,
        state_digest: state_digest.to_string(),
    })
}

fn parse_remote_doctor_verification(
    stdout: &[u8],
    source_head: u64,
    source_state_digest: &str,
    generation: &str,
) -> Result<RemoteDoctorVerification> {
    let parsed = parse_remote_doctor_health(stdout, generation)?;
    if parsed.destination_last_tx != source_head {
        return Err(anyhow!(
            "remote generation head tx {} does not match quiesced source head tx {source_head}; destination symlink was not switched",
            parsed.destination_last_tx
        ));
    }
    if parsed.state_digest != source_state_digest {
        return Err(anyhow!(
            "remote generation state digest {} does not match source digest {source_state_digest} at tx {source_head}; the copies have diverged and must be reconciled manually",
            parsed.state_digest
        ));
    }
    Ok(parsed)
}

fn remote_doctor_identity(stdout: &[u8]) -> Result<Option<String>> {
    let remote: serde_json::Value = serde_json::from_str(
        std::str::from_utf8(stdout).context("remote doctor identity output was not UTF-8")?,
    )
    .context("remote doctor identity output was not JSON")?;
    match remote.get("volume_identity") {
        None => Err(anyhow!("remote doctor output missing `volume_identity`")),
        Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(identity)) => Ok(Some(identity.clone())),
        Some(_) => Err(anyhow!(
            "remote doctor `volume_identity` is neither a string nor null"
        )),
    }
}

fn validate_remote_doctor_identity(stdout: &[u8], expected: Option<&str>) -> Result<()> {
    let remote: serde_json::Value = serde_json::from_str(
        std::str::from_utf8(stdout).context("remote doctor identity output was not UTF-8")?,
    )
    .context("remote doctor identity output was not JSON")?;
    let actual = remote
        .get("volume_identity")
        .ok_or_else(|| anyhow!("remote doctor output missing `volume_identity`"))?;
    match (expected, actual) {
        (Some(expected), serde_json::Value::String(actual)) if actual == expected => Ok(()),
        (None, serde_json::Value::Null) => Ok(()),
        (Some(_), serde_json::Value::Null) => Err(anyhow!(
            "remote generation has no lineage identity although the source volume is identified"
        )),
        (None, serde_json::Value::String(_)) => Err(anyhow!(
            "remote generation has a lineage identity although the source volume does not"
        )),
        _ => Err(anyhow!(
            "remote generation lineage identity does not match the source volume"
        )),
    }
}

fn ssh_capability_probe_script(base: &str) -> String {
    let base = shell_quote(base);
    format!(
        "set -e; \
         probe={base}/.agentfs-capability.$$; \
         trap 'rm -f -- \"$probe\" \"$probe.copy\" \"$probe.moved\" \"$probe.link\" \"$probe.link2\" \"$probe.lock\"' EXIT; \
         printf probe > \"$probe\"; \
         cp --reflink=auto -p -- \"$probe\" \"$probe.copy\"; \
         mv -T -- \"$probe.copy\" \"$probe.moved\"; \
         cat -- \"$probe.moved\" >/dev/null; \
         ln -s -- \"$probe.moved\" \"$probe.link\"; \
         mv -T -- \"$probe.link\" \"$probe.link2\"; \
         observed=$(readlink -- \"$probe.link2\"); \
         test \"$observed\" = \"$probe.moved\"; \
         test b \\> a; \
         mkdir -- \"$probe.dir\"; \
         printf probe > \"$probe.dir/file\"; \
         rm -r --one-file-system -- \"$probe.dir\"; \
         exec 8>>\"$probe.lock\"; \
         flock -x -w 1 8; \
         sync -- \"$probe.moved\"; \
         sync -f -- \"$probe.moved\" {base}",
        base = base
    )
}

fn ssh_allocate_sequence_script(base: &str) -> String {
    let base = shell_quote(base);
    format!(
        "set -e; \
         exec 9>>{base}/replicate.lock; \
         flock -x -w 30 9; \
         seq=0; \
         if [ -f {base}/replicate.seq ]; then seq=$(cat -- {base}/replicate.seq); fi; \
         case \"$seq\" in ''|*[!0-9]*) echo 'invalid remote replication sequence' >&2; exit 44;; esac; \
         seq=$((seq + 1)); \
         tmp={base}/replicate.seq.$$; \
         printf '%s\\n' \"$seq\" > \"$tmp\"; \
         sync -- \"$tmp\"; \
         mv -T -- \"$tmp\" {base}/replicate.seq; \
         sync -- {base}; \
         printf '%016x\\n' \"$seq\"",
        base = base
    )
}

fn ssh_break_appendable_hardlinks_script(
    generation: &str,
    previous_generation: &str,
    relative_files: &[String],
) -> String {
    let mut script = "set -e".to_string();
    for relative in relative_files {
        let current = shell_quote(&format!("{generation}/{relative}"));
        let previous = shell_quote(&format!("{previous_generation}/{relative}"));
        // Keep the operator-controlled path quoted while letting the shell
        // expand the PID suffix; a literal `$$` would be a predictable temp name.
        let temporary = format!(
            "{}$$",
            shell_quote(&format!("{generation}/{relative}.break-links."))
        );
        script.push_str(&format!(
            "; if [ -f {current} ] && [ {current} -ef {previous} ]; then \
               cp --reflink=auto -p -- {current} {temporary}; \
               mv -T -- {temporary} {current}; \
             fi"
        ));
    }
    script
}

fn ssh_publish_script(
    base: &str,
    destination: &str,
    generation: &str,
    temp_link: &str,
    expected_identity: Option<&str>,
    allow_missing_identity: bool,
) -> String {
    let parent = remote_parent(destination);
    format!(
        "set -e; \
         LC_ALL=C; export LC_ALL; \
         exec 9>>{base}/replicate.lock; \
         flock -x -w 30 9; \
         if [ ! -d {generation} ] || [ -L {generation} ]; then \
           echo 'verified generation disappeared or is not a real directory' >&2; exit 45; \
         fi; \
         if [ -L {dest} ]; then \
           if ! current=$(readlink -- {dest}); then echo 'destination symlink could not be read' >&2; exit 41; fi; \
         elif [ -e {dest} ]; then \
           echo 'destination changed to a non-symlink before publication' >&2; exit 41; \
         else \
           current=''; \
         fi; \
         if [ -n \"$current\" ]; then \
           current_base=${{current%/*}}; \
           current_leaf=${{current##*/}}; \
           if [ \"$current_base\" != {base} ]; then echo 'remote replica generation is outside the managed base' >&2; exit 43; fi; \
           if [ -L \"$current\" ]; then echo 'remote replica generation is itself a symlink' >&2; exit 43; fi; \
           if [ -e \"$current\" ] && [ ! -d \"$current\" ]; then echo 'remote replica generation is not a directory' >&2; exit 43; fi; \
           case $current_leaf in ????????????????-????????????????) ;; *) echo 'remote replica generation has an unrecognized name' >&2; exit 43;; esac; \
           current_tx=${{current_leaf%%-*}}; \
           current_seq=${{current_leaf#*-}}; \
           case \"$current_tx$current_seq\" in *[!0-9a-f]*) echo 'remote replica generation is not lowercase hex' >&2; exit 43;; esac; \
           expected_identity={expected_identity}; \
           remote_identity=''; \
           identity_path=\"$current/volume.id\"; \
           if [ -L \"$identity_path\" ]; then echo 'remote replica lineage identity is a symlink' >&2; exit 48; fi; \
           if [ -e \"$identity_path\" ]; then \
             if [ ! -f \"$identity_path\" ]; then echo 'remote replica lineage identity is not a regular file' >&2; exit 48; fi; \
             if [ $(wc -c < \"$identity_path\") -ne 86 ]; then echo 'remote replica lineage identity is malformed' >&2; exit 48; fi; \
             remote_identity=$(cat -- \"$identity_path\"); \
           fi; \
           if [ -n \"$expected_identity\" ]; then \
             if [ -n \"$remote_identity\" ] && [ \"$remote_identity\" != \"$expected_identity\" ]; then echo 'remote replica belongs to a different volume lineage' >&2; exit 48; fi; \
             if [ -z \"$remote_identity\" ] && [ {allow_missing_identity} != 1 ]; then echo 'remote replica has no lineage identity; pass --adopt-unidentified-replica for a one-time legacy binding' >&2; exit 48; fi; \
           elif [ -n \"$remote_identity\" ]; then \
             echo 'remote replica has a lineage identity but the source volume does not' >&2; exit 48; \
           fi; \
           if [ \"$current\" \\> {generation} ]; then \
             echo 'remote replica already points at a newer generation' >&2; exit 42; \
           fi; \
         fi; \
         rm -f -- {tmp}; \
         ln -s -- {generation} {tmp}; \
         mv -T -- {tmp} {dest}; \
         test \"$(readlink -- {dest})\" = {generation} && sync -- {parent}",
        base = shell_quote(base),
        dest = shell_quote(destination),
        generation = shell_quote(generation),
        tmp = shell_quote(temp_link),
        parent = shell_quote(parent),
        expected_identity = shell_quote(expected_identity.unwrap_or("")),
        allow_missing_identity = if allow_missing_identity { 1 } else { 0 },
    )
}

fn managed_generation_leaf<'a>(base: &str, generation: &'a str) -> Result<&'a str> {
    let leaf = generation
        .strip_prefix(base)
        .and_then(|rest| rest.strip_prefix('/'))
        .ok_or_else(|| anyhow!("generation path is outside the managed generation base"))?;
    if generation_leaf(leaf).is_none() {
        return Err(anyhow!(
            "generation leaf `{leaf}` is not fixed-width lowercase hex <tx>-<sequence>"
        ));
    }
    Ok(leaf)
}

fn ssh_prune_generations_script(
    base: &str,
    destination: &str,
    generation: &str,
    keep: usize,
) -> Result<String> {
    if keep == 0 {
        return Err(anyhow!("--keep-generations must be at least 1"));
    }
    let protected = managed_generation_leaf(base, generation)?;
    Ok(format!(
        "set -e; \
         LC_ALL=C; export LC_ALL; \
         base={base}; protected={protected}; keep={keep}; \
         if [ -L \"$base\" ] || [ ! -d \"$base\" ]; then \
           echo 'generation base is missing or not a real directory' >&2; exit 46; \
         fi; \
         if [ -L {generation} ] || [ ! -d {generation} ]; then \
           echo 'published generation is missing or not a real directory' >&2; exit 46; \
         fi; \
         if [ {generation} != \"$base/$protected\" ]; then \
           echo 'published generation is outside the managed generation base' >&2; exit 46; \
         fi; \
         cd -P \"$base\"; \
         if [ -L \"./$protected\" ] || [ ! -d \"./$protected\" ]; then \
           echo 'published generation changed shape inside the managed base' >&2; exit 46; \
         fi; \
         if [ -L ./replicate.lock ]; then \
           echo 'replication lock is a symlink' >&2; exit 46; \
         fi; \
         if [ -e ./replicate.lock ] && [ ! -f ./replicate.lock ]; then \
           echo 'replication lock is not a regular file' >&2; exit 46; \
         fi; \
         exec 9>>./replicate.lock; \
         flock -x -w 30 9; \
         if [ ! -L {destination} ]; then \
           echo 'destination is not the published replication symlink' >&2; exit 46; \
         fi; \
         if ! current=$(readlink -- {destination}); then \
           echo 'destination symlink could not be read before retention pruning' >&2; exit 46; \
         fi; \
         if [ \"$current\" != \"$base/$protected\" ]; then \
           echo 'destination no longer points at the newly published generation' >&2; exit 46; \
         fi; \
         generation_count=0; seen_protected=0; \
         for path in ./* ./.[!.]* ./..?*; do \
           if [ ! -e \"$path\" ] && [ ! -L \"$path\" ]; then continue; fi; \
           leaf=${{path##*/}}; \
           case \"$leaf\" in \
             replicate.lock|replicate.seq) \
               if [ -L \"$path\" ] || [ ! -f \"$path\" ]; then \
                 echo 'replication metadata has an unexpected shape' >&2; exit 46; \
               fi; \
               continue;; \
           esac; \
           case \"$leaf\" in ????????????????-????????????????) ;; *) \
             echo 'unexpected entry in managed generation base' >&2; exit 46;; \
           esac; \
           tx=${{leaf%%-*}}; seq=${{leaf#*-}}; \
           case \"$tx$seq\" in *[!0-9a-f]*) \
             echo 'generation name is not lowercase hex' >&2; exit 46;; \
           esac; \
           if [ -L \"$path\" ] || [ ! -d \"$path\" ]; then \
             echo 'generation entry is not a real directory' >&2; exit 46; \
           fi; \
           generation_count=$((generation_count + 1)); \
           if [ \"$leaf\" = \"$protected\" ]; then seen_protected=1; fi; \
         done; \
         if [ \"$seen_protected\" != 1 ]; then \
           echo 'published generation is not a valid managed generation' >&2; exit 46; \
         fi; \
         if [ \"$generation_count\" -le \"$keep\" ]; then exit 0; fi; \
         prune_before=$((generation_count - keep)); \
         generation_index=0; prune_list=''; \
         for path in ./* ./.[!.]* ./..?*; do \
           if [ ! -e \"$path\" ] && [ ! -L \"$path\" ]; then continue; fi; \
           leaf=${{path##*/}}; \
           case \"$leaf\" in replicate.lock|replicate.seq) continue;; esac; \
           case \"$leaf\" in ????????????????-????????????????) ;; *) \
             echo 'managed generation base changed during retention scan' >&2; exit 47;; \
           esac; \
           tx=${{leaf%%-*}}; seq=${{leaf#*-}}; \
           case \"$tx$seq\" in *[!0-9a-f]*) \
             echo 'managed generation base changed during retention scan' >&2; exit 47;; \
           esac; \
           if [ -L \"$path\" ] || [ ! -d \"$path\" ]; then \
             echo 'managed generation shape changed during retention scan' >&2; exit 47; \
           fi; \
           generation_index=$((generation_index + 1)); \
           if [ \"$generation_index\" -le \"$prune_before\" ] && [ \"$leaf\" != \"$protected\" ]; then \
             prune_list=\"$prune_list$leaf \"; \
           fi; \
         done; \
         if [ \"$generation_index\" != \"$generation_count\" ]; then \
           echo 'managed generation set changed during retention scan' >&2; exit 47; \
         fi; \
         set -f; \
         for leaf in $prune_list; do \
           case \"$leaf\" in ????????????????-????????????????) ;; *) \
             echo 'internal retention selection was invalid' >&2; exit 47;; \
           esac; \
           tx=${{leaf%%-*}}; seq=${{leaf#*-}}; \
           case \"$tx$seq\" in *[!0-9a-f]*) \
             echo 'internal retention selection was not lowercase hex' >&2; exit 47;; \
           esac; \
           if [ \"$leaf\" = \"$protected\" ]; then \
             echo 'refusing to prune the newly published generation' >&2; exit 47; \
           fi; \
           candidate=./$leaf; \
           if [ -L \"$candidate\" ] || [ ! -d \"$candidate\" ]; then \
             echo 'selected generation changed shape before removal' >&2; exit 47; \
           fi; \
           rm -r --one-file-system -- \"$candidate\"; \
           printf '%s\\n' \"$leaf\"; \
         done; \
         sync -- .",
        base = shell_quote(base),
        destination = shell_quote(destination),
        generation = shell_quote(generation),
        protected = shell_quote(protected),
        keep = keep,
    ))
}

fn parse_pruned_generation_output(stdout: &[u8], protected: &str) -> Result<Vec<String>> {
    let stdout = std::str::from_utf8(stdout).context("retention prune output was not UTF-8")?;
    let mut pruned = Vec::new();
    for line in stdout.lines() {
        if generation_leaf(line).is_none() {
            return Err(anyhow!(
                "retention prune output contained malformed generation `{line}`"
            ));
        }
        if line == protected {
            return Err(anyhow!(
                "retention prune output reported the newly published generation"
            ));
        }
        if pruned
            .iter()
            .any(|existing: &String| existing.as_str() == line)
        {
            return Err(anyhow!(
                "retention prune output repeated generation `{line}`"
            ));
        }
        pruned.push(line.to_string());
    }
    Ok(pruned)
}

fn ssh_remote_identity_script(generation: &str) -> String {
    let generation = shell_quote(generation);
    format!(
        "set -e; \
         identity_path={generation}/volume.id; \
         if [ -L \"$identity_path\" ]; then echo 'remote replica lineage identity is a symlink' >&2; exit 48; fi; \
         if [ -e \"$identity_path\" ]; then \
           if [ ! -f \"$identity_path\" ]; then echo 'remote replica lineage identity is not a regular file' >&2; exit 48; fi; \
           if [ $(wc -c < \"$identity_path\") -ne 86 ]; then echo 'remote replica lineage identity is malformed' >&2; exit 48; fi; \
           printf 'AFSID:'; cat -- \"$identity_path\"; \
         else \
           printf 'AFSID-MISSING\\n'; \
         fi",
        generation = generation,
    )
}

fn status_ssh_command(
    volume: &Path,
    destination: &str,
    ssh: SshRestoreConfig<'_>,
    options: &VolumeOpenOptions,
) -> Result<SshStatusReport> {
    let SshRestoreConfig {
        remote_afs,
        remote_key_file,
        ssh_port,
        identity_file,
        local_external_key,
    } = ssh;
    if local_external_key != remote_key_file.is_some() {
        return Err(anyhow!(
            "external-key status requires both local --key-file and --remote-key-file; internal-key status requires neither"
        ));
    }
    let volume = volume
        .canonicalize()
        .with_context(|| format!("canonicalizing {}", volume.display()))?;
    if !volume.join("VOLUME").is_file() {
        return Err(agentfs::Error::NotVolume(volume.display().to_string()).into());
    }
    let source_identity = volume_identity_at(&volume)?;
    let source = Volume::open_read_only_with_options(&volume, options)?;
    let source_head = source.head_tx();
    let source_state_digest = source.state_digest();
    drop(source);

    let remote = parse_ssh_destination(destination)?;
    let generation_base = format!("{}.agentfs-generations", remote.path);
    let q_remote_path = shell_quote(&remote.path);
    let remote_afs_command = shell_quote_remote(remote_afs);
    let preflight = format!(
        "if ! {afs} --version >/dev/null 2>&1; then \
           echo 'remote afs is not executable or does not support --version' >&2; exit 40; \
         fi; \
         if [ ! -L {dest} ]; then \
           echo 'remote replica destination is not a managed symlink' >&2; exit 41; \
         fi; \
         readlink -- {dest}",
        afs = remote_afs_command,
        dest = q_remote_path,
    );
    let mut ssh = ssh_command(&remote.target, ssh_port, identity_file, &preflight);
    let output = run_output(&mut ssh, "remote replica status preflight")?;
    let generation = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if generation_link(&generation_base, &generation).is_none() {
        return Err(anyhow!(
            "remote replica symlink points outside the managed generation directory: {generation}"
        ));
    }

    let mut doctor = remote_afs_command.clone();
    if let Some(path) = remote_key_file {
        doctor.push_str(" --key-file ");
        doctor.push_str(&shell_quote_remote(path));
    }
    doctor.push_str(" doctor ");
    doctor.push_str(&shell_quote(&generation));
    let mut ssh = ssh_command(&remote.target, ssh_port, identity_file, &doctor);
    let output = run_output(&mut ssh, "remote replica status verification")?;
    let health = parse_remote_doctor_health(&output.stdout, &generation)?;
    validate_remote_doctor_identity(&output.stdout, source_identity.as_deref())?;
    let inspection = remote_volume_inspection(
        &remote.target,
        ssh_port,
        identity_file,
        &remote_afs_command,
        remote_key_file,
        &generation,
    )?;
    let published_tx =
        generation_link(&generation_base, &generation).expect("validated generation link");

    Ok(SshStatusReport {
        target: remote.target,
        destination: remote.path,
        generation_path: generation,
        published_tx,
        published_generation_mutated: inspection.last_tx != published_tx,
        writer_locked: inspection.writer_locked,
        source_last_tx: source_head,
        replica_last_tx: health.destination_last_tx,
        lag_transactions: source_head.saturating_sub(health.destination_last_tx),
        replica_ahead_transactions: health.destination_last_tx.saturating_sub(source_head),
        volume_identity: source_identity,
        identity_matches_source: true,
        state_matches_source: health.state_digest == source_state_digest,
        same_height_state_divergent: health.destination_last_tx == source_head
            && health.state_digest != source_state_digest,
        source_state_digest,
        replica_state_digest: health.state_digest.clone(),
        healthy: health.healthy,
        verified_chunks: health.verified_chunks,
        bad_chunks: health.bad_chunks,
    })
}

fn sync_local_directory(path: &Path) -> Result<()> {
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

fn rename_noreplace(source: &Path, destination: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt as _;

    match fs::symlink_metadata(destination) {
        Ok(_) => {
            return Err(anyhow!(
                "restore destination `{}` already exists",
                destination.display()
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let source_c = std::ffi::CString::new(source.as_os_str().as_bytes())
        .map_err(|_| anyhow!("restore staging path contains NUL"))?;
    let destination_c = std::ffi::CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| anyhow!("restore destination path contains NUL"))?;
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            source_c.as_ptr(),
            libc::AT_FDCWD,
            destination_c.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result != 0 {
        let error = std::io::Error::last_os_error();
        return Err(anyhow!(
            "atomic no-replace rename of `{}` to `{}` failed: {error}",
            source.display(),
            destination.display()
        ));
    }
    Ok(())
}

#[derive(Serialize)]
struct FailoverReplicaState {
    destination: String,
    last_tx: Option<u64>,
    state_digest: Option<String>,
    /// Epoch claimed on this replica during failover, if the claim ran.
    epoch: Option<u64>,
    error: Option<String>,
}

#[derive(Serialize)]
struct FailoverSshReport {
    target: String,
    promoted_tx: u64,
    promoted_state_digest: String,
    volume_identity: Option<String>,
    replicas: Vec<FailoverReplicaState>,
    claimed_epochs: usize,
    verified_chunks: usize,
    bad_chunks: usize,
}

/// One healthy synchronous replica observed for failover. All fields come
/// from a read-only remote doctor/inspect pair that must agree with each
/// other; a pending two-phase prepare disqualifies the replica because the
/// old primary is unreachable and the commit/abort outcome is ambiguous.
struct FailoverObservation {
    destination: String,
    last_tx: u64,
    state_digest: String,
}

fn observe_failover_replica(
    destination: &str,
    config: SshRestoreConfig<'_>,
    expected_identity: Option<&str>,
) -> Result<FailoverObservation> {
    let remote = parse_ssh_destination(destination)?;
    let remote_afs_command = shell_quote_remote(config.remote_afs);
    let q_path = shell_quote(&remote.path);
    let preflight = format!(
        "set -e; \
         if ! {afs} --version >/dev/null 2>&1; then echo 'remote afs is not executable' >&2; exit 40; fi; \
         if [ -L {path} ]; then echo 'synchronous replica destination must not be a symlink' >&2; exit 41; fi; \
         if [ ! -d {path} ]; then echo 'synchronous replica destination is not a volume directory' >&2; exit 41; fi; \
         test -f {path}/VOLUME",
        afs = remote_afs_command,
        path = q_path,
    );
    let mut ssh = ssh_command(
        &remote.target,
        config.ssh_port,
        config.identity_file,
        &preflight,
    );
    run_output(&mut ssh, "failover replica preflight")?;

    let mut doctor = remote_afs_command.clone();
    if let Some(key) = config.remote_key_file {
        doctor.push_str(" --key-file ");
        doctor.push_str(&shell_quote_remote(key));
    }
    doctor.push_str(" doctor ");
    doctor.push_str(&q_path);
    let mut ssh = ssh_command(
        &remote.target,
        config.ssh_port,
        config.identity_file,
        &doctor,
    );
    let output = run_output(&mut ssh, "failover replica verification")?;
    let health = parse_remote_doctor_health(&output.stdout, &remote.path)?;
    validate_remote_doctor_identity(&output.stdout, expected_identity)?;
    let inspection = remote_volume_inspection(
        &remote.target,
        config.ssh_port,
        config.identity_file,
        &remote_afs_command,
        config.remote_key_file,
        &remote.path,
    )?;
    if inspection.writer_locked != Some(false) {
        return Err(anyhow!(
            "replica writer lock is held or unknown; refuse to fail over through it"
        ));
    }
    if let Some(prepared_tx) = inspection.prepared_replication_tx {
        return Err(anyhow!(
            "replica has an ambiguous prepared transaction {prepared_tx}; resolve it before failover"
        ));
    }
    if health.destination_last_tx != inspection.last_tx
        || health.state_digest != inspection.state_digest
    {
        return Err(anyhow!(
            "replica doctor ({}, {}) disagrees with inspect ({}, {})",
            health.destination_last_tx,
            health.state_digest,
            inspection.last_tx,
            inspection.state_digest
        ));
    }
    Ok(FailoverObservation {
        destination: destination.to_string(),
        last_tx: inspection.last_tx,
        state_digest: inspection.state_digest,
    })
}

/// Pick the highest `(tx, digest)` agreed by at least `majority` replicas.
fn select_failover_candidate(
    observations: &[(u64, String)],
    majority: usize,
) -> Option<(u64, String)> {
    let mut groups: BTreeMap<(u64, String), usize> = BTreeMap::new();
    for (tx, digest) in observations {
        *groups.entry((*tx, digest.clone())).or_default() += 1;
    }
    groups
        .into_iter()
        .filter(|(_, count)| *count >= majority)
        .max_by_key(|((tx, _), _)| *tx)
        .map(|((tx, digest), _)| (tx, digest))
}

#[derive(Serialize)]
struct SyncReplicaStatus {
    destination: String,
    last_tx: Option<u64>,
    state_digest: Option<String>,
    prepared_replication_tx: Option<u64>,
    writer_locked: Option<bool>,
    replication_lease_epoch: Option<u64>,
    replication_lease_expires_unix_ms: Option<u64>,
    replication_membership: Vec<String>,
    membership_matches_requested: Option<bool>,
    matches_source: Option<bool>,
    lag_transactions: Option<u64>,
    ahead_transactions: Option<u64>,
    same_height_divergent: Option<bool>,
    verified_chunks: Option<usize>,
    error: Option<String>,
}

#[derive(Serialize)]
struct SyncStatusReport {
    source_last_tx: u64,
    source_state_digest: String,
    majority_last_tx: Option<u64>,
    majority_state_digest: Option<String>,
    majority_agrees_with_source: bool,
    replicas: Vec<SyncReplicaStatus>,
}

fn sync_replica_status(
    destination: &str,
    config: SshRestoreConfig<'_>,
    source_tx: u64,
    source_digest: &str,
    source_identity: Option<&str>,
    membership: &[String],
) -> SyncReplicaStatus {
    let observed = (|| -> Result<(VolumeInspection, RemoteDoctorVerification)> {
        let remote = parse_ssh_destination(destination)?;
        let remote_afs_command = shell_quote_remote(config.remote_afs);
        let mut doctor = remote_afs_command.clone();
        if let Some(key) = config.remote_key_file {
            doctor.push_str(" --key-file ");
            doctor.push_str(&shell_quote_remote(key));
        }
        doctor.push_str(" doctor ");
        doctor.push_str(&shell_quote(&remote.path));
        let mut ssh = ssh_command(
            &remote.target,
            config.ssh_port,
            config.identity_file,
            &doctor,
        );
        let output = run_output(&mut ssh, "sync replica verification")?;
        let health = parse_remote_doctor_health(&output.stdout, &remote.path)?;
        validate_remote_doctor_identity(&output.stdout, source_identity)?;
        let inspection = remote_volume_inspection(
            &remote.target,
            config.ssh_port,
            config.identity_file,
            &remote_afs_command,
            config.remote_key_file,
            &remote.path,
        )?;
        Ok((inspection, health))
    })();
    match observed {
        Ok((inspection, health)) => SyncReplicaStatus {
            destination: destination.to_string(),
            last_tx: Some(inspection.last_tx),
            state_digest: Some(inspection.state_digest.clone()),
            prepared_replication_tx: inspection.prepared_replication_tx,
            writer_locked: inspection.writer_locked,
            replication_lease_epoch: inspection.replication_lease_epoch,
            replication_lease_expires_unix_ms: inspection.replication_lease_expires_unix_ms,
            replication_membership: inspection.replication_membership.clone(),
            membership_matches_requested: if inspection.replication_membership.is_empty() {
                None
            } else {
                Some(inspection.replication_membership == canonical_membership(membership))
            },
            matches_source: Some(
                inspection.last_tx == source_tx && inspection.state_digest == source_digest,
            ),
            lag_transactions: (inspection.last_tx < source_tx)
                .then(|| source_tx - inspection.last_tx),
            ahead_transactions: (inspection.last_tx > source_tx)
                .then(|| inspection.last_tx - source_tx),
            same_height_divergent: Some(
                inspection.last_tx == source_tx && inspection.state_digest != source_digest,
            ),
            verified_chunks: Some(health.verified_chunks),
            error: None,
        },
        Err(error) => SyncReplicaStatus {
            destination: destination.to_string(),
            last_tx: None,
            state_digest: None,
            prepared_replication_tx: None,
            writer_locked: None,
            replication_lease_epoch: None,
            replication_lease_expires_unix_ms: None,
            replication_membership: Vec::new(),
            membership_matches_requested: None,
            matches_source: None,
            lag_transactions: None,
            ahead_transactions: None,
            same_height_divergent: None,
            verified_chunks: None,
            error: Some(format!("{error:#}")),
        },
    }
}

/// Read-only status of a synchronous replica set. `safe` is true only when a
/// majority of replicas agree on exactly the source head/digest and no
/// replica is ahead, same-height divergent, or holding a prepared
/// transaction. Never claims an epoch or writes to a replica.
fn status_sync_ssh_command(
    volume: &Path,
    replicas: &[String],
    config: SshRestoreConfig<'_>,
    options: &VolumeOpenOptions,
) -> Result<(SyncStatusReport, bool)> {
    use std::collections::BTreeSet;
    if replicas.is_empty() {
        return Err(anyhow!("status-sync-ssh requires at least one --replica"));
    }
    let unique: BTreeSet<&String> = replicas.iter().collect();
    if unique.len() != replicas.len() {
        return Err(anyhow!("duplicate --replica destinations"));
    }
    if config.local_external_key != config.remote_key_file.is_some() {
        return Err(anyhow!(
            "external-key status requires both local --key-file and --remote-key-file; internal-key status requires neither"
        ));
    }
    let majority = replicas.len() / 2 + 1;
    let (source_tx, source_digest) = {
        let source = open_read_volume(volume, None, options)?;
        (source.head_tx(), source.state_digest())
    };
    let source_identity = volume_identity_at(volume)?;
    let statuses: Vec<SyncReplicaStatus> = replicas
        .iter()
        .map(|destination| {
            sync_replica_status(
                destination,
                config,
                source_tx,
                &source_digest,
                source_identity.as_deref(),
                replicas,
            )
        })
        .collect();
    let agreeing: Vec<(u64, String)> = statuses
        .iter()
        .filter(|status| {
            status.error.is_none()
                && status.prepared_replication_tx.is_none()
                && status.writer_locked == Some(false)
        })
        .filter_map(|status| Some((status.last_tx?, status.state_digest.clone()?)))
        .collect();
    let candidate = select_failover_candidate(&agreeing, majority);
    let majority_agrees_with_source = candidate == Some((source_tx, source_digest.clone()));
    let unsafe_replica = statuses.iter().any(|status| {
        status.same_height_divergent == Some(true)
            || status.ahead_transactions.is_some()
            || status.prepared_replication_tx.is_some()
            || status.membership_matches_requested == Some(false)
            || status.writer_locked != Some(false) && status.error.is_none()
    });
    let safe = majority_agrees_with_source && !unsafe_replica;
    Ok((
        SyncStatusReport {
            source_last_tx: source_tx,
            source_state_digest: source_digest,
            majority_last_tx: candidate.as_ref().map(|(tx, _)| *tx),
            majority_state_digest: candidate.map(|(_, digest)| digest),
            majority_agrees_with_source,
            replicas: statuses,
        },
        safe,
    ))
}

fn failover_ssh_command(
    volume: &Path,
    replicas: &[String],
    target: &Path,
    config: SshRestoreConfig<'_>,
    options: &VolumeOpenOptions,
    break_lease: bool,
    adopt_membership: bool,
) -> Result<FailoverSshReport> {
    if replicas.is_empty() {
        return Err(anyhow!("failover-ssh requires at least one --replica"));
    }
    let unique: std::collections::BTreeSet<&String> = replicas.iter().collect();
    if unique.len() != replicas.len() {
        return Err(anyhow!("duplicate --replica destinations"));
    }
    let majority = replicas.len() / 2 + 1;
    if config.local_external_key != config.remote_key_file.is_some() {
        return Err(anyhow!(
            "external-key failover requires both local --key-file and --remote-key-file; internal-key failover requires neither"
        ));
    }
    if probe_writer_lock(volume) != Some(false) {
        return Err(anyhow!(
            "old primary `{}` is still writable or its writer lock is unprobeable; quiesce it before failover",
            volume.display()
        ));
    }
    if fs::symlink_metadata(target).is_ok() {
        return Err(anyhow!(
            "failover target `{}` already exists; promote into a fresh directory",
            target.display()
        ));
    }
    let parent_input = target
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent_input)
        .with_context(|| format!("creating failover parent {}", parent_input.display()))?;
    let parent = parent_input
        .canonicalize()
        .with_context(|| format!("canonicalizing failover parent {}", parent_input.display()))?;
    let leaf = target
        .file_name()
        .ok_or_else(|| anyhow!("failover target must name a directory leaf"))?;
    let final_target = parent.join(leaf);
    if fs::symlink_metadata(&final_target).is_ok() {
        return Err(anyhow!(
            "failover target `{}` already exists; promote into a fresh directory",
            final_target.display()
        ));
    }

    let source_identity = volume_identity_at(volume)?;
    let mut observations = Vec::new();
    let mut states: Vec<FailoverReplicaState> = Vec::new();
    for destination in replicas {
        match observe_failover_replica(destination, config, source_identity.as_deref()) {
            Ok(observation) => {
                states.push(FailoverReplicaState {
                    destination: destination.clone(),
                    last_tx: Some(observation.last_tx),
                    state_digest: Some(observation.state_digest.clone()),
                    epoch: None,
                    error: None,
                });
                observations.push(observation);
            }
            Err(error) => states.push(FailoverReplicaState {
                destination: destination.clone(),
                last_tx: None,
                state_digest: None,
                epoch: None,
                error: Some(format!("{error:#}")),
            }),
        }
    }
    if observations.len() < majority {
        return Err(anyhow!(
            "only {} of {} replicas are healthy; a majority ({majority}) is required for failover\n{}",
            observations.len(),
            replicas.len(),
            serde_json::to_string_pretty(&states).unwrap_or_default()
        ));
    }
    let candidate = select_failover_candidate(
        &observations
            .iter()
            .map(|observation| (observation.last_tx, observation.state_digest.clone()))
            .collect::<Vec<_>>(),
        majority,
    );
    let Some((promoted_tx, promoted_digest)) = candidate else {
        return Err(anyhow!(
            "no replica state is agreed by a majority ({majority}); refusing to choose a divergent head\n{}",
            serde_json::to_string_pretty(&states).unwrap_or_default()
        ));
    };

    // Fence the old primary: claim a newer epoch on every healthy replica.
    // Any writer still holding older epochs can no longer prepare or commit.
    let mut claimed_epochs = 0usize;
    let mut claimed: BTreeMap<String, u64> = BTreeMap::new();
    for observation in &observations {
        match SshReplicationEndpoint::new_with_options(
            &observation.destination,
            config,
            break_lease,
            replicas,
            adopt_membership,
        ) {
            Ok(endpoint) => {
                claimed.insert(observation.destination.clone(), endpoint.epoch);
                claimed_epochs += 1;
            }
            Err(error) => {
                if let Some(state) = states
                    .iter_mut()
                    .find(|state| state.destination == observation.destination)
                {
                    state.error = Some(format!("epoch claim failed: {error:#}"));
                }
            }
        }
    }
    if claimed_epochs < majority {
        return Err(anyhow!(
            "claimed a fencing epoch on only {claimed_epochs} of {} replicas; a majority ({majority}) is required",
            replicas.len()
        ));
    }
    for state in &mut states {
        state.epoch = claimed.get(&state.destination).copied();
    }

    let source = observations
        .iter()
        .find(|observation| {
            observation.last_tx == promoted_tx
                && observation.state_digest == promoted_digest
                && claimed.contains_key(&observation.destination)
        })
        .ok_or_else(|| anyhow!("no replica with the agreed head could be fenced for promotion"))?;
    let remote = parse_ssh_destination(&source.destination)?;

    let unique_suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let staging = parent.join(format!(
        ".{}.agentfs-failover-tmp-{}-{unique_suffix}",
        leaf.to_string_lossy(),
        std::process::id()
    ));
    fs::create_dir(&staging)
        .with_context(|| format!("creating failover staging directory {}", staging.display()))?;

    let populate_and_verify = || -> Result<(usize, usize)> {
        let mut rsync = Command::new("rsync");
        rsync
            .arg("-as")
            .arg("--no-links")
            .arg("--checksum")
            .arg("--fsync")
            .arg("--timeout=60")
            .arg("--delete")
            .arg("--delete-excluded")
            .arg("-e")
            .arg(ssh_transport(config.ssh_port, config.identity_file));
        for rule in ssh_replication_rsync_rules(!config.local_external_key) {
            rsync.arg(rule);
        }
        rsync
            .arg(format!("{}:{}/", remote.target, remote.path))
            .arg(format!("{}/", staging.display()));
        run_output(&mut rsync, "failover replica transfer")?;
        for directory in ["journal", "manifests", "slabs"] {
            sync_local_directory(&staging.join(directory))?;
        }
        sync_local_directory(&staging)?;

        let restored = Volume::open_read_only_with_options(&staging, options)?;
        let head = restored.head_tx();
        let digest = restored.state_digest();
        let verify = restored.verify()?;
        drop(restored);
        if head != promoted_tx || digest != promoted_digest {
            return Err(anyhow!(
                "copied replica is at tx {head} digest {digest}, expected tx {promoted_tx} digest {promoted_digest}"
            ));
        }
        if verify.bad_chunks != 0 {
            return Err(anyhow!(
                "copied replica verification found {} bad chunks",
                verify.bad_chunks
            ));
        }
        if volume_identity_at(&staging)? != source_identity {
            return Err(anyhow!(
                "copied replica lineage identity does not match the old primary"
            ));
        }
        Ok((verify.chunks_checked, verify.bad_chunks))
    };

    let (verified_chunks, bad_chunks) = match populate_and_verify() {
        Ok(result) => result,
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            return Err(error);
        }
    };

    if let Err(error) = rename_noreplace(&staging, &final_target) {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }
    sync_local_directory(&parent)?;

    // Promote: open writable (takes the writer lock, completes crash
    // recovery) and checkpoint the agreed head as the new primary.
    let promoted = Volume::open_with_options(&final_target, options)?;
    let promoted_tx = promoted.checkpoint()?;
    drop(promoted);

    Ok(FailoverSshReport {
        target: final_target.display().to_string(),
        promoted_tx,
        promoted_state_digest: promoted_digest,
        volume_identity: source_identity,
        replicas: states,
        claimed_epochs,
        verified_chunks,
        bad_chunks,
    })
}

fn restore_ssh_command(
    source: &str,
    destination: &Path,
    ssh: SshRestoreConfig<'_>,
    options: &VolumeOpenOptions,
) -> Result<SshRestoreReport> {
    let SshRestoreConfig {
        remote_afs,
        remote_key_file,
        ssh_port,
        identity_file,
        local_external_key,
    } = ssh;
    if local_external_key != remote_key_file.is_some() {
        return Err(anyhow!(
            "external-key restore requires both local --key-file and --remote-key-file; internal-key restore requires neither"
        ));
    }
    let remote = parse_ssh_destination(source)?;
    if fs::symlink_metadata(destination).is_ok() {
        return Err(anyhow!(
            "restore destination `{}` already exists; restore into a fresh directory",
            destination.display()
        ));
    }
    let parent_input = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent_input)
        .with_context(|| format!("creating restore parent {}", parent_input.display()))?;
    let parent = parent_input
        .canonicalize()
        .with_context(|| format!("canonicalizing restore parent {}", parent_input.display()))?;
    let leaf = destination
        .file_name()
        .ok_or_else(|| anyhow!("restore destination must name a directory leaf"))?;
    let final_destination = parent.join(leaf);
    if fs::symlink_metadata(&final_destination).is_ok() {
        return Err(anyhow!(
            "restore destination `{}` already exists; restore into a fresh directory",
            final_destination.display()
        ));
    }

    let generation_base = format!("{}.agentfs-generations", remote.path);
    let q_remote_path = shell_quote(&remote.path);
    let remote_afs_command = shell_quote_remote(remote_afs);
    let preflight = format!(
        "for cmd in rsync readlink; do \
           if ! command -v \"$cmd\" >/dev/null 2>&1; then \
             echo \"missing remote command: $cmd\" >&2; exit 40; \
           fi; \
         done; \
         if ! {afs} --version >/dev/null 2>&1; then \
           echo 'remote afs is not executable or does not support --version' >&2; exit 40; \
         fi; \
         if [ ! -L {dest} ]; then \
           echo 'remote replica destination is not a managed symlink' >&2; exit 41; \
         fi; \
         readlink -- {dest}",
        afs = remote_afs_command,
        dest = q_remote_path,
    );
    let mut ssh = ssh_command(&remote.target, ssh_port, identity_file, &preflight);
    let output = run_output(&mut ssh, "remote replica restore preflight")?;
    let generation = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if generation_link(&generation_base, &generation).is_none() {
        return Err(anyhow!(
            "remote replica symlink points outside the managed generation directory: {generation}"
        ));
    }

    let mut doctor = remote_afs_command.clone();
    if let Some(path) = remote_key_file {
        doctor.push_str(" --key-file ");
        doctor.push_str(&shell_quote_remote(path));
    }
    doctor.push_str(" doctor ");
    doctor.push_str(&shell_quote(&generation));
    let mut ssh = ssh_command(&remote.target, ssh_port, identity_file, &doctor);
    let doctor_output = run_output(&mut ssh, "remote replica restore verification")?;
    let remote_health = parse_remote_doctor_health(&doctor_output.stdout, &generation)?;
    let remote_identity = remote_doctor_identity(&doctor_output.stdout)?;

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let staging = parent.join(format!(
        ".{}.agentfs-restore-tmp-{}-{unique}",
        leaf.to_string_lossy(),
        std::process::id()
    ));
    fs::create_dir(&staging)
        .with_context(|| format!("creating restore staging directory {}", staging.display()))?;

    let transfer_and_verify = || -> Result<(f64, f64, usize, usize)> {
        let mut rsync = Command::new("rsync");
        rsync
            .arg("-as")
            .arg("--no-links")
            .arg("--checksum")
            .arg("--fsync")
            .arg("--timeout=60")
            .arg("--delete")
            .arg("--delete-excluded")
            .arg("-e")
            .arg(ssh_transport(ssh_port, identity_file));
        for rule in ssh_replication_rsync_rules(!local_external_key) {
            rsync.arg(rule);
        }
        rsync
            .arg(format!("{}:{}/", remote.target, generation))
            .arg(format!("{}/", staging.display()));
        let transfer_start = Instant::now();
        run_output(&mut rsync, "SSH restore transfer")?;
        let transfer_seconds = transfer_start.elapsed().as_secs_f64();
        for directory in ["journal", "manifests", "slabs"] {
            sync_local_directory(&staging.join(directory))?;
        }
        sync_local_directory(&staging)?;

        let verification_start = Instant::now();
        let restored = Volume::open_read_only_with_options(&staging, options)?;
        if restored.head_tx() != remote_health.destination_last_tx {
            return Err(anyhow!(
                "restored head tx {} does not match verified remote generation tx {}",
                restored.head_tx(),
                remote_health.destination_last_tx
            ));
        }
        let verify = restored.verify()?;
        let restored_state_digest = restored.state_digest();
        drop(restored);
        if verify.bad_chunks != 0 {
            return Err(anyhow!(
                "restored volume verification found {} bad chunks",
                verify.bad_chunks
            ));
        }
        if restored_state_digest != remote_health.state_digest {
            return Err(anyhow!(
                "restored state digest {restored_state_digest} does not match verified remote digest {}",
                remote_health.state_digest
            ));
        }
        let restored_identity = volume_identity_at(&staging)?;
        if restored_identity != remote_identity {
            return Err(anyhow!(
                "restored lineage identity {:?} does not match remote doctor identity {:?}",
                restored_identity,
                remote_identity
            ));
        }
        let verification_seconds = verification_start.elapsed().as_secs_f64();
        Ok((
            transfer_seconds,
            verification_seconds,
            verify.chunks_checked,
            verify.bad_chunks,
        ))
    };

    let (transfer_seconds, verification_seconds, verified_chunks, bad_chunks) =
        match transfer_and_verify() {
            Ok(report) => report,
            Err(error) => {
                let _ = fs::remove_dir_all(&staging);
                return Err(error);
            }
        };

    if let Err(error) = rename_noreplace(&staging, &final_destination) {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }
    sync_local_directory(&parent)?;

    Ok(SshRestoreReport {
        target: remote.target,
        source_generation: generation,
        destination: final_destination.display().to_string(),
        last_tx: remote_health.destination_last_tx,
        volume_identity: remote_identity,
        state_digest: remote_health.state_digest,
        healthy: remote_health.healthy,
        verified_chunks,
        bad_chunks,
        transfer_seconds,
        verification_seconds,
    })
}

fn replicate_ssh_command(
    volume: &Path,
    destination: &str,
    ssh: SshReplicationConfig<'_>,
    options: &VolumeOpenOptions,
) -> Result<SshReplicationReport> {
    let SshReplicationConfig {
        remote_afs,
        remote_key_file,
        ssh_port,
        identity_file,
        local_external_key,
        keep_generations,
        adopt_unidentified_replica,
    } = ssh;
    if matches!(keep_generations, Some(0)) {
        return Err(anyhow!("--keep-generations must be at least 1"));
    }
    if local_external_key != remote_key_file.is_some() {
        return Err(anyhow!(
            "external-key replication requires both local --key-file and --remote-key-file; internal-key replication requires neither"
        ));
    }
    let destination = parse_ssh_destination(destination)?;
    let volume = volume
        .canonicalize()
        .with_context(|| format!("canonicalizing {}", volume.display()))?;
    if !volume.join("VOLUME").is_file() {
        return Err(agentfs::Error::NotVolume(volume.display().to_string()).into());
    }

    let source_identity = volume_identity_at(&volume)?;

    let generation_base = format!("{}.agentfs-generations", destination.path);
    let q_destination = shell_quote(&destination.path);
    let q_generation_base = shell_quote(&generation_base);
    let remote_afs_command = shell_quote_remote(remote_afs);

    // Remote preflight happens before quiescing the source. The generation
    // sequence is allocated only after the source snapshot is stable, so its
    // order matches the order of quiesced source generations on this remote.
    let preflight = format!(
        "for cmd in rsync flock readlink mv ln mkdir sync cp cat rm wc; do \
           if ! command -v \"$cmd\" >/dev/null 2>&1; then \
             echo \"missing remote command: $cmd\" >&2; exit 40; \
           fi; \
         done; \
         if ! {afs} --version >/dev/null 2>&1; then \
           echo 'remote afs is not executable or does not support --version' >&2; exit 40; \
         fi; \
         if [ -e {dest} ] && [ ! -L {dest} ]; then \
           echo 'destination exists and is not a managed symlink' >&2; exit 41; \
         fi; \
         if [ -L {dest} ]; then readlink -- {dest}; fi",
        dest = q_destination,
        afs = remote_afs_command
    );
    let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &preflight);
    let output = run_output(&mut ssh, "remote destination preflight")?;
    let current = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let previous_generation = if current.is_empty() {
        None
    } else {
        if generation_link(&generation_base, &current).is_none() {
            return Err(anyhow!(
                "destination symlink points outside the managed generation directory: {current}"
            ));
        }
        Some(current)
    };

    if let Some(current_generation) = previous_generation.as_deref() {
        let inspection = remote_volume_inspection(
            &destination.target,
            ssh_port,
            identity_file,
            &remote_afs_command,
            remote_key_file,
            current_generation,
        )?;
        let published_tx = generation_link(&generation_base, current_generation)
            .expect("validated generation link");
        if inspection.last_tx != published_tx {
            return Err(anyhow!(
                "published remote generation was mutated after publication (published tx {published_tx}, current tx {}); it may be a failover writer and must be reconciled manually instead of overwritten",
                inspection.last_tx
            ));
        }
        if inspection.writer_locked != Some(false) {
            return Err(anyhow!(
                "published remote generation is or may be open by a writer; refusing to replicate over a possible failover writer"
            ));
        }
    }

    let mut allow_unidentified_remote = false;
    if let Some(current_generation) = previous_generation.as_deref() {
        let script = ssh_remote_identity_script(current_generation);
        let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &script);
        let output = run_output(&mut ssh, "remote replica lineage identity check")?;
        let missing = b"AFSID-MISSING\n".as_slice();
        let prefixed = b"AFSID:".as_slice();
        let remote_matches_source = if output.stdout == missing {
            None
        } else if output.stdout.starts_with(prefixed) {
            Some(&output.stdout[prefixed.len()..])
        } else {
            return Err(anyhow!(
                "remote replica lineage identity output was malformed or contaminated"
            ));
        };
        match (source_identity.as_deref(), remote_matches_source) {
            (Some(source), Some(remote)) => {
                let expected = format!("agentfs-volume-id-v1:{source}\n");
                if remote != expected.as_bytes() {
                    return Err(anyhow!(
                        "remote replica lineage identity does not match the source volume (or is malformed)"
                    ));
                }
            }
            (None, Some(_)) => {
                return Err(anyhow!(
                    "remote replica has a lineage identity but the source volume does not; run `afs adopt-volume-id` on the source after reconciling lineage"
                ));
            }
            (Some(_), None) => {
                if !adopt_unidentified_replica {
                    return Err(anyhow!(
                        "remote replica has no lineage identity; pass --adopt-unidentified-replica only after verifying it is a pre-identity replica of this source"
                    ));
                }
                allow_unidentified_remote = true;
            }
            (None, None) => {}
        }
    }

    let mkdir_base = format!("mkdir -p -- {base}", base = q_generation_base);
    let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &mkdir_base);
    run_output(&mut ssh, "remote generation base initialization")?;

    // Exercise the non-portable shell/file-system semantics before quiescing
    // the source. A missing GNU or filesystem capability should fail here, not
    // after writers have been paused for a full byte transfer.
    let capability_probe = ssh_capability_probe_script(&generation_base);
    let mut ssh = ssh_command(
        &destination.target,
        ssh_port,
        identity_file,
        &capability_probe,
    );
    run_output(&mut ssh, "remote capability probe")?;

    // If the published generation is already at the currently committed
    // source head, verify it without holding the writer-pausing snapshot
    // lock. Re-read the head after verification: transaction ids are monotone,
    // so equality proves no committed write was skipped by this no-op round.
    // If anything changes or verification fails, fall through to a normal
    // quiesced transfer so corruption can be repaired or fail closed.
    if let Some(current_generation) = previous_generation.as_deref() {
        let unlocked_source = Volume::open_read_only_with_options(&volume, options)?;
        let current_matches_unlocked_head = generation_link(&generation_base, current_generation)
            == Some(unlocked_source.head_tx());
        drop(unlocked_source);
        if current_matches_unlocked_head {
            let verification_start = Instant::now();
            let mut doctor = remote_afs_command.clone();
            if let Some(path) = remote_key_file {
                doctor.push_str(" --key-file ");
                doctor.push_str(&shell_quote_remote(path));
            }
            doctor.push_str(" doctor ");
            doctor.push_str(&shell_quote(current_generation));
            let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &doctor);
            if let Ok(output) = run_output(&mut ssh, "current remote replica verification") {
                let unlocked_source = Volume::open_read_only_with_options(&volume, options)?;
                let unlocked_head = unlocked_source.head_tx();
                let unlocked_state_digest = unlocked_source.state_digest();
                drop(unlocked_source);
                let usable = parse_remote_doctor_verification(
                    &output.stdout,
                    unlocked_head,
                    &unlocked_state_digest,
                    current_generation,
                )
                .and_then(|report| {
                    validate_remote_doctor_identity(&output.stdout, source_identity.as_deref())
                        .map(|()| report)
                });
                if let Err(error) = &usable {
                    if error.to_string().contains("state digest") {
                        return Err(anyhow!(
                            "published remote replica has diverged from the source at the same transaction height and must be reconciled manually: {error}"
                        ));
                    }
                }
                if let Ok(report) = usable {
                    return Ok(SshReplicationReport {
                        target: destination.target,
                        destination: destination.path,
                        generation_path: current_generation.to_string(),
                        source_last_tx: unlocked_head,
                        destination_last_tx: report.destination_last_tx,
                        healthy: report.healthy,
                        verified_chunks: report.verified_chunks,
                        bad_chunks: report.bad_chunks,
                        transfer_seconds: 0.0,
                        verification_seconds: verification_start.elapsed().as_secs_f64(),
                        pruned_generations: Vec::new(),
                        skipped_unchanged: true,
                    });
                }
            }
        }
    }

    // Hold the same interprocess snapshot lock as live backups across the
    // network byte transfer. Writers can resume as soon as the stable
    // generation exists remotely; verification and symlink publication do not
    // need to block the source.
    let snapshot = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(volume.join("snapshot.lock"))?;
    rustix::fs::flock(&snapshot, rustix::fs::FlockOperation::LockExclusive)
        .map_err(std::io::Error::from)?;
    let (source_head, source_state_digest) = {
        let source = Volume::open_read_only_with_options(&volume, options)?;
        (source.head_tx(), source.state_digest())
    };
    let appendable_files = newest_appendable_replication_files(&volume)?;

    let allocate = ssh_allocate_sequence_script(&generation_base);
    let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &allocate);
    let output = run_output(&mut ssh, "remote generation sequence allocation")?;
    let sequence = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !fixed_hex(&sequence, 16) {
        return Err(anyhow!(
            "remote generation sequence allocation returned malformed hex `{sequence}`"
        ));
    }
    let generation = format!("{generation_base}/{source_head:016x}-{sequence}");
    let q_generation = shell_quote(&generation);

    // A tx-plus-sequence generation must be fresh. If a counter collision or
    // restored remote state makes it already exist, fail closed rather than
    // rsyncing into a directory that may have been published before.
    let mkdir = format!("mkdir -- {generation}", generation = q_generation);
    let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &mkdir);
    run_output(&mut ssh, "remote generation initialization")?;

    let mut rsync = Command::new("rsync");
    rsync
        .arg("-as")
        .arg("--no-links")
        .arg("--checksum")
        .arg("--fsync")
        .arg("--timeout=60")
        .arg("--delete")
        .arg("--delete-excluded")
        .arg("-e")
        .arg(ssh_transport(ssh_port, identity_file));
    if let Some(previous) = previous_generation.as_deref() {
        rsync.arg(format!("--link-dest={previous}"));
    }
    for rule in ssh_replication_rsync_rules(!local_external_key) {
        rsync.arg(rule);
    }
    rsync
        .arg(format!("{}/", volume.display()))
        .arg(format!("{}:{}/", destination.target, generation));

    let transfer_start = Instant::now();
    let mut transfer_result = run_output(&mut rsync, "SSH replication transfer");
    if transfer_result.is_ok() && !appendable_files.is_empty() {
        if let Some(previous) = previous_generation.as_deref() {
            // rsync's link-dest sharing is safe for sealed segments, but the
            // newest journal and slab are appendable. Copy just those files
            // (reflinking where the remote filesystem supports it) so a future
            // writable failover cannot mutate an earlier rollback generation
            // through a shared inode.
            let break_links =
                ssh_break_appendable_hardlinks_script(&generation, previous, &appendable_files);
            let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &break_links);
            transfer_result = run_output(&mut ssh, "remote appendable-file hardlink separation");
        }
    }
    drop(snapshot);
    transfer_result?;
    let transfer_seconds = transfer_start.elapsed().as_secs_f64();

    // rsync's per-file fsync is not enough evidence for the directory entries
    // that make the generation visible. syncfs the generation filesystem before
    // trusting verification as a crash-durable remote generation.
    let sync_generation = format!(
        "sync -f -- {base} {generation}",
        base = q_generation_base,
        generation = q_generation
    );
    let mut ssh = ssh_command(
        &destination.target,
        ssh_port,
        identity_file,
        &sync_generation,
    );
    run_output(&mut ssh, "remote generation durability sync")?;

    let verification_start = Instant::now();
    let mut doctor = remote_afs_command.clone();
    if let Some(path) = remote_key_file {
        doctor.push_str(" --key-file ");
        doctor.push_str(&shell_quote_remote(path));
    }
    doctor.push_str(" doctor ");
    doctor.push_str(&q_generation);
    let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &doctor);
    let output = run_output(&mut ssh, "remote replica verification")?;
    let verification_seconds = verification_start.elapsed().as_secs_f64();
    let RemoteDoctorVerification {
        healthy,
        bad_chunks,
        verified_chunks,
        destination_last_tx,
        state_digest: _,
    } = parse_remote_doctor_verification(
        &output.stdout,
        source_head,
        &source_state_digest,
        &generation,
    )?;
    validate_remote_doctor_identity(&output.stdout, source_identity.as_deref())?;

    // Serialize concurrent publishers on the remote host. Generation names
    // are fixed-width `<tx>-<sequence>` lowercase hex, so C-locale lexical
    // comparison is also quiesced-generation order. An older verified
    // generation can publish first, but never overwrite a newer one.
    let temp_link = format!("{}.agentfs-link.{}", destination.path, std::process::id());
    let publish_identity = source_identity
        .as_deref()
        .map(|identity| format!("agentfs-volume-id-v1:{identity}"));
    let publish = ssh_publish_script(
        &generation_base,
        &destination.path,
        &generation,
        &temp_link,
        publish_identity.as_deref(),
        allow_unidentified_remote,
    );
    let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &publish);
    run_output(&mut ssh, "remote replica publication")?;

    // Retention is deliberately post-publication: a scan/refusal or partial
    // cleanup failure can never roll back the already verified replica switch.
    // The remote script validates every direct child before selecting exact
    // fixed-shape generation leaves, and the newly published leaf is protected
    // even if stray newer unpublished generations affect newest-N selection.
    let pruned_generations = if let Some(keep) = keep_generations {
        let protected = managed_generation_leaf(&generation_base, &generation)?;
        let prune =
            ssh_prune_generations_script(&generation_base, &destination.path, &generation, keep)?;
        let mut ssh = ssh_command(&destination.target, ssh_port, identity_file, &prune);
        let output = run_output(
            &mut ssh,
            "remote generation retention pruning after successful publication",
        )?;
        parse_pruned_generation_output(&output.stdout, protected)?
    } else {
        Vec::new()
    };

    Ok(SshReplicationReport {
        target: destination.target,
        destination: destination.path,
        generation_path: generation,
        source_last_tx: source_head,
        destination_last_tx,
        healthy,
        verified_chunks,
        bad_chunks,
        transfer_seconds,
        verification_seconds,
        pruned_generations,
        skipped_unchanged: false,
    })
}

fn open_volume(
    path: &Path,
    at: Option<u64>,
    options: &VolumeOpenOptions,
) -> agentfs::Result<Volume> {
    if let Some(tx) = at {
        Volume::open_at_with_options(path, tx, options)
    } else {
        Volume::open_with_options(path, options)
    }
}

fn open_read_volume(
    path: &Path,
    at: Option<u64>,
    options: &VolumeOpenOptions,
) -> agentfs::Result<Volume> {
    if let Some(tx) = at {
        Volume::open_at_with_options(path, tx, options)
    } else {
        Volume::open_read_only_with_options(path, options)
    }
}

fn write_options(relaxed: bool) -> WriteOptions {
    WriteOptions {
        durability: if relaxed {
            Durability::Relaxed
        } else {
            Durability::DataAndJournal
        },
    }
}

fn write_stream_output(out: Option<PathBuf>, reader: &mut impl Read) -> Result<()> {
    if let Some(out) = out {
        if let Some(parent) = out.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut file =
            fs::File::create(&out).with_context(|| format!("creating {}", out.display()))?;
        std::io::copy(reader, &mut file).with_context(|| format!("writing {}", out.display()))?;
        file.sync_data()?;
    } else {
        let mut stdout = std::io::stdout().lock();
        std::io::copy(reader, &mut stdout)?;
        stdout.flush()?;
    }
    Ok(())
}

fn write_output(out: Option<PathBuf>, data: &[u8]) -> Result<()> {
    if let Some(out) = out {
        if let Some(parent) = out.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(&out, data).with_context(|| format!("writing {}", out.display()))?;
    } else {
        std::io::stdout().write_all(data)?;
    }
    Ok(())
}

/// Raw DAG input cap for the CLI. The library enforces a tighter 64 MiB
/// bound on canonical graph JSON before execution; this bound only stops
/// the CLI process itself from materializing unbounded stdin/files.
const MAX_DAG_INPUT_BYTES: u64 = 256 * 1024 * 1024;

fn read_bounded<R: Read>(mut reader: R, limit: u64) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    reader
        .by_ref()
        .take(limit.saturating_add(1))
        .read_to_end(&mut data)?;
    if data.len() as u64 > limit {
        anyhow::bail!("input exceeds {limit} bytes");
    }
    Ok(data)
}

fn read_dag_json(file: Option<&Path>) -> Result<Vec<u8>> {
    match file {
        Some(path) => {
            let input =
                fs::File::open(path).with_context(|| format!("reading {}", path.display()))?;
            read_bounded(input, MAX_DAG_INPUT_BYTES)
        }
        None => read_bounded(std::io::stdin().lock(), MAX_DAG_INPUT_BYTES),
    }
}

/// Raw input cap for single-file erasure encoding (memory-resident).
const MAX_ERASURE_INPUT_BYTES: u64 = 256 * 1024 * 1024;

/// Integrity metadata stored beside the shards. Reed-Solomon cannot detect a
/// corrupted shard by itself, so the manifest carries the original length and
/// BLAKE3 digest; decode verifies the digest before publishing anything.
#[derive(Serialize, Deserialize, Clone)]
struct ErasureManifest {
    version: u32,
    data: usize,
    parity: usize,
    original_len: u64,
    blake3: String,
    shard_len: usize,
    /// BLAKE3 hex of every shard in layout order. Optional in the file so
    /// manifests written before this field existed still decode; when
    /// present it lets decoders reject a corrupt or truncated shard and
    /// fall back to other sites instead of failing the whole file.
    #[serde(default)]
    shard_digests: Vec<String>,
    /// Self-describing path this manifest covers. Authoritative when
    /// present: the filename-derived relative path can be ambiguous for
    /// inputs literally ending in `.e<digits>`.
    #[serde(default)]
    path: Option<String>,
    /// Writer identity and fencing epoch of the spread that committed
    /// this manifest (v3; absent in earlier manifests).
    #[serde(default)]
    writer: Option<String>,
    #[serde(default)]
    epoch: Option<u64>,
}

fn erasure_shard_path(directory: &Path, index: usize) -> PathBuf {
    directory.join(format!("shard-{index:03}.bin"))
}

/// Shard file name inside a spread site's `data/` tree: the first 16 hex
/// chars of the shard BLAKE3 make the name content-addressed, so a
/// resuming spread can trust a present same-named shard without
/// re-uploading or re-hashing it.
fn erasure_named_shard_file(index: usize, shard_digest: &str) -> String {
    // Malformed manifests can carry a short digest; take what exists so
    // the lookup simply misses (shard treated as lost) instead of
    // panicking the whole gather.
    let tag: String = shard_digest.chars().take(16).collect();
    format!("shard-{index:03}-{tag}.bin")
}

/// Atomically write `bytes` to `path` (synced temporary file + rename +
/// parent directory sync).
fn write_file_atomically(path: &Path, bytes: &[u8]) -> Result<()> {
    let name = path
        .file_name()
        .ok_or_else(|| anyhow!("output path `{}` has no file name", path.display()))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let temporary = parent.join(format!(
        ".{}.tmp-{}",
        name.to_string_lossy(),
        std::process::id()
    ));
    // Remove stale staging temps left by crashed writers of this same
    // object. The `.<name>.tmp-` prefix never collides with a committed
    // object name, and a temp whose trailing pid belongs to a live
    // process is left alone — concurrent writers never clean each
    // other's in-flight staging files.
    let stale_prefix = format!(".{}.tmp-", name.to_string_lossy());
    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            let entry_name = entry.file_name();
            let entry_name = entry_name.to_string_lossy();
            if !entry_name.starts_with(&stale_prefix) {
                continue;
            }
            let live = entry_name
                .rsplit('-')
                .next()
                .and_then(|pid| pid.parse::<u64>().ok())
                .is_some_and(|pid| {
                    pid != std::process::id() as u64
                        && std::path::Path::new(&format!("/proc/{pid}")).exists()
                });
            if !live {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    fs::write(&temporary, bytes)?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, path)?;
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn erasure_encode_file(
    input: &Path,
    output: &Path,
    data: usize,
    parity: usize,
) -> Result<serde_json::Value> {
    let file = fs::File::open(input).with_context(|| format!("reading {}", input.display()))?;
    let bytes = read_bounded(file, MAX_ERASURE_INPUT_BYTES)?;
    let coded = agentfs::erasure_encode(&bytes, data, parity)?;
    fs::create_dir_all(output)?;
    for (index, shard) in coded.shards.iter().enumerate() {
        write_file_atomically(&erasure_shard_path(output, index), shard)?;
    }
    let manifest = ErasureManifest {
        version: 1,
        data,
        parity,
        original_len: coded.original_len,
        blake3: blake3::hash(&bytes).to_hex().to_string(),
        shard_len: coded.shards.first().map(Vec::len).unwrap_or(0),
        shard_digests: coded
            .shards
            .iter()
            .map(|shard| blake3::hash(shard).to_hex().to_string())
            .collect(),
        path: None,
        writer: None,
        epoch: None,
    };
    write_file_atomically(
        &output.join("manifest.json"),
        &serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(serde_json::json!({
        "shards": coded.shards.len(),
        "data": data,
        "parity": parity,
        "original_len": manifest.original_len,
        "blake3": manifest.blake3,
    }))
}

fn erasure_decode_file(input: &Path, output: &Path) -> Result<serde_json::Value> {
    let manifest_bytes = fs::read(input.join("manifest.json"))
        .with_context(|| format!("reading {}", input.join("manifest.json").display()))?;
    let manifest: ErasureManifest =
        serde_json::from_slice(&manifest_bytes).context("erasure manifest is not valid JSON")?;
    if manifest.version != 1 {
        return Err(anyhow!(
            "unsupported erasure manifest version {}",
            manifest.version
        ));
    }
    // The manifest's own counts size the fetch — bound them before
    // any allocation: a forged `data`/`parity` must never overflow the
    // sum or drive an unbounded allocation.
    let total = erasure_layout_total(&manifest).ok_or_else(|| {
        anyhow!(
            "erasure manifest declares impossible shard counts data={} parity={}",
            manifest.data,
            manifest.parity
        )
    })?;
    let verify_shards = manifest.shard_digests.len() == total;
    let mut shards: Vec<Option<Vec<u8>>> = Vec::with_capacity(total);
    for index in 0..total {
        let path = erasure_shard_path(input, index);
        let shard = match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let shard = match shard {
            Some(shard) => {
                // A wrong-length or digest-mismatched shard is corrupt:
                // treat it exactly like a lost site so surviving shards
                // can still reconstruct instead of failing the file.
                let corrupt = shard.len() != manifest.shard_len
                    || (verify_shards
                        && blake3::hash(&shard).to_hex().to_string()
                            != manifest.shard_digests[index]);
                if corrupt {
                    None
                } else {
                    Some(shard)
                }
            }
            None => None,
        };
        shards.push(shard);
    }
    let bytes = agentfs::erasure_decode(&shards, manifest.data, manifest.original_len)?;
    let digest = blake3::hash(&bytes).to_hex().to_string();
    if digest != manifest.blake3 {
        return Err(anyhow!(
            "reconstructed content BLAKE3 {digest} does not match manifest {} (a shard is corrupt)",
            manifest.blake3
        ));
    }
    write_file_atomically(output, &bytes)?;
    Ok(serde_json::json!({ "bytes": bytes.len(), "blake3": digest }))
}

/// Collect regular files under `root` as `(relative path, absolute path)`,
/// refusing symlinks and other non-regular entries.
fn collect_tree_files(root: &Path, base: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<()> {
    for entry in fs::read_dir(root).with_context(|| format!("reading {}", root.display()))? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        if file_type.is_dir() {
            collect_tree_files(&path, base, out)?;
        } else if file_type.is_file() {
            let relative = path
                .strip_prefix(base)
                .with_context(|| format!("stripping {}", base.display()))?
                .to_string_lossy()
                .replace('\\', "/");
            out.push((relative, path));
        } else {
            return Err(anyhow!(
                "erasure spread refuses non-regular file {}",
                path.display()
            ));
        }
    }
    Ok(())
}

/// Distinguishable erasure site failure categories. Surfaced through
/// anyhow so command paths stay uniform, but downcastable for tests and
/// callers that need to react differently (e.g. retry transport, stop on
/// divergence).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErasureSiteErrorKind {
    /// Host unreachable, auth failure, dropped connection, remote command
    /// failure: the site cannot be talked to at all.
    Transport,
    /// A remote manifest or shard marker for the same path already exists
    /// with different contents: refusing rather than overwriting what may
    /// be a different spread's data.
    Divergent,
    /// A remote listing produced a path that escapes the site tree.
    TraversalRejected,
    /// Fewer sites are reachable than the spread requires to place every
    /// shard.
    InsufficientSites,
    /// Another live writer holds the site-set lease: this spread was
    /// serialized behind it rather than racing its commits.
    LeaseContended,
    /// This writer's fencing epoch was superseded by a higher-epoch live
    /// lease — its further commits cannot win and it must stop.
    Fenced,
    /// A site's scan path failed the read-after-write self-check: it did
    /// not show evidence this writer durably wrote, or it regressed
    /// below persistent epoch evidence it had already shown. Proceeding
    /// on a scan known to be lying is never safe.
    Visibility,
    /// A peer's deadline-bearing object is expired to this host's clock
    /// yet still ratcheting — the peer is alive with a clock behind
    /// ours. The refusal names the observed offset so the failure is
    /// diagnosable instead of silent.
    ClockSkew,
}

#[derive(Debug)]
struct ErasureSiteError {
    kind: ErasureSiteErrorKind,
    site: String,
    detail: String,
}

impl ErasureSiteError {
    fn new(kind: ErasureSiteErrorKind, site: &str, detail: impl Into<String>) -> Self {
        Self {
            kind,
            site: site.to_string(),
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for ErasureSiteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "erasure site {} ({:?}): {}",
            self.site, self.kind, self.detail
        )
    }
}

impl std::error::Error for ErasureSiteError {}

/// One erasure shard site: a local directory or a remote
/// `[user@]host:/absolute/path` reached over ssh. Remote operations go
/// through the same one-shot ssh helpers as the synchronous replication
/// endpoints; every upload is staged under a temporary remote name and
/// renamed into place so a reader never observes a partial object.
#[derive(Clone, Debug)]
enum ErasureSite {
    Local(PathBuf),
    Remote {
        target: String,
        path: String,
        ssh_port: Option<u16>,
        identity_file: Option<PathBuf>,
    },
}

impl ErasureSite {
    /// Parse one `--site` value: containing ':' before any '/' means
    /// `[user@]host:/absolute/path`, otherwise a local directory.
    fn parse(spec: &str, ssh_port: Option<u16>, identity_file: Option<&Path>) -> Result<Self> {
        let looks_remote = spec
            .find(':')
            .is_some_and(|colon| spec.find('/').is_none_or(|slash| colon < slash));
        if !looks_remote {
            return Ok(ErasureSite::Local(PathBuf::from(spec)));
        }
        let remote = parse_ssh_destination(spec)?;
        Ok(ErasureSite::Remote {
            target: remote.target,
            path: remote.path,
            ssh_port,
            identity_file: identity_file.map(Path::to_path_buf),
        })
    }

    fn describe(&self) -> String {
        match self {
            ErasureSite::Local(path) => path.display().to_string(),
            ErasureSite::Remote { target, path, .. } => format!("{target}:{path}"),
        }
    }

    /// The physical-site identity dedup compares — unlike `describe`,
    /// which is the display spec verbatim. A local dir is its inode:
    /// `(dev, ino)` survives bind mounts, symlink chains, `/proc`
    /// paths — every spelling of one directory — and two distinct
    /// directories can never share it (POSIX forbids directory
    /// hardlinks), so this key can only ever *merge true aliases*,
    /// never split or wrongly join distinct sites. A dir that cannot
    /// be statted keeps its canonical-or-raw path — it can carry no
    /// evidence either way. For a remote, one ssh round-trip reads the
    /// directory's `dev:ino` (symlinks followed) plus the host's
    /// machine-id: identical values mean the same directory on the
    /// same machine however it was spelled (`..` paths, symlinks,
    /// hostname synonyms, port aliases). When the host cannot prove
    /// its machine identity the key stays the normalized spec — it
    /// merges less, never more.
    fn dedup_identity(&self) -> String {
        match self {
            ErasureSite::Local(path) => std::fs::metadata(path)
                .map(|meta| {
                    use std::os::unix::fs::MetadataExt;
                    format!("local-inode:{}:{}", meta.dev(), meta.ino())
                })
                .or_else(|_| {
                    std::fs::canonicalize(path)
                        .map(|canonical| format!("local-path:{}", canonical.display()))
                })
                .unwrap_or_else(|_| format!("local-path:{}", path.display())),
            ErasureSite::Remote {
                target,
                path,
                ssh_port,
                ..
            } => self.remote_fs_identity(path).unwrap_or_else(|| {
                let port = ssh_port.map_or_else(|| "default".to_string(), |p| p.to_string());
                format!("{target}:{}@{port}", normalize_absolute_path(path))
            }),
        }
    }

    /// One ssh round-trip for remote physical identity: the host's
    /// machine-id plus the directory's `dev:ino` with symlinks
    /// followed. `None` when the host or directory can't answer —
    /// callers then keep the normalized spec, so distinct sites can
    /// never be merged by an unanswered or partial response.
    fn remote_fs_identity(&self, path: &str) -> Option<String> {
        let script = format!(
            "devino=$(stat -L -c '%d:%i' {p} 2>/dev/null) || exit 1; \
             mid=$(cat /etc/machine-id 2>/dev/null) || exit 1; \
             [ -n \"$devino\" ] && [ -n \"$mid\" ] || exit 1; \
             printf '%s:%s' \"$mid\" \"$devino\"",
            p = shell_quote(path)
        );
        let reply = self.remote_reply_capped(&script, 4096).ok()?;
        if !reply.status.success() || reply.truncated {
            return None;
        }
        let identity = String::from_utf8_lossy(&reply.stdout).trim().to_string();
        (!identity.is_empty() && identity.contains(':')).then(|| format!("remote:{identity}"))
    }

    /// The child site at shard `index`: `base/site-NN`, local or remote.
    fn child_at_index(&self, index: usize) -> Self {
        match self {
            ErasureSite::Local(base) => ErasureSite::Local(base.join(format!("site-{index:02}"))),
            ErasureSite::Remote {
                target,
                path,
                ssh_port,
                identity_file,
            } => ErasureSite::Remote {
                target: target.clone(),
                path: format!("{path}/site-{index:02}"),
                ssh_port: *ssh_port,
                identity_file: identity_file.clone(),
            },
        }
    }

    /// The `count` children a spread writes to: `site-00..site-{count-1}`.
    fn children(&self, count: usize) -> Vec<Self> {
        (0..count).map(|index| self.child_at_index(index)).collect()
    }

    /// Discover existing `site-NN` children under this base for gather:
    /// returns the per-index site list with `None` holes for lost sites.
    fn list_site_children(&self) -> Result<Vec<Option<(usize, ErasureSite)>>> {
        let mut sites: Vec<Option<(usize, ErasureSite)>> = Vec::new();
        match self {
            ErasureSite::Local(base) => {
                if let Ok(entries) = fs::read_dir(base) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let Some(name) = name.to_str() else { continue };
                        let Some(index) = name
                            .strip_prefix("site-")
                            .and_then(|digits| digits.parse::<usize>().ok())
                        else {
                            continue;
                        };
                        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                            continue;
                        }
                        while sites.len() <= index {
                            sites.push(None);
                        }
                        sites[index] = Some((index, self.child_at_index(index)));
                    }
                }
            }
            ErasureSite::Remote { path, .. } => {
                let script = format!(
                    "if [ -d {p} ]; then cd {p} && find . -mindepth 1 -maxdepth 1 -type d -name 'site-*' -printf '%f\n'; fi",
                    p = shell_quote(path)
                );
                let reply = self.remote_reply_capped(&script, MAX_LISTING_REPLY_BYTES)?;
                if reply.truncated || !reply.status.success() {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "listing site children: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into());
                }
                for name in String::from_utf8_lossy(&reply.stdout).lines() {
                    let Some(index) = name
                        .strip_prefix("site-")
                        .and_then(|digits| digits.parse::<usize>().ok())
                    else {
                        continue;
                    };
                    while sites.len() <= index {
                        sites.push(None);
                    }
                    sites[index] = Some((index, self.child_at_index(index)));
                }
            }
        }
        Ok(sites)
    }

    fn remote_command(&self, script: &str) -> Result<Command> {
        match self {
            ErasureSite::Local(_) => Err(anyhow!("local site has no remote command")),
            ErasureSite::Remote {
                target,
                ssh_port,
                identity_file,
                ..
            } => Ok(ssh_command(
                target,
                *ssh_port,
                identity_file.as_deref(),
                script,
            )),
        }
    }

    /// Spawn `script` on the remote host and collect its reply with a
    /// hard client-side byte cap on stdout. `Command::output()` buffers
    /// without bound — a hostile or corrupt endpoint can stream
    /// forever — so both pipes drain on side threads: stdout past
    /// `cap` marks the reply truncated, stderr retains only its head so
    /// a flood can never fill the pipe and deadlock the exchange, and a
    /// progress watchdog kills a child that moves no bytes (a remote
    /// `cat` on a planted fifo stalls forever — the byte cap cannot
    /// trip when nothing arrives) or that exceeds the hard ceiling.
    fn remote_reply_capped(&self, script: &str, cap: u64) -> Result<RemoteReply> {
        let mut child = self
            .remote_command(script)?
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("launching remote script on {}", self.describe()))?;
        let progress = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let stdout_drain = drain_pipe_bounded(
            child.stdout.take().expect("stdout piped"),
            cap,
            progress.clone(),
        );
        let stderr_drain = drain_pipe_bounded(
            child.stderr.take().expect("stderr piped"),
            64 * 1024,
            progress.clone(),
        );
        let (status, timed_out) = wait_on_progress(
            &mut child,
            &progress,
            REMOTE_STALL_TIMEOUT,
            Some(REMOTE_HARD_TIMEOUT),
            &self.describe(),
        )?;
        let (stdout, truncated) = stdout_drain.join().unwrap_or_default();
        let (stderr, _) = stderr_drain.join().unwrap_or_default();
        if timed_out {
            return Err(ErasureSiteError::new(
                ErasureSiteErrorKind::Transport,
                &self.describe(),
                format!(
                    "remote script stalled — no reply progress in {}s or exceeded the {}s ceiling",
                    REMOTE_STALL_TIMEOUT.as_secs(),
                    REMOTE_HARD_TIMEOUT.as_secs()
                ),
            )
            .into());
        }
        Ok(RemoteReply {
            status,
            stdout,
            stderr,
            truncated,
        })
    }

    /// Read at most `cap` bytes of the object at `relative` —
    /// `Ok(None)` when absent, exactly `cap` buffered bytes when the
    /// object is longer (callers that need completeness compare the
    /// length). A site object is always a regular file: opening with
    /// O_NONBLOCK and checking the opened descriptor refuses fifos and
    /// device nodes — a `fs::read` on either blocks or streams without
    /// end while reporting `len() == 0` to any stat pre-check, so the
    /// byte count, not the reported size, is the bound that holds.
    fn read_object_stream(&self, relative: &str, cap: u64) -> Result<Option<Vec<u8>>> {
        match self {
            ErasureSite::Local(root) => {
                let file = match fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(root.join(relative))
                {
                    Ok(file) => file,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => {
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::Transport,
                            &self.describe(),
                            format!("reading {relative}: {error}"),
                        )
                        .into())
                    }
                };
                match file.metadata() {
                    Ok(meta) if !meta.is_file() => return Ok(None),
                    Ok(_) => {}
                    Err(error) => {
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::Transport,
                            &self.describe(),
                            format!("reading {relative}: {error}"),
                        )
                        .into())
                    }
                }
                let mut bytes = Vec::new();
                file.take(cap)
                    .read_to_end(&mut bytes)
                    .map_err(|error| -> anyhow::Error {
                        ErasureSiteError::new(
                            ErasureSiteErrorKind::Transport,
                            &self.describe(),
                            format!("reading {relative}: {error}"),
                        )
                        .into()
                    })?;
                Ok(Some(bytes))
            }
            ErasureSite::Remote { path, .. } => {
                let script = format!(
                    "if [ -f {p} ]; then cat {p}; else exit 44; fi",
                    p = shell_quote(&format!("{}/{relative}", path))
                );
                let reply = self.remote_reply_capped(&script, cap)?;
                if reply.truncated {
                    // The object streams past the cap: the buffered
                    // `cap` bytes are the truthful prefix — callers
                    // with a size bound reject on length.
                    return Ok(Some(reply.stdout));
                }
                if reply.status.success() {
                    Ok(Some(reply.stdout))
                } else if reply.status.code() == Some(44) {
                    Ok(None)
                } else {
                    Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "reading {relative}: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into())
                }
            }
        }
    }

    /// Read a small coordination object, refusing to slurp anything
    /// beyond `max_bytes` — an oversized manifest or lease is corrupt
    /// evidence, not something to buffer. The bound is enforced on the
    /// stream itself (one round-trip): a stat pre-check would only
    /// re-request the same object's metadata an extra time, and the
    /// reported size can lie anyway — a stream grows after the stat, a
    /// fifo or device node reports length 0, a hostile endpoint answers
    /// whatever it likes.
    fn read_object_bounded(&self, relative: &str, max_bytes: u64) -> Result<Option<Vec<u8>>> {
        Ok(self
            .read_object_stream(relative, max_bytes.saturating_add(1))?
            .filter(|bytes| bytes.len() as u64 <= max_bytes))
    }

    /// Size of the object at `relative`, or `Ok(None)` when absent.
    fn object_size(&self, relative: &str) -> Result<Option<u64>> {
        match self {
            ErasureSite::Local(root) => match fs::metadata(root.join(relative)) {
                Ok(meta) => Ok(Some(meta.len())),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(ErasureSiteError::new(
                    ErasureSiteErrorKind::Transport,
                    &self.describe(),
                    format!("stat {relative}: {error}"),
                )
                .into()),
            },
            ErasureSite::Remote { path, .. } => {
                let script = format!(
                    "if [ -f {p} ]; then stat -c %s {p}; else exit 44; fi",
                    p = shell_quote(&format!("{}/{relative}", path))
                );
                let reply = self.remote_reply_capped(&script, 4096)?;
                if reply.status.code() == Some(44) {
                    return Ok(None);
                }
                if !reply.status.success() || reply.truncated {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "stat {relative}: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into());
                }
                let text = String::from_utf8_lossy(&reply.stdout);
                text.trim()
                    .parse::<u64>()
                    .map(Some)
                    .with_context(|| format!("parsing size reply from {}", self.describe()))
            }
        }
    }

    /// Atomically place `bytes` at `relative` inside the site: staged to a
    /// temporary name, flushed, then renamed so readers never observe a
    /// partial object. Staging temps carry the writer identity so
    /// concurrent writers never clean or collide with each other's
    /// in-flight uploads (see `.upload-{writer}-$$` below).
    fn write_object_atomic(&self, writer: &str, relative: &str, bytes: &[u8]) -> Result<()> {
        match self {
            ErasureSite::Local(root) => {
                if relative.starts_with("data/") && erasure_fault_armed("upload-mid") {
                    // Simulated kill -9 mid-upload: a truncated staging
                    // temp is left behind and never renamed into place.
                    let path = root.join(relative);
                    if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
                        let _ = fs::create_dir_all(parent);
                        let temp = parent.join(format!(
                            ".{}.tmp-{}-{}",
                            name.to_string_lossy(),
                            writer,
                            std::process::id()
                        ));
                        let _ = fs::write(&temp, &bytes[..bytes.len() / 2]);
                    }
                    std::process::exit(137);
                }
                let path = root.join(relative);
                write_file_atomically(&path, bytes).map_err(|error| -> anyhow::Error {
                    ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!("writing {relative}: {error:#}"),
                    )
                    .into()
                })?;
                erasure_powercut_hook(&root.to_string_lossy(), relative, &path);
                Ok(())
            }
            ErasureSite::Remote { path, .. } => {
                let full = format!("{path}/{relative}");
                let dir = remote_parent(&full);
                // Temp name carries the writer identity: concurrent
                // writers upload into disjoint namespaces, and a crashed
                // writer's stale `.upload-{writer}-*` temps are cleaned by
                // that same writer's next pass — never another writer's
                // in-flight temp. The file's own name never enters the
                // script unquoted, so spaces or quotes in user filenames
                // cannot word-split the upload path.
                let script = format!(
                    concat!(
                        "set -e; umask 077; mkdir -p {dir}; ",
                        "rm -f {dir}/.upload-{writer}-*; ",
                        "t={dir}/.upload-{writer}-$$; ",
                        "dd of=\"$t\" bs=1M conv=fsync status=none; ",
                        "mv -f \"$t\" {full}; ",
                        // syncfs after the rename: makes the parent
                        // directory entry durable, not just the file
                        // bytes. Without it a power loss can lose the
                        // rename itself. Required (under set -e) — a
                        // remote without `sync -f` fails loudly rather
                        // than silently skipping durability.
                        "sync -f {full}"
                    ),
                    dir = shell_quote(dir),
                    writer = writer,
                    full = shell_quote(&full),
                );
                let mut command = self.remote_command(&script)?;
                if relative.starts_with("data/") && erasure_fault_armed("upload-mid") {
                    // Simulated kill -9 / severed SSH mid-upload: stream
                    // half the object, then die. The remote dd sees its
                    // stdin close and leaves a partial `.upload-*` temp.
                    use std::io::Write;
                    let mut child = command
                        .stdin(std::process::Stdio::piped())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .spawn()?;
                    if let Some(mut stdin) = child.stdin.take() {
                        let _ = stdin.write_all(&bytes[..bytes.len() / 2]);
                    }
                    std::process::exit(137);
                }
                run_stdin_output_capped(&mut command, bytes, "erasure shard upload", 64 * 1024)
                    .map_err(|error| {
                        ErasureSiteError::new(
                            ErasureSiteErrorKind::Transport,
                            &self.describe(),
                            format!("writing {relative}: {error:#}"),
                        )
                    })?;
                Ok(())
            }
        }
    }

    /// Atomically create `relative` with `bytes` only if it does not
    /// already exist. Returns `true` when this call created the object,
    /// `false` when it already existed — the site-set's only real
    /// mutual-exclusion primitive (epoch holder arbitration).
    fn create_object_new(&self, relative: &str, bytes: &[u8]) -> Result<bool> {
        match self {
            ErasureSite::Local(root) => {
                let path = root.join(relative);
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                use std::io::Write;
                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                {
                    Ok(mut file) => {
                        file.write_all(bytes)?;
                        file.sync_all()?;
                        if let Some(parent) = path.parent() {
                            fs::File::open(parent)?.sync_all()?;
                        }
                        drop(file);
                        erasure_powercut_hook(&root.to_string_lossy(), relative, &path);
                        Ok(true)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                    Err(error) => Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!("creating {relative}: {error:#}"),
                    )
                    .into()),
                }
            }
            ErasureSite::Remote { path, .. } => {
                let full = format!("{path}/{relative}");
                let dir = remote_parent(&full);
                // `set -C` (noclobber) is the remote's atomic
                // create-if-absent. The small JSON payload is embedded
                // in the script: an early `exit 45` would close stdin
                // before it is read and the status would be lost to
                // SIGPIPE. Writer ids are validated shell-safe, and the
                // JSON contains no single quotes.
                let payload = String::from_utf8(bytes.to_vec())
                    .map_err(|_| anyhow!("create-if-absent payload must be UTF-8"))?;
                let script = format!(
                    concat!(
                        "set -e; umask 077; mkdir -p {dir}; ",
                        "if ( set -C; printf '%s' '{payload}' > {full} ) 2>/dev/null; then ",
                        "sync -f {full}; ",
                        "elif [ -e {full} ]; then exit 45; ",
                        "else exit 46; fi"
                    ),
                    dir = shell_quote(dir),
                    payload = payload,
                    full = shell_quote(&full),
                );
                let reply = self.remote_reply_capped(&script, 64 * 1024)?;
                match reply.status.code() {
                    Some(0) => Ok(true),
                    Some(45) => Ok(false),
                    _ => Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "creating {relative}: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into()),
                }
            }
        }
    }

    /// Remove `relative` if present (absent is not an error).
    fn remove_object(&self, relative: &str) -> Result<()> {
        match self {
            ErasureSite::Local(root) => match fs::remove_file(root.join(relative)) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(ErasureSiteError::new(
                    ErasureSiteErrorKind::Transport,
                    &self.describe(),
                    format!("removing {relative}: {error}"),
                )
                .into()),
            },
            ErasureSite::Remote { path, .. } => {
                let script = format!("rm -f {p}", p = shell_quote(&format!("{path}/{relative}")));
                let reply = self.remote_reply_capped(&script, 64 * 1024)?;
                if reply.status.success() && !reply.truncated {
                    Ok(())
                } else {
                    Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "removing {relative}: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into())
                }
            }
        }
    }

    /// Top-level `lease-*.json` object names at the site root (not
    /// recursive — the `data/` and `manifest/` trees are not scanned).
    fn list_lease_names(&self) -> Result<Vec<String>> {
        match self {
            ErasureSite::Local(root) => {
                let mut names = Vec::new();
                if let Ok(entries) = fs::read_dir(root) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let Some(name) = name.to_str() else { continue };
                        if name.starts_with("lease-") && name.ends_with(".json") {
                            names.push(name.to_string());
                        }
                    }
                }
                Ok(erasure_scan_fault_filter(&self.describe(), names))
            }
            ErasureSite::Remote { path, .. } => {
                let script = format!(
                    "if [ -d {p} ]; then cd {p} && find . -maxdepth 1 -type f -name 'lease-*.json' -printf '%f\n'; fi",
                    p = shell_quote(path)
                );
                let reply = self.remote_reply_capped(&script, MAX_LISTING_REPLY_BYTES)?;
                if reply.truncated || !reply.status.success() {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "listing leases: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into());
                }
                Ok(erasure_scan_fault_filter(
                    &self.describe(),
                    String::from_utf8_lossy(&reply.stdout)
                        .lines()
                        .map(|line| line.to_string())
                        .collect(),
                ))
            }
        }
    }

    /// Top-level `intent-*.json` names — the pre-commit announcements.
    /// Names only; callers read the objects they care about.
    fn list_intent_names(&self) -> Result<Vec<String>> {
        match self {
            ErasureSite::Local(root) => {
                let mut names = Vec::new();
                if let Ok(entries) = fs::read_dir(root) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let Some(name) = name.to_str() else { continue };
                        if name.starts_with("intent-") && name.ends_with(".json") {
                            names.push(name.to_string());
                        }
                    }
                }
                Ok(erasure_scan_fault_filter(&self.describe(), names))
            }
            ErasureSite::Remote { path, .. } => {
                let script = format!(
                    "if [ -d {p} ]; then cd {p} && find . -maxdepth 1 -type f -name 'intent-*.json' -printf '%f
'; fi",
                    p = shell_quote(path)
                );
                let reply = self.remote_reply_capped(&script, MAX_LISTING_REPLY_BYTES)?;
                if reply.truncated || !reply.status.success() {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "listing intents: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into());
                }
                Ok(erasure_scan_fault_filter(
                    &self.describe(),
                    String::from_utf8_lossy(&reply.stdout)
                        .lines()
                        .map(|line| line.to_string())
                        .collect(),
                ))
            }
        }
    }

    /// Regular files under `relative` (a directory inside the site),
    /// returned as normalized `/`-separated paths relative to it. Every
    /// name is validated, so a hostile or corrupted remote listing cannot
    /// steer reads or writes outside the site tree.
    fn list_objects(&self, relative: &str) -> Result<Vec<String>> {
        let names: Vec<String> = match self {
            ErasureSite::Local(root) => {
                let dir = root.join(relative);
                let mut names = Vec::new();
                if dir.is_dir() {
                    let mut files = Vec::new();
                    collect_tree_files(&dir, &dir, &mut files).map_err(|error| {
                        ErasureSiteError::new(
                            ErasureSiteErrorKind::Transport,
                            &self.describe(),
                            format!("listing {relative}: {error:#}"),
                        )
                    })?;
                    names.extend(files.into_iter().map(|(relative, _)| relative));
                }
                names
            }
            ErasureSite::Remote { path, .. } => {
                let script = format!(
                    "if [ -d {p} ]; then cd {p} && find . -type f -print; fi",
                    p = shell_quote(&format!("{}/{relative}", path))
                );
                let reply = self.remote_reply_capped(&script, MAX_LISTING_REPLY_BYTES)?;
                if reply.truncated || !reply.status.success() {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Transport,
                        &self.describe(),
                        format!(
                            "listing {relative}: status {}{}: {}",
                            reply.status,
                            if reply.truncated {
                                " (reply truncated)"
                            } else {
                                ""
                            },
                            String::from_utf8_lossy(&reply.stderr)
                                .trim()
                                .chars()
                                .take(400)
                                .collect::<String>()
                        ),
                    )
                    .into());
                }
                String::from_utf8_lossy(&reply.stdout)
                    .lines()
                    .filter(|line| !line.is_empty())
                    .map(|line| line.strip_prefix("./").unwrap_or(line).to_string())
                    .collect()
            }
        };
        for name in &names {
            validate_erasure_relative(name).map_err(|detail| {
                ErasureSiteError::new(
                    ErasureSiteErrorKind::TraversalRejected,
                    &self.describe(),
                    detail,
                )
            })?;
        }
        Ok(erasure_scan_fault_filter(&self.describe(), names))
    }
}

/// Coordination objects (leases, intents, manifests) are small JSON
/// records; anything larger is corrupt or hostile — never slurp it.
const MAX_COORD_OBJECT_BYTES: u64 = 16 << 20;

/// Bound on any single remote directory-listing reply (site children,
/// lease/intent names, object trees): ~500k ordinary object names.
/// A listing that streams past the bound is a hostile endpoint, not a
/// big site — it must error out (site unreachable), never silently
/// truncate, because a partial listing can hide the manifests that
/// raise the publish floor.
const MAX_LISTING_REPLY_BYTES: u64 = 64 << 20;

/// A remote command's reply: exit status plus the drained pipes.
/// `truncated` means stdout exceeded the caller's cap — the child was
/// killed once the bound was crossed.
struct RemoteReply {
    status: std::process::ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    truncated: bool,
}

/// The encoder's GF(256) bound: `data + parity` must fit 255 evaluation
/// points, so no legitimate manifest can exceed 255 total shards. Shard
/// indices and fetch vecs are sized by manifest `data`/`parity` — any
/// larger declared total is forged arithmetic that can never decode,
/// and must be excluded from candidacy, floors, and allocation sizes.
const MAX_SHARD_COUNT: usize = 255;

/// Lexically normalize an absolute path for site identity: collapses
/// `.`, `..`, and repeated separators without touching a filesystem —
/// `host:/a/../a` and `host:/a` are the same remote directory.
/// `..` above the root stays at root, matching kernel resolution.
fn normalize_absolute_path(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            _ => parts.push(segment),
        }
    }
    format!("/{}", parts.join("/"))
}

/// The shard total this manifest claims — `Some` only when the layout
/// is one the encoder could have emitted (`data >= 1` and
/// `data + parity <= MAX_SHARD_COUNT`, the GF(256) bound). Any other
/// declaration is undecodable by construction: it must never arbitrate
/// candidacy, floors, or deletions — only count as debris.
fn erasure_layout_total(manifest: &ErasureManifest) -> Option<usize> {
    if manifest.data == 0 {
        return None;
    }
    manifest
        .data
        .checked_add(manifest.parity)
        .filter(|total| *total <= MAX_SHARD_COUNT)
}

/// Reject any site-relative path that could escape the tree: empty,
/// absolute, containing `..`, backslashes, or control characters. Applied
/// Env-gated crash fault injection for erasure transport testing: when
/// `AGENTFS_ERASURE_FAULT` equals `point`, the process dies as if kill -9
/// arrived at that exact moment, leaving whatever partial on-disk state a
/// real crash would leave. Off by default and unreachable in normal
/// operation — the variable must be set explicitly, and only tests set it.
fn erasure_fault_armed(point: &str) -> bool {
    std::env::var("AGENTFS_ERASURE_FAULT").ok().as_deref() == Some(point)
}

fn erasure_fault(point: &str) {
    if erasure_fault_armed(point) {
        std::process::exit(137);
    }
    // `<point>-slow` pauses instead of dying: a deterministic in-flight
    // window so a concurrent gather can be observed mid-spread.
    // `AGENTFS_ERASURE_FAULT_SLEEP_MS` overrides the pause for scenarios
    // (zombie-resume) that need the suspension to outlast a takeover.
    if std::env::var("AGENTFS_ERASURE_FAULT").ok().as_deref() == Some(&format!("{point}-slow")) {
        let ms = std::env::var("AGENTFS_ERASURE_FAULT_SLEEP_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1_500);
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}

/// Scan-fault injection (env-gated, off by default): makes this
/// process's site listings lie the way a broken or non-converged store
/// could. `AGENTFS_ERASURE_SCAN_FAULT` syntax: `<mode>[@<site-substr>]`
/// where mode is `hide:<substr>` (drop names containing it),
/// `hide-ge:<epoch>` (drop coordination/manifest names at epochs >= it),
/// or `hide-ge-after:<calls>:<epoch>` (same, starting after N list
/// calls — models a snapshot that regresses mid-protocol). The optional
/// `@` restricts the lie to sites whose description contains the
/// substring, so evidence can be visible on a strict subset of sites.
fn erasure_scan_fault_filter(site_describe: &str, names: Vec<String>) -> Vec<String> {
    static CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let Ok(raw) = std::env::var("AGENTFS_ERASURE_SCAN_FAULT") else {
        return names;
    };
    if raw.is_empty() {
        return names;
    }
    CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (mode, site_filter) = match raw.split_once('@') {
        Some((mode, filter)) => (mode, Some(filter)),
        None => (raw.as_str(), None),
    };
    if let Some(filter) = site_filter {
        if !filter
            .split(',')
            .any(|needle| site_describe.contains(needle))
        {
            return names;
        }
    }
    let epoch_of = |name: &str| -> Option<u64> {
        if let Some(epoch) = erasure_holder_epoch(name) {
            return Some(epoch);
        }
        if let Some((epoch, _)) = erasure_intent_name(name) {
            return Some(epoch);
        }
        if let Some((_, epoch, _)) = erasure_parse_manifest_name(name) {
            return Some(epoch);
        }
        None
    };
    match mode.split_once(':') {
        Some(("hide", needle)) => names
            .into_iter()
            .filter(|name| !name.contains(needle))
            .collect(),
        Some(("hide-ge", digits)) => {
            let Ok(floor) = digits.parse::<u64>() else {
                return names;
            };
            names
                .into_iter()
                .filter(|name| epoch_of(name).is_none_or(|epoch| epoch < floor))
                .collect()
        }
        Some(("hide-after", args)) => {
            // `hide-after:<calls>:<substr>` — names containing the
            // substring disappear starting after N list calls: a scan
            // whose lies begin mid-protocol, not at first contact.
            let mut parts = args.splitn(2, ':');
            let (Some(calls_raw), Some(needle)) = (parts.next(), parts.next()) else {
                return names;
            };
            let Ok(calls) = calls_raw.parse::<u64>() else {
                return names;
            };
            if CALLS.load(std::sync::atomic::Ordering::Relaxed) <= calls {
                return names;
            }
            names
                .into_iter()
                .filter(|name| !name.contains(needle))
                .collect()
        }
        Some(("hide-ge-after", args)) => {
            let mut parts = args.splitn(2, ':');
            let (Some(calls_raw), Some(digits)) = (parts.next(), parts.next()) else {
                return names;
            };
            let (Ok(calls), Ok(floor)) = (calls_raw.parse::<u64>(), digits.parse::<u64>()) else {
                return names;
            };
            if CALLS.load(std::sync::atomic::Ordering::Relaxed) <= calls {
                return names;
            }
            names
                .into_iter()
                .filter(|name| epoch_of(name).is_none_or(|epoch| epoch < floor))
                .collect()
        }
        _ => names,
    }
}

/// How the deadline-ratchet rule classifies one deadline-bearing
/// coordination object observed on a site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeadlineState {
    /// Deadline in the future and not yet proven frozen — a live or
    /// just-claimed lease/intent.
    Live,
    /// Expired to our clock but not yet watched long enough to prove it
    /// is not still ratcheting — could be a dead writer or a live one
    /// whose clock is behind ours. Must keep observing.
    Pending,
    /// The (deadline, nonce) pair has not moved for a full lease TTL of
    /// observation: no live writer can leave it unchanged that long —
    /// renewal ratchets the deadline every TTL/3 of the *writer's own*
    /// clock, so this holds under any clock offset and tolerates a peer
    /// clock running up to ~3x slower than ours. Provably dead.
    Dead,
}

/// Tracks (deadline, nonce) pairs across repeated scans so liveness is
/// judged by observed ratcheting — measured against our own clock —
/// instead of by comparing a deadline another host wrote to our wall
/// clock. This is what removes cross-host clock *offset* from the
/// safety argument entirely: a writer whose clock is behind ours still
/// ratchets, and a dead writer whose clock was ahead still freezes.
struct DeadlineTracker {
    /// (deadline, nonce, first-observed-at, ever-ratcheted) per object key.
    seen: std::collections::HashMap<(usize, String), (u64, u64, u64, bool)>,
    freeze_ms: u64,
}

/// The result of observing one deadline-bearing object: its
/// classification plus whether its (deadline, nonce) ever moved during
/// our watch — a ratchet is positive proof of a live writer even when
/// the written deadline still sits in our past (skewed clock).
struct DeadlineObs {
    state: DeadlineState,
    ratcheted: bool,
}

impl DeadlineTracker {
    fn new(freeze_ms: u64) -> Self {
        DeadlineTracker {
            seen: std::collections::HashMap::new(),
            freeze_ms,
        }
    }

    /// Observe one object on `site_index` under `key` at `now`.
    fn observe(
        &mut self,
        site_index: usize,
        key: &str,
        deadline: u64,
        nonce: u64,
        now: u64,
    ) -> DeadlineObs {
        let entry = self
            .seen
            .entry((site_index, key.to_string()))
            .or_insert((deadline, nonce, now, false));
        if entry.0 != deadline || entry.1 != nonce {
            // Deadline ratcheted (or the object was replaced): restart
            // the freeze window on the new value, remembering that a
            // live writer moved it.
            *entry = (deadline, nonce, now, true);
        }
        let ratcheted = entry.3;
        let state = if now.saturating_sub(entry.2) >= self.freeze_ms {
            DeadlineState::Dead
        } else if deadline > now {
            DeadlineState::Live
        } else {
            DeadlineState::Pending
        };
        DeadlineObs { state, ratcheted }
    }
}

/// to remote listings and manifest-derived names alike.
fn validate_erasure_relative(name: &str) -> Result<(), String> {
    let bad = name.is_empty()
        || name.starts_with('/')
        || name.contains('\\')
        || name
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
        || name.chars().any(char::is_control);
    if bad {
        return Err(format!("unsafe erasure site path `{name}`"));
    }
    Ok(())
}

/// The committed manifest name under a site's `manifest/` tree. It is
/// uploaded only after every shard for that file is durable on the site,
/// so on each site a manifest implies its shard is complete: the commit
/// point of a resumable spread.
/// Manifest object names carry the fencing epoch AND the writer
/// identity: `<rel>.e<epoch>.<writer>.json`. Two writers that race into
/// the same fencing epoch (both scanned before either lease landed) can
/// therefore never share a manifest name — their commits coexist and
/// gather resolves them deterministically instead of last-rename-wins.
fn erasure_site_manifest_rel(relative: &str, epoch: u64, writer: &str) -> String {
    format!("manifest/{relative}.e{epoch}.{writer}.json")
}

/// Parse a `manifest/` listing name into (guessed relative path, fencing
/// epoch, writer). Epoch-namespaced manifests end `.<rel>.e<digits>.json`
/// (transitional) or `.<rel>.e<digits>.<writer>.json` (v3); legacy
/// `<rel>.json` names parse as epoch 0. The guessed rel is only a hint
/// for epoch-named files — a legacy file literally named `x.e<digits>`
/// is ambiguous without reading the manifest, so v3 manifests carry a
/// self-describing `path` field and `list_site_manifests` prefers it.
fn erasure_parse_manifest_name(name: &str) -> Option<(String, u64, Option<String>)> {
    let stem = name.strip_suffix(".json")?;
    if let Some((rel, suffix)) = stem.rsplit_once(".e") {
        let (digits, writer) = match suffix.split_once('.') {
            Some((digits, writer)) => (digits, Some(writer.to_string())),
            None => (suffix, None),
        };
        if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
            if let Ok(epoch) = digits.parse::<u64>() {
                return Some((rel.to_string(), epoch, writer));
            }
        }
    }
    Some((stem.to_string(), 0, None))
}

/// One manifest object discovered on a site. `relative` is the effective
/// relative path — the embedded `path` field for epoch-named manifests,
/// the literal name stem for legacy ones. `manifest` is pre-parsed for
/// epoch-named entries (which had to be read anyway to disambiguate the
/// rel) and lazily read for legacy entries.
struct SiteManifestEntry {
    relative: String,
    epoch: u64,
    writer: Option<String>,
    name: String,
    manifest: Option<ErasureManifest>,
}

/// List every manifest on a site with its effective relative path and
/// fencing epoch resolved. Epoch-named entries are read once here so the
/// `path` field can disambiguate names; unparseable epoch-named objects
/// are corrupt and skipped with a warning.
fn list_site_manifests(site: &ErasureSite) -> Result<Vec<SiteManifestEntry>> {
    let mut entries = Vec::new();
    for name in site.list_objects("manifest")? {
        let Some((rel_guess, epoch, writer)) = erasure_parse_manifest_name(&name) else {
            continue;
        };
        if epoch == 0 {
            entries.push(SiteManifestEntry {
                relative: rel_guess,
                epoch: 0,
                writer: None,
                name,
                manifest: None,
            });
            continue;
        }
        let Ok(Some(bytes)) =
            site.read_object_bounded(&format!("manifest/{name}"), MAX_COORD_OBJECT_BYTES)
        else {
            continue;
        };
        match serde_json::from_slice::<ErasureManifest>(&bytes) {
            Ok(parsed) => {
                // A legacy manifest literally named `x.e<digits>.json`
                // (or `x.e<digits>.<suffix>.json`) has no `path` field —
                // re-key it under its literal stem at epoch 0 instead of
                // the ambiguous guess.
                let (relative, epoch) = match &parsed.path {
                    Some(path) => (path.clone(), epoch),
                    None => (name.strip_suffix(".json").unwrap_or(&name).to_string(), 0),
                };
                entries.push(SiteManifestEntry {
                    relative,
                    epoch,
                    writer,
                    name,
                    manifest: Some(parsed),
                });
            }
            Err(_) => {
                eprintln!(
                    "agentfs: WARNING: unparseable manifest object manifest/{name} on {}; ignoring it",
                    site.describe()
                );
            }
        }
    }
    Ok(entries)
}

fn erasure_site_shard_rel(relative: &str, index: usize, digest: &str) -> String {
    format!(
        "data/{relative}/{}",
        erasure_named_shard_file(index, digest)
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ErasureLease {
    writer: String,
    epoch: u64,
    deadline_unix_ms: u64,
    /// Claim-unique token: proves to the writer that a scan is showing
    /// the object this claim actually wrote, not a stale view that
    /// happens to carry the same name. Zero in pre-v0.1.109 objects.
    #[serde(default)]
    nonce: u64,
}

/// A writer's pre-commit announcement: published on every site after
/// preflight and before any manifest commit, refreshed alongside the
/// lease. It lets a concurrent writer refuse a divergent spread *before*
/// writing shadowed manifests, and records exactly what generation the
/// writer intends so cleanup can prove what is safe to delete. Expired
/// intents are ignored — their writer is presumed dead and its committed
/// manifests, if any, are the durable evidence.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ErasureIntent {
    writer: String,
    epoch: u64,
    deadline_unix_ms: u64,
    /// Same purpose as the lease nonce: read-after-write self-checks.
    #[serde(default)]
    nonce: u64,
    /// Every file this spread will commit, mapped to its semantic
    /// manifest key — a divergent senior intent is by itself proof of a
    /// conflicting generation in flight.
    files: std::collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone)]
struct ErasureSpreadOptions {
    /// Unique identity of this writer; sanitized to `[A-Za-z0-9._-]` so it
    /// is safe inside remote shell temp names.
    writer: String,
    /// Lease duration; expired leases are fair game for takeover.
    lease_ttl_ms: u64,
    /// How long to wait for a contended lease before refusing.
    lease_wait_ms: u64,
}

impl Default for ErasureSpreadOptions {
    fn default() -> Self {
        ErasureSpreadOptions {
            writer: erasure_writer_id(),
            lease_ttl_ms: 120_000,
            lease_wait_ms: 300_000,
        }
    }
}

/// The writer identity is embedded in manifest object names and remote
/// shell temp names — restrict it to a shell-safe charset.
fn validate_erasure_writer(writer: &str) -> Result<()> {
    let ok = !writer.is_empty()
        && writer.len() <= 64
        && writer
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !ok {
        return Err(anyhow!(
            "writer identity must be 1-64 characters of [A-Za-z0-9._-]; got {writer:?}"
        ));
    }
    Ok(())
}

/// Process-unique writer identity, restricted to shell-safe characters.
fn erasure_writer_id() -> String {
    let seed = format!(
        "{}-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
        std::thread::current().id()
    );
    let digest = blake3::hash(seed.as_bytes()).to_hex().to_string();
    format!("afs-{}-{}", std::process::id(), &digest[..8])
}

fn erasure_lease_rel(writer: &str) -> String {
    format!("lease-{writer}.json")
}

/// Epoch arbitration object: `lease-holder-e<epoch>.json` is created
/// with create-if-absent, so at most one writer per site can ever own a
/// given fencing epoch — this is what serializes writers whose scans
/// raced past each other's lease files.
fn erasure_holder_rel(epoch: u64) -> String {
    format!("lease-holder-e{epoch}.json")
}

/// Pre-commit announcement object, epoch+writer namespaced exactly like
/// manifests so a stale writer's intent can never collide with another
/// writer's.
fn erasure_intent_rel(epoch: u64, writer: &str) -> String {
    format!("intent-e{epoch}.{writer}.json")
}

/// Parse `intent-e<epoch>.<writer>.json` -> (epoch, writer).
fn erasure_intent_name(name: &str) -> Option<(u64, String)> {
    let stem = name.strip_prefix("intent-e")?.strip_suffix(".json")?;
    let (digits, writer) = stem.split_once('.')?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((digits.parse().ok()?, writer.to_string()))
}

fn erasure_holder_epoch(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("lease-holder-e")?.strip_suffix(".json")?;
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        digits.parse().ok()
    } else {
        None
    }
}

/// Corroborated-epoch admission: a coordination object's epoch may
/// ratchet the fence or count as seniority only when identical
/// (epoch, writer) evidence appears on at least `quorum` distinct
/// sites — the same replication bar a manifest needs to be a committed
/// generation. Sub-quorum evidence is an in-flight or torn claim at
/// best and a planted forgery at worst; neither can certify history, so
/// a lone planted `intent-e<u64::MAX>` object ratchets nothing.
/// Epoch-holder names corroborate with writer `None` (they are
/// per-epoch, not per-writer). Liveness decisions never go through
/// this table — a single live lease is still a real contender.
#[derive(Default)]
struct EpochCorroboration {
    seen: std::collections::BTreeMap<(u64, Option<String>), std::collections::BTreeSet<usize>>,
}

impl EpochCorroboration {
    fn observe(&mut self, site_index: usize, epoch: u64, writer: Option<&str>) {
        self.seen
            .entry((epoch, writer.map(str::to_string)))
            .or_default()
            .insert(site_index);
    }

    /// The highest epoch established by ANY corroborated evidence.
    fn floor(&self, quorum: usize) -> u64 {
        self.seen
            .iter()
            .rev()
            .find(|(_, sites)| sites.len() >= quorum)
            .map(|((epoch, _), _)| *epoch)
            .unwrap_or(0)
    }

    /// Whether this exact (epoch, writer) claim is corroborated.
    fn admitted(&self, quorum: usize, epoch: u64, writer: Option<&str>) -> bool {
        self.seen
            .get(&(epoch, writer.map(str::to_string)))
            .is_some_and(|sites| sites.len() >= quorum)
    }
}

/// A writer that lost epoch arbitration or discovered a higher live
/// epoch withdraws its own claim: removes its lease file and its
/// holder-e<epoch> copies (only where the content still names it —
/// another site's holder for the same epoch may belong to the winner).
fn withdraw_claim(sites: &[ErasureSite], opts: &ErasureSpreadOptions, epoch: u64, nonce: u64) {
    let holder_rel = erasure_holder_rel(epoch);
    for site in sites {
        if let Ok(Some(bytes)) = site.read_object_bounded(&holder_rel, MAX_COORD_OBJECT_BYTES) {
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if value.get("writer").and_then(|writer| writer.as_str())
                    == Some(opts.writer.as_str())
                    && value.get("nonce").and_then(|nonce| nonce.as_u64()) == Some(nonce)
                {
                    let _ = site.remove_object(&holder_rel);
                }
            }
        }
        // Remove our own lease only when it still carries this
        // incarnation's nonce — a foreign incarnation that superseded
        // this name owns the object now and must not lose it.
        if let Ok(Some(bytes)) =
            site.read_object_bounded(&erasure_lease_rel(&opts.writer), MAX_COORD_OBJECT_BYTES)
        {
            match serde_json::from_slice::<ErasureLease>(&bytes) {
                Ok(existing) if existing.nonce != nonce => continue,
                _ => {
                    let _ = site.remove_object(&erasure_lease_rel(&opts.writer));
                }
            }
        }
    }
}

fn erasure_now_unix_ms() -> u64 {
    static EPOCH: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    // Fault-injection hook (env-gated, off by default):
    // `AGENTFS_ERASURE_CLOCK_RATE=num/den` makes this process's clock
    // advance at a rational rate relative to real time — the rate-skew
    // half of the ratchet bound (a peer too slow to ratchet inside its
    // freeze window looks dead; too fast is just eager). The simulated
    // clock starts at real time when the process starts and drifts from
    // there.
    let now = match std::env::var("AGENTFS_ERASURE_CLOCK_RATE")
        .ok()
        .and_then(|raw| {
            raw.split_once('/').and_then(|(num, den)| {
                num.parse::<u64>()
                    .ok()
                    .zip(den.parse::<u64>().ok())
                    .filter(|(_, den)| *den > 0)
            })
        }) {
        Some((num, den)) => {
            let epoch = *EPOCH.get_or_init(|| now);
            let drift = now.saturating_sub(epoch).saturating_mul(num) / den;
            // `AGENTFS_ERASURE_CLOCK_REVERSE=1` runs the rate backwards:
            // a clock that loses time across a lease renewal — its
            // deadlines regress, so the ratchet evidence it leaves is
            // neither live-looking nor provably frozen.
            if std::env::var("AGENTFS_ERASURE_CLOCK_REVERSE")
                .ok()
                .as_deref()
                == Some("1")
            {
                epoch.saturating_sub(drift)
            // `AGENTFS_ERASURE_CLOCK_OSCILLATE_MS=P` alternates the
            // drift's sign every P real milliseconds — repeated
            // forward/backward steps across every wait and renewal.
            } else if let Some(period) = std::env::var("AGENTFS_ERASURE_CLOCK_OSCILLATE_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|p| *p > 0)
            {
                if (now.saturating_sub(epoch) / period) % 2 == 1 {
                    epoch.saturating_sub(drift)
                } else {
                    epoch.saturating_add(drift)
                }
            } else {
                epoch.saturating_add(drift)
            }
        }
        None => now,
    };
    // Second fault hook: `AGENTFS_ERASURE_CLOCK_SKEW_MS` applies a fixed
    // offset on top of the (possibly rate-shifted) clock.
    match std::env::var("AGENTFS_ERASURE_CLOCK_SKEW_MS")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
    {
        Some(skew) if skew < 0 => now.saturating_sub((-skew) as u64),
        Some(skew) => now.saturating_add(skew as u64),
        None => now,
    }
}

/// Claim-unique token for the read-after-write self-check: every
/// coordination object a claim publishes carries it, so the writer can
/// tell "the scan sees what I wrote" from "the scan is replaying an
/// older view that happens to reuse the name".
/// Env-gated fault hooks modelling a site that survives power loss with
/// a torn object or a lost rename: `AGENTFS_ERASURE_TEAR=<substr>[@site]`
/// truncates each matching committed object to half its length, and
/// `AGENTFS_ERASURE_LOST=<substr>[@site]` removes it outright. Applied
/// after the write completes, so the object exists exactly as a
/// power-cut store could return it: name present, contents partial or
/// the directory entry gone. Local sites only — a remote host runs the
/// same atomic-write discipline, so the protocol response is identical.
fn erasure_powercut_hook(site: &str, relative: &str, path: &std::path::Path) {
    for (env, tear) in [
        ("AGENTFS_ERASURE_TEAR", true),
        ("AGENTFS_ERASURE_LOST", false),
    ] {
        let Ok(spec) = std::env::var(env) else {
            continue;
        };
        // Comma-separated specs so one fault can model compound damage
        // (torn lease + torn manifest in the same power cut).
        let fired = spec.split(',').any(|piece| {
            let (needle, site_filter) = match piece.split_once('@') {
                Some((needle, filter)) => (needle, Some(filter)),
                None => (piece, None),
            };
            relative.contains(needle)
                && site_filter
                    .map(|filter| site.contains(filter))
                    .unwrap_or(true)
        });
        if !fired {
            continue;
        }
        if tear {
            if let Ok(meta) = std::fs::metadata(path) {
                if let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) {
                    let _ = file.set_len(meta.len() / 2);
                }
            }
        } else {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn erasure_fresh_nonce() -> u64 {
    let seed = format!(
        "{}-{}-{}",
        std::process::id(),
        erasure_writer_id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let digest = blake3::hash(seed.as_bytes());
    u64::from_le_bytes(digest.as_bytes()[..8].try_into().unwrap())
}

/// Every `lease-*.json` object on a site: (writer, lease). Malformed
/// entries are skipped; expired entries still floor the next epoch.
fn list_site_leases(site: &ErasureSite) -> Result<Vec<ErasureLease>> {
    let mut leases = Vec::new();
    for name in site.list_lease_names()? {
        if erasure_holder_epoch(&name).is_some() {
            continue;
        }
        if let Ok(Some(bytes)) = site.read_object_bounded(&name, MAX_COORD_OBJECT_BYTES) {
            if let Ok(lease) = serde_json::from_slice::<ErasureLease>(&bytes) {
                leases.push(lease);
            }
        }
    }
    Ok(leases)
}

/// Acquire the writer lease on every site and return the common fencing
/// epoch. Per-writer lease files mean a crashed writer's object is never
/// overwritten — it expires on its deadline — and a takeover only happens
/// after that deadline, so a paused holder keeps its lease for the TTL.
/// The epoch floor is the maximum epoch ever seen on any site, live or
/// expired, so epochs increase monotonically across writers.
///
/// Liveness is judged by the deadline-ratchet rule, not raw wall-clock
/// comparison: a contender lease is ignored only once its (deadline,
/// nonce) pair has been observed unchanged for a full TTL. A lease that
/// looks expired to us but keeps ratcheting is a live writer whose clock
/// is behind ours — blocking on it is the skew-safe direction; a dead
/// writer whose clock was ahead freezes out within one TTL regardless of
/// how far its deadline reached.
///
/// The floor ratchets only on *corroborated* epochs — evidence the same
/// (epoch, writer) claim on at least `quorum` distinct sites. A lone
/// planted `intent-e<u64::MAX>` or holder name can no longer exhaust
/// the fencing sequence from a single site.
fn claim_lease_set(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    quorum: usize,
    tracker: &mut DeadlineTracker,
    floors: &mut Vec<u64>,
) -> Result<ErasureLease> {
    floors.clear();
    floors.resize(sites.len(), 0);
    // The incarnation token: one nonce for every claim attempt of this
    // spread. A `lease-<name>` carrying a different nonce belongs to a
    // foreign incarnation — a second process that reused this writer
    // name. It is then an ordinary contender: while live it blocks the
    // claim (typed LeaseContended at the bound — never a silent alias);
    // once proven dead its name is cleanly superseded.
    let incarnation = erasure_fresh_nonce();
    let deadline_at = erasure_now_unix_ms() + opts.lease_wait_ms;
    // Monotonic backstop: a clock running backwards makes the wall-clock
    // bound unreachable (now() never catches up) — the same wait then
    // hangs instead of refusing. This bound fires on elapsed real time,
    // so the wait always terminates with the same typed refusal the
    // wall-clock bound would produce. Safety is unaffected: the bound
    // only decides *when* to give up, never *what* to conclude.
    let real_deadline = Instant::now() + std::time::Duration::from_millis(opts.lease_wait_ms);
    // Fault-injection hook (env-gated, off by default): a writer whose
    // scan pretends to see no coordination state at all. This forces the
    // racing-claim interleaving that real latency could produce — the
    // writer claims floor+1 = 1 regardless of committed history — so
    // post-commit arbitration can be proven deterministically.
    let floor_blind = erasure_fault_armed("claim-floor-blind");
    let mut blind_attempts = 0u32;
    // When the wait expires on a contender whose deadline was already
    // past our clock yet kept ratcheting, report the observed offset
    // instead of a generic contention error.
    let mut observed_skew_ms = 0u64;
    // Occupied-epoch memory: losing a holder create-if-absent is atomic
    // proof some writer durably holds that epoch — unlike a name-scan it
    // cannot be forged by a planted object, so the next attempt may skip
    // it without quorum. This keeps the corroborated floor live over a
    // majority-rewound site set: sub-quorum residue cannot ratchet the
    // floor, but it must not wedge the claim on an epoch it vetoes.
    let mut contested = 0u64;
    loop {
        let now = erasure_now_unix_ms();
        let mut floor = 0u64;
        let mut contender: Option<(String, ErasureLease)> = None;
        if !floor_blind {
            let mut corroboration = EpochCorroboration::default();
            for (site_index, site) in sites.iter().enumerate() {
                let mut persistent = 0u64;
                for name in site.list_lease_names()? {
                    if let Some(epoch) = erasure_holder_epoch(&name) {
                        corroboration.observe(site_index, epoch, None);
                        persistent = persistent.max(epoch);
                    }
                }
                // Stranded intents ratchet the epoch floor too: their
                // writer claimed that epoch even if its lease vanished.
                for name in site.list_intent_names()? {
                    if let Some((epoch, writer)) = erasure_intent_name(&name) {
                        corroboration.observe(site_index, epoch, Some(&writer));
                    }
                }
                let leases = list_site_leases(site)?;
                for other in &leases {
                    corroboration.observe(site_index, other.epoch, Some(&other.writer));
                }
                for other in leases {
                    if other.writer == opts.writer && other.nonce == incarnation {
                        continue;
                    }
                    match tracker
                        .observe(
                            site_index,
                            &erasure_lease_rel(&other.writer),
                            other.deadline_unix_ms,
                            other.nonce,
                            now,
                        )
                        .state
                    {
                        DeadlineState::Dead => {}
                        _ => {
                            if other.deadline_unix_ms <= now {
                                observed_skew_ms =
                                    observed_skew_ms.max(now - other.deadline_unix_ms);
                            }
                            if contender.as_ref().is_none_or(|(_, held)| {
                                (other.epoch, &other.writer) > (held.epoch, &held.writer)
                            }) {
                                contender = Some((site.describe(), other.clone()));
                            }
                        }
                    }
                }
                let _ = persistent;
            }
            floor = corroboration.floor(quorum);
        }
        // The persistent-epoch floor (holders + committed manifests —
        // state a later scan must never regress below) is recorded only
        // once the way is clear to claim; while a contender blocks,
        // re-scanning manifests every poll would be pure waste.
        if contender.is_none() && !floor_blind {
            for (site_index, site) in sites.iter().enumerate() {
                let mut persistent = 0u64;
                for name in site.list_lease_names()? {
                    if let Some(epoch) = erasure_holder_epoch(&name) {
                        persistent = persistent.max(epoch);
                    }
                }
                for entry in list_site_manifests(site).unwrap_or_default() {
                    persistent = persistent.max(entry.epoch);
                }
                floors[site_index] = floors[site_index].max(persistent);
            }
        }
        match contender {
            None => {
                // A forged object can claim epoch u64::MAX: floor + 1
                // must refuse typed, never panic (debug) or wrap to
                // epoch 0 and regress the fencing sequence (release).
                let Some(epoch) = floor.max(contested).checked_add(1) else {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Fenced,
                        "(site set)",
                        "coordination evidence already sits at the maximum epoch; the fencing sequence is exhausted — refusing rather than regress it",
                    )
                    .into());
                };
                let nonce = incarnation;
                let mut lease = ErasureLease {
                    writer: opts.writer.clone(),
                    epoch,
                    deadline_unix_ms: erasure_now_unix_ms() + opts.lease_ttl_ms,
                    nonce,
                };
                let bytes = serde_json::to_vec(&lease)?;
                for site in sites {
                    site.write_object_atomic(
                        &opts.writer,
                        &erasure_lease_rel(&opts.writer),
                        &bytes,
                    )?;
                }
                // Arbitrate the epoch: `lease-holder-e<epoch>.json` is
                // create-if-absent, so at most one writer per site owns
                // a given epoch — two writers whose scans raced past
                // each other's lease files cannot both proceed at the
                // same fencing epoch.
                let holder_rel = erasure_holder_rel(epoch);
                let holder_bytes = serde_json::to_vec(&serde_json::json!({
                    "writer": opts.writer,
                    "epoch": epoch,
                    "nonce": nonce,
                }))?;
                let mut lost = false;
                for site in sites {
                    match site.create_object_new(&holder_rel, &holder_bytes) {
                        Ok(true) => {}
                        Ok(false) => {
                            let mine = site
                                .read_object_bounded(&holder_rel, MAX_COORD_OBJECT_BYTES)
                                .ok()
                                .flatten()
                                .and_then(|bytes| {
                                    serde_json::from_slice::<serde_json::Value>(&bytes).ok()
                                })
                                .and_then(|value| {
                                    let writer = value
                                        .get("writer")
                                        .and_then(|writer| writer.as_str())
                                        .map(str::to_string)?;
                                    let holder_nonce = value.get("nonce")?.as_u64()?;
                                    Some(writer == opts.writer && holder_nonce == nonce)
                                })
                                .unwrap_or(false);
                            if !mine {
                                lost = true;
                            }
                        }
                        Err(error) => return Err(error),
                    }
                }
                if lost {
                    // The epoch is taken by a peer — withdraw our claim
                    // and loop; their live lease is now visible, so the
                    // next iteration waits on it like any contender.
                    // The observed conflict is proof the epoch is
                    // durably occupied: never attempt it again, even if
                    // name-scan floors keep pointing below it.
                    contested = contested.max(epoch);
                    withdraw_claim(sites, opts, epoch, nonce);
                    // A peer whose lease evidence is hidden can keep the
                    // epoch occupied without ever becoming a visible
                    // contender, which would loop forever. Bound it by the
                    // same wait deadline as every other coordination wait.
                    if erasure_now_unix_ms() >= deadline_at || Instant::now() >= real_deadline {
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::LeaseContended,
                            "(site set)",
                            "claim epochs were repeatedly taken by a peer whose lease evidence never became visible",
                        )
                        .into());
                    }
                    if floor_blind {
                        blind_attempts += 1;
                        if blind_attempts > 8 {
                            return Err(ErasureSiteError::new(
                                ErasureSiteErrorKind::LeaseContended,
                                "(site set)",
                                "floor-blind claim could not arbitrate an epoch",
                            )
                            .into());
                        }
                    }
                    std::thread::sleep(std::time::Duration::from_millis(250));
                    continue;
                }
                // Settle window, then a final rescan: a writer whose
                // floor came from an incomplete scan can hold a lower
                // epoch concurrently. The greater epoch wins; on seeing
                // a greater live epoch we withdraw and wait like a
                // normal contender.
                std::thread::sleep(std::time::Duration::from_millis(500));
                let now = erasure_now_unix_ms();
                let mut superseded = false;
                let mut invisible: Option<String> = None;
                for (site_index, site) in sites.iter().enumerate() {
                    let leases = list_site_leases(site)?;
                    for other in &leases {
                        if other.writer == opts.writer || other.epoch <= epoch {
                            continue;
                        }
                        match tracker
                            .observe(
                                site_index,
                                &erasure_lease_rel(&other.writer),
                                other.deadline_unix_ms,
                                other.nonce,
                                now,
                            )
                            .state
                        {
                            DeadlineState::Dead => {}
                            _ => superseded = true,
                        }
                    }
                    // Read-after-write self-check on the claim's own
                    // evidence — through the same list/read path peers
                    // will scan with. A site that does not show the
                    // lease and holder we just durably wrote is lying
                    // to scans; we wait for it to converge below rather
                    // than proceeding blind.
                    let own_visible = leases.iter().any(|other| {
                        other.writer == opts.writer && other.epoch == epoch && other.nonce == nonce
                    }) && site
                        .read_object_bounded(&holder_rel, MAX_COORD_OBJECT_BYTES)
                        .ok()
                        .flatten()
                        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
                        .and_then(|value| value.get("nonce").and_then(|nonce| nonce.as_u64()))
                        == Some(nonce);
                    if !own_visible {
                        invisible = Some(site.describe());
                    }
                }
                if superseded {
                    withdraw_claim(sites, opts, epoch, nonce);
                    continue;
                }
                if let Some(site_name) = invisible {
                    if erasure_now_unix_ms() >= deadline_at || Instant::now() >= real_deadline {
                        withdraw_claim(sites, opts, epoch, nonce);
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::Visibility,
                            &site_name,
                            format!(
                                "site scan does not show the lease/holder this claim wrote at epoch {epoch} (nonce {nonce:#x}); refusing to commit on a scan path that hides fresh writes"
                            ),
                        )
                        .into());
                    }
                    std::thread::sleep(std::time::Duration::from_millis(300));
                    continue;
                }
                // CAS + settle + rescan already cost a round trip per
                // site; the prune pass adds another. Renew in between so
                // no single segment can outlast the TTL and self-fence.
                extend_lease_deadline(sites, opts, &mut lease)?;
                // Prune coordination files proven dead by the ratchet
                // rule: an object is removed only when its (deadline,
                // nonce) has been observed unchanged for a full TTL —
                // a lease or intent that could still be live (including
                // one whose writer's clock is behind ours) is never
                // touched.
                for (site_index, site) in sites.iter().enumerate() {
                    let now = erasure_now_unix_ms();
                    if let Ok(names) = site.list_lease_names() {
                        for name in names {
                            if name == erasure_lease_rel(&opts.writer)
                                || erasure_holder_epoch(&name).is_some()
                            {
                                continue;
                            }
                            if let Ok(Some(bytes)) =
                                site.read_object_bounded(&name, MAX_COORD_OBJECT_BYTES)
                            {
                                if let Ok(old) = serde_json::from_slice::<ErasureLease>(&bytes) {
                                    if tracker
                                        .observe(
                                            site_index,
                                            &name,
                                            old.deadline_unix_ms,
                                            old.nonce,
                                            now,
                                        )
                                        .state
                                        == DeadlineState::Dead
                                    {
                                        let _ = site.remove_object(&name);
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(names) = site.list_intent_names() {
                        for name in names {
                            if let Ok(Some(bytes)) =
                                site.read_object_bounded(&name, MAX_COORD_OBJECT_BYTES)
                            {
                                if let Ok(old) = serde_json::from_slice::<ErasureIntent>(&bytes) {
                                    if tracker
                                        .observe(
                                            site_index,
                                            &name,
                                            old.deadline_unix_ms,
                                            old.nonce,
                                            now,
                                        )
                                        .state
                                        == DeadlineState::Dead
                                    {
                                        let _ = site.remove_object(&name);
                                    }
                                }
                            }
                        }
                    }
                }
                // The claim's own post-write work — arbitration, settle,
                // rescan, prune — costs a round trip per site on slow
                // transports. Refresh the deadline so the lease handed
                // to the spread starts with a full TTL, not whatever
                // the claim phase left over.
                extend_lease_deadline(sites, opts, &mut lease)?;
                return Ok(lease);
            }
            Some((site_name, holder)) => {
                if erasure_now_unix_ms() >= deadline_at || Instant::now() >= real_deadline {
                    if observed_skew_ms > 0 && holder.deadline_unix_ms <= erasure_now_unix_ms() {
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::ClockSkew,
                            &site_name,
                            format!(
                                "peer lease at epoch {} (writer {}) is {}ms past its deadline yet still renewing — its clock trails this host's by roughly that much; refusing to judge liveness across that skew",
                                holder.epoch, holder.writer, observed_skew_ms
                            ),
                        )
                        .into());
                    }
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::LeaseContended,
                        &site_name,
                        format!(
                            "site-set writer lease held by {} at epoch {} until unix-ms {}; refusing to race its commits",
                            holder.writer, holder.epoch, holder.deadline_unix_ms
                        ),
                    )
                    .into());
                }
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
        }
    }
}

/// Extend the held lease on every site. Also detects fencing loss: if a
/// higher-epoch live lease appeared, this writer was presumed dead and
/// must stop — its remaining commits land at a losing epoch name anyway,
/// but failing fast is honest.
/// Rewrite our lease deadline on every site. The lapse check is the
/// forfeit rule: if our previously published deadline already passed,
/// the site set had a window in which no live lease named us — a peer
/// could have claimed seniority and a junior could have completed in
/// that gap. Rather than risk committing a generation we can no longer
/// prove is the winner, a writer that let its lease lapse refuses: this
/// is what makes "my success implies my lease was continuously visible"
/// true end to end.
fn extend_lease_deadline(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    lease: &mut ErasureLease,
) -> Result<()> {
    if erasure_now_unix_ms() > lease.deadline_unix_ms {
        return Err(ErasureSiteError::new(
            ErasureSiteErrorKind::Fenced,
            "(site set)",
            format!(
                "writer lease at epoch {} lapsed before renewal; forfeiting the spread",
                lease.epoch
            ),
        )
        .into());
    }
    lease.deadline_unix_ms = erasure_now_unix_ms() + opts.lease_ttl_ms;
    let bytes = serde_json::to_vec(lease)?;
    for site in sites {
        // Incarnation guard: if this writer name was superseded by a
        // newer incarnation (our lease went dead-looking to another
        // process), overwriting it would plant OUR stale nonce where
        // the survivor's own-evidence check expects its own — a
        // denial-of-service by name collision. Refuse instead.
        if let Ok(Some(existing)) =
            site.read_object_bounded(&erasure_lease_rel(&opts.writer), MAX_COORD_OBJECT_BYTES)
        {
            if let Ok(existing) = serde_json::from_slice::<ErasureLease>(&existing) {
                if existing.nonce != lease.nonce {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Fenced,
                        &site.describe(),
                        format!(
                            "writer name {} superseded by a newer incarnation (nonce {:#x}); aborting",
                            opts.writer, existing.nonce
                        ),
                    )
                    .into());
                }
            }
        }
        site.write_object_atomic(&opts.writer, &erasure_lease_rel(&opts.writer), &bytes)?;
    }
    Ok(())
}

fn renew_lease_set(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    lease: &mut ErasureLease,
    tracker: &mut DeadlineTracker,
) -> Result<()> {
    erasure_fault("lease-renewal");
    extend_lease_deadline(sites, opts, lease)?;
    let now = erasure_now_unix_ms();
    for (site_index, site) in sites.iter().enumerate() {
        for other in list_site_leases(site)? {
            if other.writer == opts.writer || other.epoch <= lease.epoch {
                continue;
            }
            match tracker
                .observe(
                    site_index,
                    &erasure_lease_rel(&other.writer),
                    other.deadline_unix_ms,
                    other.nonce,
                    now,
                )
                .state
            {
                // A proven-dead higher-epoch lease cannot be fencing us —
                // its writer is gone; its epoch already floored ours.
                DeadlineState::Dead => {}
                _ => {
                    return Err(ErasureSiteError::new(
                        ErasureSiteErrorKind::Fenced,
                        &site.describe(),
                        format!(
                            "lease epoch {} superseded by {} at epoch {}; aborting so no late commits land",
                            lease.epoch, other.writer, other.epoch
                        ),
                    )
                    .into());
                }
            }
        }
    }
    Ok(())
}

/// Release the held lease and our intent on every site (best effort).
/// Both are epoch+writer namespaced so we only ever remove our own.
fn release_coordination(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    epoch: u64,
    nonce: u64,
) {
    for site in sites {
        // Release only this incarnation's lease — if the name was
        // superseded while we were still running (our lease went
        // dead-looking to another process) the survivor's object is
        // not ours to remove.
        let ours = site
            .read_object_bounded(&erasure_lease_rel(&opts.writer), MAX_COORD_OBJECT_BYTES)
            .ok()
            .flatten()
            .and_then(|bytes| serde_json::from_slice::<ErasureLease>(&bytes).ok())
            .map(|existing| existing.nonce == nonce)
            .unwrap_or(true);
        if ours {
            let _ = site.remove_object(&erasure_lease_rel(&opts.writer));
        }
        let _ = site.remove_object(&erasure_intent_rel(epoch, &opts.writer));
    }
}

/// Extend the lease and intent deadlines inside arbitration — no
/// fencing check: a senior's live lease there is evidence the scan
/// itself must judge (refuse a divergent senior, wait for an unresolved
/// one, or converge past a same-content winner), not a reason to abort.
fn extend_coordination(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    lease: &mut ErasureLease,
    intent: Option<&mut ErasureIntent>,
) -> Result<()> {
    extend_lease_deadline(sites, opts, lease)?;
    if let Some(intent) = intent {
        intent.deadline_unix_ms = lease.deadline_unix_ms;
        let bytes = serde_json::to_vec(intent)?;
        for site in sites {
            site.write_object_atomic(
                &opts.writer,
                &erasure_intent_rel(lease.epoch, &opts.writer),
                &bytes,
            )?;
        }
    }
    Ok(())
}

/// Renew the lease and, once it exists, the intent's deadline with it —
/// an intent is live exactly as long as the lease that backs it.
fn renew_coordination(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    lease: &mut ErasureLease,
    intent: Option<&mut ErasureIntent>,
    tracker: &mut DeadlineTracker,
) -> Result<()> {
    renew_lease_set(sites, opts, lease, tracker)?;
    if let Some(intent) = intent {
        intent.deadline_unix_ms = lease.deadline_unix_ms;
        let bytes = serde_json::to_vec(intent)?;
        for site in sites {
            site.write_object_atomic(
                &opts.writer,
                &erasure_intent_rel(lease.epoch, &opts.writer),
                &bytes,
            )?;
        }
    }
    Ok(())
}

/// Split every file of `input` into `data + parity` shards and place shard
/// `i` on `sites[i]` under `data/<relative path>`, with the file's
/// integrity manifest under `manifest/<relative path>.json` on the same
/// site. Sites may be local directories or `[user@]host:/path` remotes.
///
/// Uploads are atomic (temporary name, fsync, rename) and the manifest is
/// committed last, so a site either carries a complete file or none of it.
/// Re-running is idempotent and resumable: shard names are
/// content-addressed by their BLAKE3 prefix, so an interrupted upload
/// resumes without rewriting intact shards, while a committed manifest
/// with different contents for the same path is refused as a divergent
/// spread rather than overwritten. Every site must accept its shard —
/// the command fails loudly naming the site rather than reporting
/// success with reduced redundancy. Empty directories are not preserved.
/// Test convenience wrapper: default options (auto writer, 120 s TTL).
#[cfg(test)]
fn erasure_spread(
    input: &Path,
    sites: &[ErasureSite],
    data: usize,
    parity: usize,
) -> Result<serde_json::Value> {
    erasure_spread_opts(input, sites, data, parity, &ErasureSpreadOptions::default())
}

/// Semantic identity of a manifest for divergence checks: every field
/// except writer identity, fencing epoch, and the self-describing path
/// (metadata about who placed it, not what it contains).
fn erasure_manifest_key(manifest: &ErasureManifest) -> serde_json::Value {
    serde_json::json!({
        "version": manifest.version,
        "data": manifest.data,
        "parity": manifest.parity,
        "original_len": manifest.original_len,
        "blake3": manifest.blake3,
        "shard_len": manifest.shard_len,
        "shard_digests": manifest.shard_digests,
    })
}

/// The seniority order gather uses: (epoch, writer) lexicographic.
fn erasure_senior(epoch: u64, writer: Option<&str>, lease: &ErasureLease, ours: &str) -> bool {
    epoch > lease.epoch || (epoch == lease.epoch && writer > Some(ours))
}

/// Why an arbitration pass could not certify cleanliness. The kind
/// matters at the wait bound: a scan hiding our own fresh evidence is a
/// lying-store refusal, a ratcheting-but-expired peer is clock skew, and
/// an ordinary live senior claim is fencing.
#[derive(Debug)]
enum ArbBlock {
    /// Live (or unproven) senior coordination evidence is in flight.
    SeniorEvidence,
    /// A site failed the read-after-write self-check — it does not show
    /// evidence this writer durably committed there.
    OwnEvidenceHidden(String),
    /// Blocking evidence is expired to our clock but unproven — a peer
    /// whose clock may be behind ours by roughly this much.
    PeerClockBehind(u64),
}

/// One site's coordination view, collected once per arbitration pass:
/// describe string, manifest entries, lease/holder names, intent names,
/// and parsed lease bodies.
type SiteScanView = (
    String,
    Vec<SiteManifestEntry>,
    Vec<String>,
    Vec<String>,
    Vec<ErasureLease>,
);

/// One arbitration pass over the site set: scan manifests, intents, and
/// leases for senior evidence, plus the read-after-write self-check on
/// our own published coordination state. Returns Ok(Clean) when no
/// senior evidence exists and every site shows what we wrote, Ok(Blocked)
/// when a wait is warranted, and Err on a typed refusal — the same rules
/// gather's deterministic winner ordering implies, evaluated at decision
/// time.
#[allow(clippy::too_many_arguments)]
fn erasure_seniority_scan(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    quorum: usize,
    lease: &ErasureLease,
    intent: Option<&ErasureIntent>,
    planned: &[(String, serde_json::Value)],
    expect_own_manifests: bool,
    tracker: &mut DeadlineTracker,
    floors: &mut [u64],
) -> Result<Result<(), ArbBlock>> {
    // A lapsed lease means there was a window with no live lease naming
    // us — a peer could have claimed seniority and a junior could have
    // completed during it. We can no longer prove our generation is the
    // gather winner, so we forfeit rather than risk a false success.
    let now = erasure_now_unix_ms();
    if now > lease.deadline_unix_ms {
        return Err(ErasureSiteError::new(
            ErasureSiteErrorKind::Fenced,
            "(site set)",
            format!(
                "writer lease at epoch {} lapsed before arbitration; forfeiting the spread",
                lease.epoch
            ),
        )
        .into());
    }
    let mut blocked: Option<ArbBlock> = None;
    let mut block = |candidate: ArbBlock| {
        let replace = match (&blocked, &candidate) {
            // A lying scan outranks everything — it makes all other
            // evidence untrustworthy.
            (None, _) => true,
            (Some(ArbBlock::SeniorEvidence), _) => true,
            (Some(ArbBlock::PeerClockBehind(_)), ArbBlock::OwnEvidenceHidden(_)) => true,
            (Some(ArbBlock::PeerClockBehind(have)), ArbBlock::PeerClockBehind(new)) => new > have,
            _ => false,
        };
        if replace {
            blocked = Some(candidate);
        }
    };
    // Pass 1: every site's coordination view, collected once — the
    // listings feed both the corroboration table and the per-site
    // checks below, so corroboration costs no extra round-trips.
    // Corroboration keys every epoch-bearing object by (epoch, writer):
    // committed manifests, stranded intents, lease bodies, and
    // epoch-holder names (writer `None` — holders are per-epoch).
    let mut corroboration = EpochCorroboration::default();
    let mut views: Vec<SiteScanView> = Vec::with_capacity(sites.len());
    for (site_index, site) in sites.iter().enumerate() {
        let site_name = site.describe();
        let entries = list_site_manifests(site)
            .with_context(|| format!("arbitration scan on {site_name}"))?;
        let lease_names = site.list_lease_names()?;
        let intent_names = site.list_intent_names()?;
        let leases = list_site_leases(site)?;
        for entry in &entries {
            corroboration.observe(site_index, entry.epoch, entry.writer.as_deref());
        }
        for name in &intent_names {
            if let Some((epoch, writer)) = erasure_intent_name(name) {
                corroboration.observe(site_index, epoch, Some(&writer));
            }
        }
        for other in &leases {
            corroboration.observe(site_index, other.epoch, Some(&other.writer));
        }
        for name in &lease_names {
            if let Some(epoch) = erasure_holder_epoch(name) {
                corroboration.observe(site_index, epoch, None);
            }
        }
        views.push((site_name, entries, lease_names, intent_names, leases));
    }
    // Pass 2: the per-site checks, in the same order as the listings.
    for (site_index, (site_name, entries, lease_names, intent_names, leases)) in
        views.iter().enumerate()
    {
        let site = &sites[site_index];
        let mut persistent = entries.iter().map(|entry| entry.epoch).max().unwrap_or(0);
        for name in lease_names {
            if let Some(epoch) = erasure_holder_epoch(name) {
                persistent = persistent.max(epoch);
            }
        }
        if persistent < floors[site_index] {
            return Err(ErasureSiteError::new(
                ErasureSiteErrorKind::Visibility,
                site_name,
                format!(
                    "site scan regressed: persistent epoch evidence fell from {} to {persistent} — the scan path is replaying a stale snapshot",
                    floors[site_index]
                ),
            )
            .into());
        }
        floors[site_index] = floors[site_index].max(persistent);
        for (relative, our_key) in planned {
            for entry in entries.iter().filter(|entry| entry.relative == *relative) {
                // Seniority counts only when the claim is corroborated
                // on >= quorum sites — a lone planted manifest name at
                // a huge epoch cannot fence a real writer.
                if !erasure_senior(entry.epoch, entry.writer.as_deref(), lease, &opts.writer)
                    || !corroboration.admitted(quorum, entry.epoch, entry.writer.as_deref())
                {
                    continue;
                }
                let key = match &entry.manifest {
                    Some(parsed) => Some(erasure_manifest_key(parsed)),
                    None => site
                        .read_object_bounded(
                            &format!("manifest/{}", entry.name),
                            MAX_COORD_OBJECT_BYTES,
                        )
                        .ok()
                        .flatten()
                        .and_then(|bytes| serde_json::from_slice::<ErasureManifest>(&bytes).ok())
                        .map(|parsed| erasure_manifest_key(&parsed)),
                };
                if let Some(key) = key {
                    if key != *our_key {
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::Divergent,
                            site_name,
                            format!(
                                "a concurrent spread committed a different manifest for {relative} at epoch {} (writer {:?}); this spread's generation is shadowed — refusing to report a false success",
                                entry.epoch, entry.writer
                            ),
                        )
                        .into());
                    }
                }
            }
            // Post-commit passes: this generation must be represented
            // in the site's manifest scan by *content key* — our own
            // committed manifest, or an adopted one a previous writer
            // left for identical content. A site that cannot show it
            // is not reporting the truth gather would publish either.
            if expect_own_manifests {
                let represented = entries
                    .iter()
                    .filter(|entry| entry.relative == *relative)
                    .any(|entry| {
                        let key = match &entry.manifest {
                            Some(parsed) => Some(erasure_manifest_key(parsed)),
                            None => site
                                .read_object_bounded(
                                    &format!("manifest/{}", entry.name),
                                    MAX_COORD_OBJECT_BYTES,
                                )
                                .ok()
                                .flatten()
                                .and_then(|bytes| {
                                    serde_json::from_slice::<ErasureManifest>(&bytes).ok()
                                })
                                .map(|parsed| erasure_manifest_key(&parsed)),
                        };
                        key.as_ref() == Some(our_key)
                    });
                if !represented {
                    block(ArbBlock::OwnEvidenceHidden(format!(
                        "{site_name} (committed manifest for {relative})"
                    )));
                }
            }
        }
        // Own lease + holder + intent must be visible in the *listings*
        // with this claim's nonce — the read-after-write proof that this
        // site's scan path surfaces fresh writes at all.
        let own_lease_visible = leases.iter().any(|other| {
            other.writer == opts.writer && other.epoch == lease.epoch && other.nonce == lease.nonce
        });
        if !own_lease_visible {
            block(ArbBlock::OwnEvidenceHidden(format!("{site_name} (lease)")));
        }
        let holder_rel = erasure_holder_rel(lease.epoch);
        if !lease_names.contains(&holder_rel) {
            block(ArbBlock::OwnEvidenceHidden(format!(
                "{site_name} (epoch holder)"
            )));
        } else {
            match site.read_object_bounded(&holder_rel, MAX_COORD_OBJECT_BYTES) {
                Ok(Some(bytes)) => {
                    let holder_writer = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|value| {
                            value
                                .get("writer")
                                .and_then(|writer| writer.as_str())
                                .map(str::to_string)
                        });
                    match holder_writer.as_deref() {
                        Some(writer) if writer == opts.writer => {}
                        // A holder at our epoch naming another writer means
                        // the store broke create-if-absent — no protocol can
                        // arbitrate over that; refuse outright.
                        Some(other) => {
                            return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::Visibility,
                            site_name,
                            format!(
                                "epoch holder for epoch {} names {other:?} though this claim won the create-if-absent; the store's exclusivity guarantee is broken",
                                lease.epoch
                            ),
                        )
                        .into());
                        }
                        None => block(ArbBlock::OwnEvidenceHidden(format!(
                            "{site_name} (unparseable epoch holder)"
                        ))),
                    }
                }
                _ => block(ArbBlock::OwnEvidenceHidden(format!(
                    "{site_name} (unreadable epoch holder)"
                ))),
            }
        }
        if let Some(intent) = intent {
            let intent_rel = erasure_intent_rel(lease.epoch, &opts.writer);
            let intent_visible = intent_names.contains(&intent_rel)
                && site
                    .read_object_bounded(&intent_rel, MAX_COORD_OBJECT_BYTES)
                    .ok()
                    .flatten()
                    .and_then(|bytes| serde_json::from_slice::<ErasureIntent>(&bytes).ok())
                    .map(|seen| seen.nonce == intent.nonce)
                    .unwrap_or(false);
            if !intent_visible {
                block(ArbBlock::OwnEvidenceHidden(format!("{site_name} (intent)")));
            }
        }
        // Senior intents and leases through the ratchet rule: Live or
        // Pending evidence blocks; Dead is ignored — its committed
        // manifests, if any, are the durable evidence.
        for name in intent_names {
            let Some((epoch, writer)) = erasure_intent_name(name) else {
                continue;
            };
            if writer == opts.writer
                || !erasure_senior(epoch, Some(&writer), lease, &opts.writer)
                || !corroboration.admitted(quorum, epoch, Some(&writer))
            {
                continue;
            }
            let Ok(Some(bytes)) = site.read_object_bounded(name, MAX_COORD_OBJECT_BYTES) else {
                continue;
            };
            let Ok(peer_intent) = serde_json::from_slice::<ErasureIntent>(&bytes) else {
                continue;
            };
            let obs = tracker.observe(
                site_index,
                name,
                peer_intent.deadline_unix_ms,
                peer_intent.nonce,
                now,
            );
            if obs.state == DeadlineState::Dead {
                continue;
            }
            // Only *proven-live* divergent evidence may refuse outright —
            // an unproven intent could be dead residue; it blocks until
            // the freeze window decides which it is.
            if obs.state == DeadlineState::Live || obs.ratcheted {
                for (relative, our_key) in planned {
                    if let Some(key) = peer_intent.files.get(relative) {
                        if key != our_key {
                            return Err(ErasureSiteError::new(
                                ErasureSiteErrorKind::Divergent,
                                site_name,
                                format!(
                                    "a concurrent spread announced a different generation for {relative} at epoch {} (writer {:?}) before committing; refusing rather than writing shadowed manifests",
                                    epoch, writer
                                ),
                            )
                            .into());
                        }
                    }
                }
            }
            // A live senior intent with no divergent overlap is still an
            // in-flight senior writer — wait for it to resolve.
            if peer_intent.deadline_unix_ms <= now {
                block(ArbBlock::PeerClockBehind(
                    now - peer_intent.deadline_unix_ms,
                ));
            } else {
                block(ArbBlock::SeniorEvidence);
            }
        }
        for other in leases {
            if other.writer == opts.writer
                || other.epoch <= lease.epoch
                || !corroboration.admitted(quorum, other.epoch, Some(&other.writer))
            {
                continue;
            }
            match tracker
                .observe(
                    site_index,
                    &erasure_lease_rel(&other.writer),
                    other.deadline_unix_ms,
                    other.nonce,
                    now,
                )
                .state
            {
                DeadlineState::Dead => {}
                _ => {
                    if other.deadline_unix_ms <= now {
                        block(ArbBlock::PeerClockBehind(now - other.deadline_unix_ms));
                    } else {
                        block(ArbBlock::SeniorEvidence);
                    }
                }
            }
        }
    }
    match blocked {
        Some(block) => Ok(Err(block)),
        None => Ok(Ok(())),
    }
}

/// Bounded arbitration: settle + scan until `passes_needed` consecutive
/// clean passes or a typed refusal. Used once before the first manifest
/// commit (the intent gate) and twice after the last (the confirm).
#[allow(clippy::too_many_arguments)]
fn erasure_arbitrate(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    quorum: usize,
    lease: &mut ErasureLease,
    intent: Option<&mut ErasureIntent>,
    planned: &[(String, serde_json::Value)],
    expect_own_manifests: bool,
    passes_needed: u32,
    tracker: &mut DeadlineTracker,
    floors: &mut [u64],
) -> Result<()> {
    let deadline = erasure_now_unix_ms() + opts.lease_wait_ms.min(120_000);
    // Monotonic backstop, same reasoning as the claim bound: a
    // backwards-running clock can never reach `deadline`, so the wait
    // must also be bounded by elapsed real time. The typed refusal it
    // produces is identical either way.
    let real_deadline =
        Instant::now() + std::time::Duration::from_millis(opts.lease_wait_ms.min(120_000));
    let mut intent = intent;
    let mut clean_passes = 0u32;
    // Definitely-assigned only on the blocked path below; the error
    // mapping at the wait bound consumes it.
    let mut last_block: Option<ArbBlock>;
    loop {
        // Settle before each scan so a racing peer's in-flight commits
        // and claims have a network round-trip to become visible.
        std::thread::sleep(std::time::Duration::from_millis(300));
        // Keep our lease visibly live through arbitration — a scan pass
        // or a wait can outlast a TTL on slow transports, and a real
        // lapse forfeits (peers could have claimed seniority in the
        // gap). Extending before each pass is the safe direction.
        extend_coordination(sites, opts, lease, intent.as_deref_mut())?;
        match erasure_seniority_scan(
            sites,
            opts,
            quorum,
            lease,
            intent.as_deref(),
            planned,
            expect_own_manifests,
            tracker,
            floors,
        )? {
            Ok(()) => {
                clean_passes += 1;
                // Between consecutive clean passes: the last place a
                // crash can interrupt arbitration with all manifests
                // already committed. Only the post-commit confirm runs
                // multiple passes, so the gate never reaches this point.
                if passes_needed > 1 && clean_passes == 1 {
                    erasure_fault("confirm-mid");
                }
                if clean_passes >= passes_needed {
                    return Ok(());
                }
                continue;
            }
            Err(block) => last_block = Some(block),
        }
        if erasure_now_unix_ms() >= deadline || Instant::now() >= real_deadline {
            return Err(match last_block {
                Some(ArbBlock::OwnEvidenceHidden(site)) => ErasureSiteError::new(
                    ErasureSiteErrorKind::Visibility,
                    &site,
                    "site scan never showed evidence this writer durably committed; refusing to proceed on a scan path that hides fresh writes",
                )
                .into(),
                Some(ArbBlock::PeerClockBehind(skew_ms)) => ErasureSiteError::new(
                    ErasureSiteErrorKind::ClockSkew,
                    "(site set)",
                    format!(
                        "senior coordination evidence is ~{skew_ms}ms past its deadline yet still renewing — a peer's clock trails this host's by roughly that much; refusing rather than judging liveness across the skew"
                    ),
                )
                .into(),
                _ => ErasureSiteError::new(
                    ErasureSiteErrorKind::Fenced,
                    "(site set)",
                    format!(
                        "a higher-epoch writer lease superseded this spread at epoch {}; its commits may be shadowed — refusing to report a false success",
                        lease.epoch
                    ),
                )
                .into(),
            });
        }
    }
}

/// Post-commit arbitration: before a spread reports success, re-scan
/// every site with exactly the deterministic winner rule gather uses.
/// A divergent manifest for any file this spread touched, at a greater
/// (epoch, writer) than ours, means our committed generation is the one
/// gather would shadow — report a typed refusal naming that winner
/// rather than a misleading success. Two consecutive clean passes are
/// required so a peer's commit trailing exactly one scan pass is still
/// observed.
#[allow(clippy::too_many_arguments)]
fn erasure_confirm_commit(
    sites: &[ErasureSite],
    opts: &ErasureSpreadOptions,
    quorum: usize,
    lease: &mut ErasureLease,
    intent: Option<&mut ErasureIntent>,
    planned: &[(String, serde_json::Value)],
    tracker: &mut DeadlineTracker,
    floors: &mut [u64],
) -> Result<()> {
    erasure_fault("confirm-pre");
    erasure_arbitrate(
        sites, opts, quorum, lease, intent, planned, true, 2, tracker, floors,
    )
}

fn erasure_spread_opts(
    input: &Path,
    sites: &[ErasureSite],
    data: usize,
    parity: usize,
    opts: &ErasureSpreadOptions,
) -> Result<serde_json::Value> {
    if data == 0 {
        return Err(anyhow!("--data must be at least 1"));
    }
    let total = data + parity;
    if sites.len() < total {
        return Err(ErasureSiteError::new(
            ErasureSiteErrorKind::InsufficientSites,
            "(site set)",
            format!(
                "{} sites configured but {total} shards must be placed (data {data} + parity {parity})",
                sites.len()
            ),
        )
        .into());
    }
    let sites = &sites[..total];
    validate_erasure_writer(&opts.writer)?;
    // Writer coordination: claim the site-set lease before touching any
    // object. Manifest commits are epoch-namespaced, so even a writer
    // whose fencing token went stale cannot overwrite a winner's commit —
    // its late manifest lands at a losing name (gather reads the highest
    // epoch only). The lease serializes the normal case; the naming
    // fences the residual race.
    // The deadline tracker judges peer liveness by observed ratcheting
    // (immune to clock offset); the per-site floor detects scans that
    // regress below persistent evidence already shown. Both live for the
    // whole spread — their observations accumulate across every phase.
    let mut tracker = DeadlineTracker::new(opts.lease_ttl_ms);
    let mut floors = vec![0u64; sites.len()];
    let mut lease = claim_lease_set(sites, opts, data, &mut tracker, &mut floors)?;
    let result = erasure_spread_inner(
        input,
        sites,
        data,
        parity,
        opts,
        &mut lease,
        &mut tracker,
        &mut floors,
    );
    // Release on every exit — success, refusal, or error: a cleanly
    // exiting process must not leave a live lease or intent behind for
    // its TTL.
    release_coordination(sites, opts, lease.epoch, lease.nonce);
    result
}

#[allow(clippy::too_many_arguments)]
fn erasure_spread_inner(
    input: &Path,
    sites: &[ErasureSite],
    data: usize,
    parity: usize,
    opts: &ErasureSpreadOptions,
    lease: &mut ErasureLease,
    tracker: &mut DeadlineTracker,
    floors: &mut [u64],
) -> Result<serde_json::Value> {
    let mut next_renew_ms = erasure_now_unix_ms() + opts.lease_ttl_ms / 3;
    // Per-site manifest listing, fetched once while the lease makes it
    // authoritative for the spread. Epoch-named entries carry their
    // pre-parsed manifest; legacy entries are read lazily below.
    let mut site_manifests: Vec<Vec<SiteManifestEntry>> = Vec::new();
    for site in sites {
        site_manifests.push(
            list_site_manifests(site)
                .with_context(|| format!("listing manifests on {}", site.describe()))?,
        );
    }
    // The manifest listing itself can cost a round trip per site —
    // renew before phase work begins so a slow transport cannot eat the
    // TTL in silence.
    if erasure_now_unix_ms() >= next_renew_ms {
        renew_lease_set(sites, opts, lease, tracker)
            .with_context(|| "renewing erasure writer lease")?;
        next_renew_ms = erasure_now_unix_ms() + opts.lease_ttl_ms / 3;
    }
    let mut files = Vec::new();
    collect_tree_files(input, input, &mut files)?;
    files.sort();
    // Phase 1 — preflight: encode every file and probe every site's
    // committed manifests for this path. A committed manifest is the
    // spread's record that the file is fully placed on that site:
    // semantically identical (any epoch/writer) is adopted as a no-op;
    // different is a divergent spread. Because the refusal happens
    // before a single object is written, a refused spread leaves zero
    // residue — no orphan shards, no partial manifest generation.
    struct Planned {
        relative: String,
        manifest: ErasureManifest,
        manifest_bytes: Vec<u8>,
        adopted: Vec<bool>,
    }
    let mut planned: Vec<Planned> = Vec::new();
    let mut bytes = 0u64;
    for (relative, path) in &files {
        validate_erasure_relative(relative)
            .map_err(|detail| anyhow!("input tree produced {detail}"))?;
        let file = fs::File::open(path).with_context(|| format!("reading {}", path.display()))?;
        let file_bytes = read_bounded(file, MAX_ERASURE_INPUT_BYTES)?;
        bytes += file_bytes.len() as u64;
        let coded = agentfs::erasure_encode(&file_bytes, data, parity)?;
        let manifest = ErasureManifest {
            version: 1,
            data,
            parity,
            original_len: coded.original_len,
            blake3: blake3::hash(&file_bytes).to_hex().to_string(),
            shard_len: coded.shards.first().map(Vec::len).unwrap_or(0),
            shard_digests: coded
                .shards
                .iter()
                .map(|shard| blake3::hash(shard).to_hex().to_string())
                .collect(),
            path: Some(relative.clone()),
            writer: Some(opts.writer.clone()),
            epoch: Some(lease.epoch),
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        let manifest_key = erasure_manifest_key(&manifest);
        let mut adopted = vec![false; sites.len()];
        for (index, site) in sites.iter().enumerate() {
            let site_name = site.describe();
            // Only the top-ordered manifest for this path carries a
            // divergence verdict — entries below it are residue gather
            // already shadows and ignores, whatever they contain.
            let mut top: Option<(u64, Option<String>, serde_json::Value)> = None;
            for entry in site_manifests[index]
                .iter()
                .filter(|entry| entry.relative == *relative)
            {
                let existing = match &entry.manifest {
                    Some(existing) => Some(existing.clone()),
                    None => site
                        .read_object_bounded(
                            &format!("manifest/{}", entry.name),
                            MAX_COORD_OBJECT_BYTES,
                        )
                        .with_context(|| format!("probing {site_name}"))?
                        .and_then(|bytes| serde_json::from_slice::<ErasureManifest>(&bytes).ok()),
                };
                let Some(existing) = existing else {
                    continue;
                };
                let key = erasure_manifest_key(&existing);
                let better = top.as_ref().is_none_or(|(epoch, writer, _)| {
                    entry.epoch > *epoch
                        || (entry.epoch == *epoch && entry.writer.as_deref() > writer.as_deref())
                });
                if better {
                    top = Some((entry.epoch, entry.writer.clone(), key));
                }
            }
            if let Some((top_epoch, top_writer, top_key)) = top {
                if top_key == manifest_key {
                    adopted[index] = true;
                } else {
                    // Same-or-senior generation with different content
                    // must not be disturbed. A *junior* top manifest is
                    // shadowable only when its generation provably died
                    // incomplete — residual coordination evidence for
                    // (epoch, writer) still on the site (a clean release
                    // removes both). A lone junior manifest is a sealed
                    // generation: the writer confirmed and exited, and
                    // erasure paths are write-once — refuse rather than
                    // overwrite it.
                    let divergent = top_epoch >= lease.epoch || {
                        let sealed = match top_writer.as_deref() {
                            None => true,
                            Some(junior) => {
                                let intent_rel = erasure_intent_rel(top_epoch, junior);
                                let intent_left = site
                                    .list_intent_names()
                                    .map(|names| names.contains(&intent_rel))
                                    .unwrap_or(false);
                                let lease_rel = erasure_lease_rel(junior);
                                let lease_left = site
                                    .list_lease_names()
                                    .map(|names| names.contains(&lease_rel))
                                    .unwrap_or(false)
                                    && site
                                        .read_object_bounded(&lease_rel, MAX_COORD_OBJECT_BYTES)
                                        .ok()
                                        .flatten()
                                        .and_then(|bytes| {
                                            serde_json::from_slice::<ErasureLease>(&bytes).ok()
                                        })
                                        .map(|seen| seen.epoch == top_epoch)
                                        .unwrap_or(false);
                                !(intent_left || lease_left)
                            }
                        };
                        sealed
                    };
                    if divergent {
                        let holder = match top_writer.as_deref() {
                            Some(writer) => {
                                format!(" (placed by writer {writer} at epoch {top_epoch})")
                            }
                            None => format!(" (epoch {top_epoch})"),
                        };
                        return Err(ErasureSiteError::new(
                            ErasureSiteErrorKind::Divergent,
                            &site_name,
                            format!(
                                "manifest for {relative} already exists with different contents{holder}; refusing to overwrite another spread"
                            ),
                        )
                        .into());
                    }
                }
            }
        }
        planned.push(Planned {
            relative: relative.clone(),
            manifest,
            manifest_bytes,
            adopted,
        });
        if erasure_now_unix_ms() >= next_renew_ms {
            renew_lease_set(sites, opts, lease, tracker)
                .with_context(|| "renewing erasure writer lease")?;
            next_renew_ms = erasure_now_unix_ms() + opts.lease_ttl_ms / 3;
        }
    }
    let planned_keys: Vec<(String, serde_json::Value)> = planned
        .iter()
        .map(|plan| (plan.relative.clone(), erasure_manifest_key(&plan.manifest)))
        .collect();
    // Phase 1.5 — announce: publish the intended generation on every
    // site before committing anything, then settle + rescan. A senior
    // divergent intent or manifest found here refuses the spread before
    // a single shard or manifest is written — no shadowed generation is
    // left behind for cleanup. The intent is epoch+writer namespaced and
    // carries every planned manifest key, so it is itself proof of what
    // this writer intended even if it dies before committing.
    erasure_fault("pre-intent");
    let mut intent = ErasureIntent {
        writer: opts.writer.clone(),
        epoch: lease.epoch,
        deadline_unix_ms: lease.deadline_unix_ms,
        nonce: lease.nonce,
        files: planned_keys.iter().cloned().collect(),
    };
    for site in sites {
        site.write_object_atomic(
            &opts.writer,
            &erasure_intent_rel(lease.epoch, &opts.writer),
            &serde_json::to_vec(&intent)?,
        )
        .with_context(|| format!("announcing intent on {}", site.describe()))?;
        // Fault point inside the loop: a kill here leaves intents
        // stranded on a strict subset of sites.
        erasure_fault("intent-publish");
    }
    erasure_fault("intent-settle");
    // Refresh before arbitration: claim's post-work plus the manifest
    // listing, preflight, and intent publish are one unbroken phase —
    // on a slow transport it can approach the TTL, and the gate must
    // not inherit a nearly-expired deadline.
    renew_coordination(sites, opts, lease, Some(&mut intent), tracker)
        .with_context(|| "renewing erasure writer lease")?;
    next_renew_ms = erasure_now_unix_ms() + opts.lease_ttl_ms / 3;
    erasure_arbitrate(
        sites,
        opts,
        data,
        lease,
        Some(&mut intent),
        &planned_keys,
        false,
        1,
        tracker,
        floors,
    )
    .with_context(|| "pre-commit arbitration")?;
    erasure_fault("pre-commit");
    // Phase 2 — commit: each file's shard then its epoch+writer-named
    // manifest on every site. The encode is recomputed here so the
    // shard bytes never have to be held in memory across the preflight.
    let mut uploaded = 0u64;
    let mut skipped = 0u64;
    for (file_index, plan) in planned.iter().enumerate() {
        let (_, path) = &files[file_index];
        let file = fs::File::open(path).with_context(|| format!("reading {}", path.display()))?;
        let file_bytes = read_bounded(file, MAX_ERASURE_INPUT_BYTES)?;
        let coded = agentfs::erasure_encode(&file_bytes, data, parity)?;
        let manifest_rel = erasure_site_manifest_rel(&plan.relative, lease.epoch, &opts.writer);
        for (index, site) in sites.iter().enumerate() {
            let site_name = site.describe();
            if plan.adopted[index] {
                skipped += 1;
                continue;
            }
            // Renew per site, not per file: on a slow transport a single
            // file's commit can outlast the TTL between file-level
            // checkpoints.
            if erasure_now_unix_ms() >= next_renew_ms {
                renew_coordination(sites, opts, lease, Some(&mut intent), tracker)
                    .with_context(|| "renewing erasure writer lease")?;
                next_renew_ms = erasure_now_unix_ms() + opts.lease_ttl_ms / 3;
            }
            let shard_rel =
                erasure_site_shard_rel(&plan.relative, index, &plan.manifest.shard_digests[index]);
            let intact = site
                .object_size(&shard_rel)
                .with_context(|| format!("probing {site_name}"))?
                == Some(plan.manifest.shard_len as u64);
            if intact {
                skipped += 1;
            } else {
                site.write_object_atomic(&opts.writer, &shard_rel, &coded.shards[index])
                    .with_context(|| format!("uploading to {site_name}"))?;
                uploaded += 1;
            }
            erasure_fault("post-rename");
            site.write_object_atomic(&opts.writer, &manifest_rel, &plan.manifest_bytes)
                .with_context(|| format!("committing manifest on {site_name}"))?;
            site_manifests[index].push(SiteManifestEntry {
                relative: plan.relative.clone(),
                epoch: lease.epoch,
                writer: Some(opts.writer.clone()),
                name: manifest_rel
                    .strip_prefix("manifest/")
                    .unwrap_or(&manifest_rel)
                    .to_string(),
                manifest: Some(plan.manifest.clone()),
            });
            erasure_fault("post-manifest");
        }
    }
    // Site index markers let `erasure-gather --site` map each site back to
    // its shard index even when given a subset or a different order.
    // Advisory only: shard names self-describe their index and digest,
    // so a later spread over a different set may restamp these markers
    // without affecting reconstruction.
    for (index, site) in sites.iter().enumerate() {
        site.write_object_atomic(
            &opts.writer,
            ".site-index",
            format!(
                "{index}
"
            )
            .as_bytes(),
        )
        .with_context(|| format!("marking site index on {}", site.describe()))?;
    }
    // Refresh before the post-commit phase for the same reason.
    renew_coordination(sites, opts, lease, Some(&mut intent), tracker)
        .with_context(|| "renewing erasure writer lease")?;
    // Post-commit arbitration: prove our generation is the one gather
    // would publish before claiming success — a losing writer gets a
    // typed refusal naming the winner instead of a false Ok.
    erasure_confirm_commit(
        sites,
        opts,
        data,
        lease,
        Some(&mut intent),
        &planned_keys,
        tracker,
        floors,
    )?;
    Ok(serde_json::json!({
        "files": files.len(),
        "bytes": bytes,
        "sites": sites.len(),
        "data": data,
        "parity": parity,
        "epoch": lease.epoch,
        "writer": opts.writer,
        "objects_uploaded": uploaded,
        "objects_already_present": skipped,
    }))
}

/// Every manifest discoverable across the reachable sites, keyed by the
/// file's relative path. An unreachable site is a lost site, not a fatal
/// error: surviving sites still describe the tree.
/// (epoch, writer, position in `sites`, listing entry) per discovered
/// manifest.
type GatherManifestEntry = (u64, Option<String>, usize, SiteManifestEntry);

fn gather_manifest_names(
    sites: &[Option<(usize, ErasureSite)>],
) -> Result<BTreeMap<String, Vec<GatherManifestEntry>>> {
    let mut found: BTreeMap<String, Vec<GatherManifestEntry>> = BTreeMap::new();
    for (position, slot) in sites.iter().enumerate() {
        let Some((index, site)) = slot else {
            continue;
        };
        match list_site_manifests(site) {
            Ok(entries) => {
                for entry in entries {
                    found.entry(entry.relative.clone()).or_default().push((
                        entry.epoch,
                        entry.writer.clone(),
                        position,
                        entry,
                    ));
                }
            }
            Err(error) => {
                eprintln!(
                    "agentfs: WARNING: erasure site {} (shard index {index}) unreachable, treated as lost: {error:#}",
                    site.describe()
                );
            }
        }
    }
    Ok(found)
}

/// Reconstruct every manifest entry across the reachable sites into
/// `output`, verifying each fetched shard against the manifest's
/// per-shard digest (a corrupt or truncated remote shard counts as a lost
/// site and falls back to surviving shards) and the reconstructed file
/// against the manifest's file digest before atomically publishing it.
/// `sites` maps shard index → site; `None` marks an index with no
/// reachable site.
/// Inspect a site set for removable residue and, with `apply`, delete
/// it — provable safety only. A shadowed generation (a manifest at a
/// losing (epoch, writer) for a file whose winner exists) is removable
/// only when the winning manifest content is committed on at least
/// `data` sites — deleting juniors while the winner is under-replicated
/// could strand the file entirely, so those generations are kept and
/// reported instead. Orphaned shard objects (no manifest anywhere
/// references them) and expired coordination objects are removable too.
///
/// Safety proof: with `apply`, if ANY live lease or live intent exists
/// on any site — or any site is unreachable, so a live writer cannot be
/// ruled out — the prune refuses outright: an in-flight writer may
/// still need shadowed-looking state its scans have not caught up to.
/// One coordination + manifest scan for prune: live evidence (deadline
/// ahead of our clock), unproven evidence (deadline past but not yet
/// watched long enough to prove frozen — under the ratchet rule it could
/// still be a live skewed writer), proven-dead objects, unreachable
/// sites, and the per-file manifest groups.
#[allow(clippy::type_complexity)]
fn erasure_prune_scan(
    sites: &[ErasureSite],
    tracker: &mut DeadlineTracker,
) -> Result<(
    Vec<serde_json::Value>,
    Vec<serde_json::Value>,
    Vec<String>,
    u64,
    BTreeMap<String, Vec<(usize, SiteManifestEntry)>>,
)> {
    let now = erasure_now_unix_ms();
    let mut live: Vec<serde_json::Value> = Vec::new();
    let mut unproven: Vec<serde_json::Value> = Vec::new();
    let mut unreachable: Vec<String> = Vec::new();
    let mut expired_coord = 0u64;
    let mut by_rel: BTreeMap<String, Vec<(usize, SiteManifestEntry)>> = BTreeMap::new();
    for (index, site) in sites.iter().enumerate() {
        let site_name = site.describe();
        let entries = match list_site_manifests(site) {
            Ok(entries) => entries,
            Err(_) => {
                unreachable.push(site_name.clone());
                continue;
            }
        };
        for lease in list_site_leases(site).unwrap_or_default() {
            let record = serde_json::json!({
                "site": site_name, "kind": "lease",
                "writer": lease.writer, "epoch": lease.epoch,
                "deadline_unix_ms": lease.deadline_unix_ms,
            });
            match tracker
                .observe(
                    index,
                    &erasure_lease_rel(&lease.writer),
                    lease.deadline_unix_ms,
                    lease.nonce,
                    now,
                )
                .state
            {
                DeadlineState::Live => live.push(record),
                DeadlineState::Pending => {
                    unproven.push(record);
                    expired_coord += 1;
                }
                DeadlineState::Dead => expired_coord += 1,
            }
        }
        for name in site.list_intent_names().unwrap_or_default() {
            if let Ok(Some(bytes)) = site.read_object_bounded(&name, MAX_COORD_OBJECT_BYTES) {
                if let Ok(intent) = serde_json::from_slice::<ErasureIntent>(&bytes) {
                    let record = serde_json::json!({
                        "site": site_name, "kind": "intent",
                        "writer": intent.writer, "epoch": intent.epoch,
                        "deadline_unix_ms": intent.deadline_unix_ms,
                    });
                    match tracker
                        .observe(index, &name, intent.deadline_unix_ms, intent.nonce, now)
                        .state
                    {
                        DeadlineState::Live => live.push(record),
                        DeadlineState::Pending => {
                            unproven.push(record);
                            expired_coord += 1;
                        }
                        DeadlineState::Dead => expired_coord += 1,
                    }
                }
            }
        }
        for entry in entries {
            by_rel
                .entry(entry.relative.clone())
                .or_default()
                .push((index, entry));
        }
    }
    Ok((live, unproven, unreachable, expired_coord, by_rel))
}

fn erasure_prune_sites(
    sites: &[ErasureSite],
    apply: bool,
    freeze_ms: u64,
) -> Result<serde_json::Value> {
    // One physical site must not occupy multiple positions: spec
    // aliases (`s0`, `./s0`, `s0/../s0`, symlinks, port-forwarded
    // remotes) would otherwise inflate replication counts and let a
    // manifest planted on a single site certify a quorum — including
    // arbitrating the deletion of real generations. The first spec
    // wins; later aliases are dropped before any scanning or counting.
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let deduped: Vec<ErasureSite> = sites
        .iter()
        .filter(|site| seen.insert(site.dedup_identity()))
        .cloned()
        .collect();
    let sites = &deduped[..];
    // A coordination object only *looks* dead when its deadline is past:
    // under clock skew a live writer's deadline can sit in our past while
    // it keeps ratcheting. `--apply` therefore refuses on any live
    // evidence outright, and any expired-but-unproven evidence triggers a
    // freeze-window observation before the final decision below.
    let mut tracker = DeadlineTracker::new(freeze_ms);
    let (live, unproven, unreachable, expired_coord, by_rel) =
        erasure_prune_scan(sites, &mut tracker)?;
    if apply && (!live.is_empty() || !unreachable.is_empty()) {
        return Err(ErasureSiteError::new(
            ErasureSiteErrorKind::Fenced,
            "(site set)",
            format!(
                "refusing to prune: {} live coordination object(s) and {} unreachable site(s) mean an in-flight writer may still need this state",
                live.len(),
                unreachable.len()
            ),
        )
        .into());
    }
    let mut unproven = unproven;
    if apply && !unproven.is_empty() {
        // Prove the expired evidence is frozen: observe a full freeze
        // window, rescan, and refuse if anything ratcheted (a live
        // skewed writer) or new coordination appeared.
        std::thread::sleep(std::time::Duration::from_millis(freeze_ms));
        let (live2, unproven2, unreachable2, _, _) = erasure_prune_scan(sites, &mut tracker)?;
        if !live2.is_empty() || !unproven2.is_empty() || !unreachable2.is_empty() {
            return Err(ErasureSiteError::new(
                ErasureSiteErrorKind::ClockSkew,
                "(site set)",
                format!(
                    "refusing to prune: {} coordination object(s) are expired yet still ratcheting or unverifiable — a live writer with a skewed clock may still need this state",
                    live2.len() + unproven2.len() + unreachable2.len()
                ),
            )
            .into());
        }
        unproven = Vec::new();
    }
    // Per-file manifest groups across all sites.
    let mut by_rel = by_rel;
    // Legacy manifests load lazily — resolve them before deciding
    // anything: they are kept unless they parse as part of a proven
    // shadowed generation.
    for (index, site) in sites.iter().enumerate() {
        if unreachable.contains(&site.describe()) {
            continue;
        }
        for group in by_rel.values_mut() {
            for (site_index, entry) in group.iter_mut() {
                if *site_index != index || entry.manifest.is_some() {
                    continue;
                }
                if let Ok(Some(bytes)) = site.read_object_bounded(
                    &format!("manifest/{}", entry.name),
                    MAX_COORD_OBJECT_BYTES,
                ) {
                    if let Ok(parsed) = serde_json::from_slice::<ErasureManifest>(&bytes) {
                        entry.manifest = Some(parsed);
                    }
                }
            }
        }
    }
    // Shadowed generations: per file, every manifest that is not the
    // winning (epoch, writer) pair — but only removable when the winner
    // is reconstructable without them.
    let mut shadowed: Vec<serde_json::Value> = Vec::new();
    let mut kept_shadowed: Vec<serde_json::Value> = Vec::new();
    for (relative, group) in &by_rel {
        // The winning manifest must be arithmetic-valid, not merely the
        // most senior: a forged manifest whose shard counts can never
        // decode must not arbitrate the deletion of real generations —
        // it is debris, classified shadowed and removed below.
        let Some((winner_epoch, winner_writer)) = group
            .iter()
            .filter(|(_, e)| {
                e.manifest
                    .as_ref()
                    .map(|m| erasure_layout_total(m).is_some())
                    .unwrap_or(true)
            })
            .map(|(_, e)| (e.epoch, e.writer.clone()))
            .max_by(|a, b| (a.0, a.1.as_deref()).cmp(&(b.0, b.1.as_deref())))
        else {
            continue;
        };
        // Gather's rule: the winning manifest *content* replicated on
        // enough distinct sites — but the required replication is never
        // the winner's self-declared `data` alone. It is the strongest
        // replicated claim present: every manifest's own `data` capped
        // by its content's actual site count, so a lone forged
        // low-`data` object cannot certify itself and order real
        // sealed manifests to their deletion.
        let mut key_sites: BTreeMap<String, std::collections::BTreeSet<usize>> = BTreeMap::new();
        for (index, e) in group {
            if let Some(manifest) = &e.manifest {
                key_sites
                    .entry(erasure_manifest_key(manifest).to_string())
                    .or_default()
                    .insert(*index);
            }
        }
        let floor = group
            .iter()
            .filter_map(|(_, e)| e.manifest.as_ref())
            .filter(|m| erasure_layout_total(m).is_some())
            .map(|m| {
                m.data
                    .min(key_sites[&erasure_manifest_key(m).to_string()].len())
            })
            .max()
            .unwrap_or(0);
        // Reconstructability must be measured against what survives the
        // deletion AND against what gather can elect: only manifests of
        // the winning (epoch, writer) name are kept, so a content key's
        // post-deletion replication is its count among that name's own
        // entries. Same-key evidence from shadowed generations cannot
        // justify its own removal — after a rotated respread the
        // winner's own manifests may live on newcomers only, and
        // deleting the older same-key copies would drop the surviving
        // manifest quorum below `data_needed` and orphan the file.
        // Within one name the bodies can still disagree — three copies
        // can be 1+2 divergent keys — so replication is counted per
        // content key exactly like gather's election, never per name:
        // name-presence counting would certify a deletion gather could
        // never serve.
        let mut winner_key_sites: BTreeMap<String, std::collections::BTreeSet<usize>> =
            BTreeMap::new();
        for (index, e) in group.iter() {
            if e.epoch == winner_epoch && e.writer == winner_writer {
                if let Some(manifest) = &e.manifest {
                    winner_key_sites
                        .entry(erasure_manifest_key(manifest).to_string())
                        .or_default()
                        .insert(*index);
                }
            }
        }
        let winner_replication = winner_key_sites
            .values()
            .map(|sites| sites.len())
            .max()
            .unwrap_or(0);
        let reconstructable = group
            .iter()
            .filter(|(_, e)| e.epoch == winner_epoch && e.writer == winner_writer)
            .filter_map(|(_, e)| e.manifest.as_ref())
            .filter(|m| erasure_layout_total(m).is_some())
            .any(|m| {
                let key_rep = winner_key_sites[&erasure_manifest_key(m).to_string()].len();
                key_rep >= m.data.max(floor)
            });
        for (index, entry) in group {
            if entry.epoch == winner_epoch && entry.writer == winner_writer {
                continue;
            }
            if entry.manifest.is_none() {
                // Epoch-0 (legacy) manifest that could not be parsed —
                // keep it; it might be the only copy of old data.
                kept_shadowed.push(serde_json::json!({
                    "rel": relative, "site": index, "name": entry.name,
                    "reason": "unparseable manifest kept",
                }));
                continue;
            }
            let record = serde_json::json!({
                "rel": relative, "site": index, "name": entry.name,
                "epoch": entry.epoch, "writer": entry.writer,
            });
            if reconstructable {
                shadowed.push(record);
            } else {
                kept_shadowed.push(serde_json::json!({
                    "rel": relative, "site": index, "name": entry.name,
                    "epoch": entry.epoch, "writer": entry.writer,
                    "reason": format!(
                        "no content key under the winning name reaches its required \
                         replication (strongest key on {winner_replication} site(s), \
                         floor {floor})"
                    ),
                }));
            }
        }
    }
    // Orphaned shards: under data/ but referenced by no surviving
    // manifest on any site. The keep set counts winner manifests and
    // kept (unparseable or under-replicated-winner) shadowed manifests;
    // a shard a removable shadowed generation shares by digest with a
    // keeper stays.
    let mut keep_shards: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let removable_names: std::collections::BTreeSet<String> = shadowed
        .iter()
        .filter_map(|record| record["name"].as_str().map(str::to_string))
        .collect();
    for group in by_rel.values() {
        for (_, entry) in group {
            if removable_names.contains(&entry.name) {
                continue;
            }
            if let Some(manifest) = &entry.manifest {
                for (i, digest) in manifest.shard_digests.iter().enumerate() {
                    keep_shards.insert(erasure_named_shard_file(i, digest));
                }
            }
        }
    }
    let mut orphan_shards: Vec<serde_json::Value> = Vec::new();
    for (index, site) in sites.iter().enumerate() {
        if unreachable.contains(&site.describe()) {
            continue;
        }
        for name in site.list_objects("data").unwrap_or_default() {
            let file = name.rsplit('/').next().unwrap_or(&name);
            if !file.starts_with("shard-") || keep_shards.contains(file) {
                continue;
            }
            orphan_shards.push(serde_json::json!({
                "site": index, "name": format!("data/{name}"),
            }));
        }
    }
    let safe = live.is_empty() && unreachable.is_empty() && unproven.is_empty();
    let mut removed = 0u64;
    if apply {
        for (removed_i, record) in shadowed.iter().enumerate() {
            if removed_i == 1 {
                // Deterministic kill-mid-prune: exactly one shadowed
                // manifest deleted, rest pending — the state a power
                // cut leaves inside a prune.
                erasure_fault("prune-mid");
            }
            let index = record["site"].as_u64().unwrap() as usize;
            let _ = sites[index]
                .remove_object(&format!("manifest/{}", record["name"].as_str().unwrap()));
            removed += 1;
        }
        for record in &orphan_shards {
            let index = record["site"].as_u64().unwrap() as usize;
            let _ = sites[index].remove_object(record["name"].as_str().unwrap());
            removed += 1;
        }
    }
    Ok(serde_json::json!({
        "apply": apply,
        "safe_to_prune": safe,
        "live_coordination": live,
        "expired_unproven_coordination": unproven,
        "unreachable_sites": unreachable,
        "expired_coordination_objects": expired_coord,
        "shadowed_manifests": shadowed,
        "kept_shadowed_manifests": kept_shadowed,
        "orphan_shards": orphan_shards,
        "objects_removed": removed,
    }))
}

fn erasure_gather_sites(
    sites: &[Option<(usize, ErasureSite)>],
    output: &Path,
) -> Result<serde_json::Value> {
    // Aliased specs resolving to one physical site must not occupy
    // multiple shard-index slots — one site cannot hold two different
    // shard indices, so every occurrence past the first is a topology
    // lie that inflates replication counts toward a forged quorum.
    // (The CLI dedups before slot assignment in `gather_arg_sites`;
    // this catches aliases reaching the function from any other
    // caller.) The first occurrence keeps its slot; aliases go `None`.
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let deduped: Vec<Option<(usize, ErasureSite)>> = sites
        .iter()
        .map(|slot| match slot {
            Some((index, site)) if seen.insert(site.dedup_identity()) => {
                Some((*index, site.clone()))
            }
            _ => None,
        })
        .collect();
    let sites = &deduped[..];
    let manifests = gather_manifest_names(sites)?;
    if manifests.is_empty() {
        return Err(anyhow!("no erasure manifests found on any reachable site"));
    }
    fs::create_dir_all(output)?;
    let mut files = 0usize;
    let mut files_incomplete = 0usize;
    let mut files_blocked: Vec<String> = Vec::new();
    let mut bytes = 0u64;
    for (relative, locations) in &manifests {
        validate_erasure_relative(relative)
            .map_err(|detail| anyhow!("manifest tree produced {detail}"))?;
        // Fencing resolution: the highest-epoch manifest wins; a stale
        // writer's late commit under a lower epoch is shadowed, never
        // able to overwrite the winner. Two writers can land in the SAME
        // epoch (both scanned before either lease was visible), so
        // same-epoch manifests carry the writer identity in their names
        // and the deterministic winner is the greatest writer id —
        // mirroring the lease tiebreak.
        // Resolve every entry's manifest once: winner selection, the
        // content-key quorum, and the required-replication floor all
        // work on content, not names. Unparseable or unreadable
        // manifests can never win — they are corrupt evidence, not
        // commit records.
        let mut parsed: Vec<Option<ErasureManifest>> = Vec::with_capacity(locations.len());
        for (_, _, position, entry) in locations {
            let resolved = match &entry.manifest {
                Some(manifest) => Some(manifest.clone()),
                None => sites
                    .get(*position)
                    .and_then(|slot| slot.as_ref())
                    .and_then(|(_, site)| {
                        site.read_object_bounded(
                            &format!("manifest/{}", entry.name),
                            MAX_COORD_OBJECT_BYTES,
                        )
                        .ok()
                        .flatten()
                    })
                    .and_then(|bytes| serde_json::from_slice::<ErasureManifest>(&bytes).ok()),
            };
            parsed.push(resolved);
        }
        // Replication of each manifest *content* in distinct sites —
        // two same-key copies on one site are one site of evidence.
        let mut key_sites: BTreeMap<String, std::collections::BTreeSet<usize>> = BTreeMap::new();
        for ((_, _, position, _), manifest) in locations.iter().zip(parsed.iter()) {
            if let Some(manifest) = manifest {
                key_sites
                    .entry(erasure_manifest_key(manifest).to_string())
                    .or_default()
                    .insert(*position);
            }
        }
        // The publish floor: each manifest's own `data` claim capped by
        // that content's actual replication. A manifest can never
        // self-certify below the strongest replicated claim present —
        // a lone forged `data:1` object can out-epoch a real quorum,
        // but cannot satisfy it. Claims that can never decode
        // (impossible shard counts) raise no bar at all: a forged
        // `data:u64::MAX` manifest replicated widely must not blank a
        // sealed file merely by existing.
        let floor = parsed
            .iter()
            .flatten()
            .filter(|m| erasure_layout_total(m).is_some())
            .map(|m| {
                m.data
                    .min(key_sites[&erasure_manifest_key(m).to_string()].len())
            })
            .max()
            .unwrap_or(0);
        // Candidates by seniority (epoch, writer): the first whose
        // content is replicated on >= max(its own `data`, floor) sites
        // is the committed generation. A forged high-epoch manifest
        // that fails the floor falls through to the real sealed
        // content; a mid-flight sub-quorum writer likewise never
        // displaces the last committed snapshot.
        let mut ordered: Vec<usize> = (0..locations.len()).collect();
        ordered.sort_by(|a, b| {
            (locations[*b].0, locations[*b].1.as_deref())
                .cmp(&(locations[*a].0, locations[*a].1.as_deref()))
        });
        let mut seen_keys = std::collections::BTreeSet::new();
        let mut winner: Option<(u64, &ErasureManifest, usize)> = None;
        for index in ordered {
            let Some(manifest) = &parsed[index] else {
                continue;
            };
            // Arithmetic validity is a candidacy requirement, not a
            // post-winner filter: a manifest whose shard counts can
            // never decode must not shadow the next committed
            // generation merely by out-epoching it.
            let Some(total) = erasure_layout_total(manifest) else {
                eprintln!(
                    "agentfs: WARNING: manifest for {relative} at epoch {} (writer {:?}) declares impossible shard counts data={} parity={}; ignoring it",
                    locations[index].0, manifest.writer, manifest.data, manifest.parity
                );
                continue;
            };
            let key = erasure_manifest_key(manifest).to_string();
            if !seen_keys.insert(key.clone()) {
                continue;
            }
            let replication = key_sites[&key].len();
            let required = manifest.data.max(floor);
            if replication >= required {
                winner = Some((locations[index].0, manifest, total));
                break;
            }
            eprintln!(
                "agentfs: WARNING: manifest for {relative} at epoch {} (writer {:?}) claims quorum on {replication} site(s) with data={} but the strongest replicated claim requires {}; ignoring it",
                locations[index].0, manifest.writer, manifest.data, required
            );
        }
        let Some((winner_epoch, manifest, total)) = winner else {
            eprintln!(
                "agentfs: WARNING: {relative} has no manifest content committed on enough sites (in-flight or orphaned spread); skipping"
            );
            files_incomplete += 1;
            files_blocked.push(relative.clone());
            continue;
        };
        let winner_key = erasure_manifest_key(manifest);
        // Shadowed manifests (lower epoch, or same epoch with a losing
        // writer): inert by construction, but a divergent one is
        // contention residue worth reporting.
        for ((epoch, _, _, _), shadow) in locations.iter().zip(parsed.iter()) {
            if let Some(shadow) = shadow {
                if erasure_manifest_key(shadow) != winner_key {
                    eprintln!(
                        "agentfs: WARNING: divergent manifest for {relative} at epoch {epoch} shadowed by epoch {winner_epoch} (writer {:?}); ignoring it",
                        shadow.writer
                    );
                }
            }
        }
        if manifest.version != 1 {
            // A per-file refusal, not a gather abort: one unreadable or
            // forged winner must not zero output for every other file.
            eprintln!(
                "agentfs: WARNING: unsupported erasure manifest version {} for {relative}; skipping",
                manifest.version
            );
            files_incomplete += 1;
            files_blocked.push(relative.clone());
            continue;
        }
        // Publish rule: a file only counts once its winning manifest is
        // committed on enough sites (the manifest is written after its
        // shard, so a quorum of manifests implies a quorum of shards).
        let winner_sites = key_sites[&winner_key.to_string()].len();
        let required = manifest.data.max(floor);
        if winner_sites < required {
            eprintln!(
                "agentfs: WARNING: {relative} manifest committed on only {winner_sites} of {required} required sites (in-flight or orphaned spread); skipping",
            );
            files_incomplete += 1;
            files_blocked.push(relative.clone());
            continue;
        }
        let verify_shards = manifest.shard_digests.len() == total;
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
        // Shards resolve by their self-describing names —
        // `shard-NNN-<digest>.bin` — verified by length and BLAKE3
        // before use. Site position and `.site-index` markers are only
        // hints for where a shard *should* live: a site-set rotation or
        // a reordered `--site` list must never mis-bind index to
        // location. A digest-verified filename can carry the right
        // shard on any site; a wrong one can only waste a probe.
        for slot in sites.iter().flatten() {
            let (_, site) = slot;
            for name in site
                .list_objects(&format!("data/{relative}"))
                .unwrap_or_default()
            {
                let file = name
                    .trim_start_matches("./")
                    .rsplit('/')
                    .next()
                    .unwrap_or("");
                let Some(rest) = file.strip_prefix("shard-") else {
                    continue;
                };
                let Ok(index) = rest.split(['-', '.']).next().unwrap_or("").parse::<usize>() else {
                    continue;
                };
                if index >= total || shards[index].is_some() {
                    continue;
                }
                let shard_rel = format!("data/{relative}/{file}");
                // Cheap reject before paying for the bytes: a shard
                // whose size already disagrees with the manifest is
                // corrupt — never slurp it into memory.
                match site.object_size(&shard_rel) {
                    Ok(Some(size)) if size != manifest.shard_len as u64 => {
                        eprintln!(
                            "agentfs: WARNING: corrupt shard {index} for {relative} on site {}; treating as lost",
                            site.describe()
                        );
                        continue;
                    }
                    Ok(None) => continue,
                    _ => {}
                }
                match site
                    .read_object_stream(&shard_rel, (manifest.shard_len as u64).saturating_add(1))
                {
                    Ok(Some(bytes)) => {
                        let corrupt = bytes.len() != manifest.shard_len
                            || (verify_shards
                                && blake3::hash(&bytes).to_hex().to_string()
                                    != manifest.shard_digests[index]);
                        if corrupt {
                            eprintln!(
                                "agentfs: WARNING: corrupt shard {index} for {relative} on site {}; treating as lost",
                                site.describe()
                            );
                        } else {
                            shards[index] = Some(bytes);
                        }
                    }
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!(
                            "agentfs: WARNING: shard {index} for {relative} unreadable on site {}; treating as lost: {error:#}",
                            site.describe()
                        );
                    }
                }
            }
            if shards.iter().all(Option::is_some) {
                break;
            }
        }
        let available = shards.iter().filter(|shard| shard.is_some()).count();
        if available < manifest.data {
            eprintln!(
                "agentfs: WARNING: cannot reconstruct {relative}: only {available} of {} required shards survive; skipping",
                manifest.data
            );
            files_incomplete += 1;
            files_blocked.push(relative.clone());
            continue;
        }
        let reconstructed = agentfs::erasure_decode(&shards, manifest.data, manifest.original_len)?;
        let digest = blake3::hash(&reconstructed).to_hex().to_string();
        if digest != manifest.blake3 {
            // A quorum-winning manifest that fails verification is
            // forged evidence: refuse its bytes loudly, but let every
            // other file still publish — one poisoned rel must not
            // zero the whole gather.
            eprintln!(
                "agentfs: WARNING: reconstructed {relative} BLAKE3 {digest} does not match manifest {} — refusing to publish",
                manifest.blake3
            );
            files_incomplete += 1;
            files_blocked.push(relative.clone());
            continue;
        }
        erasure_fault("gather-pre-publish");
        write_file_atomically(&output.join(relative), &reconstructed)?;
        files += 1;
        bytes += manifest.original_len;
    }
    Ok(serde_json::json!({
        "files": files,
        "bytes": bytes,
        "files_incomplete": files_incomplete,
        "files_blocked": files_blocked,
    }))
}

/// Resolve `--site` arguments for gather: each reachable site's
/// `.site-index` marker names its shard index; a site without a marker
/// falls back to its position in the argument list (which is the spread
/// order for the common re-invocation). The marker is only a placement
/// hint — gather binds shards by verified filename, so a stale or
/// colliding marker may reorder the probe vec but must never evict a
/// reachable site, and a garbage value must never grow it without bound.
fn gather_arg_sites(
    specs: &[String],
    ssh_port: Option<u16>,
    identity_file: Option<&Path>,
) -> Result<Vec<Option<(usize, ErasureSite)>>> {
    // Legitimate indices are shard positions, always < 255. Anything
    // beyond that bound is a corrupt or forged marker, not a real
    // spread — fall back to argument position.
    const MAX_MARKER_INDEX: usize = MAX_SHARD_COUNT;
    let mut by_index: Vec<Option<(usize, ErasureSite)>> = Vec::new();
    let mut identities = std::collections::HashSet::new();
    for (position, spec) in specs.iter().enumerate() {
        let site = ErasureSite::parse(spec, ssh_port, identity_file)?;
        let index = match site.read_object_bounded(".site-index", MAX_COORD_OBJECT_BYTES) {
            Ok(Some(bytes)) => String::from_utf8_lossy(&bytes)
                .trim()
                .parse::<usize>()
                .ok()
                .filter(|index| *index < MAX_MARKER_INDEX)
                .unwrap_or(position),
            _ => position,
        };
        while by_index.len() <= index {
            by_index.push(None);
        }
        // The same physical site spelled differently is one site of
        // evidence, not two — dedup on the canonical identity before
        // any slot placement, not the verbatim spec. Aliases that take
        // different paths (distinct markers, or markerless dirs falling
        // back to argument position) still resolve to one site.
        // Identities are computed once per spec and cached: for remote
        // sites each computation is an ssh round-trip.
        let identity = site.dedup_identity();
        if !identities.insert(identity) {
            continue;
        }
        if by_index[index].is_none() {
            by_index[index] = Some((index, site));
            continue;
        }
        // Collision between different sites: the newcomer stays in the
        // set — a rotated spread rewrites markers on shared sites, so
        // index collisions are normal.
        let slot = by_index
            .iter()
            .position(Option::is_none)
            .unwrap_or(by_index.len());
        if slot == by_index.len() {
            by_index.push(None);
        }
        by_index[slot] = Some((index, site));
    }
    Ok(by_index)
}

fn parse_attrs(attrs: &[String]) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for attr in attrs {
        let (key, value) = attr
            .split_once('=')
            .ok_or_else(|| anyhow!("attribute `{attr}` must be key=value"))?;
        if key.is_empty() {
            return Err(anyhow!("attribute key cannot be empty"));
        }
        out.insert(key.to_string(), value.to_string());
    }
    Ok(out)
}

fn parse_provenance(values: &[String]) -> Result<Vec<Provenance>> {
    values
        .iter()
        .map(|value| {
            let (kind, reference) = value
                .split_once('=')
                .ok_or_else(|| anyhow!("provenance `{value}` must be kind=reference"))?;
            Ok(Provenance {
                kind: kind.to_string(),
                reference: reference.to_string(),
            })
        })
        .collect()
}

fn parse_tag(tag: Option<String>) -> Result<(Option<String>, Option<String>)> {
    match tag {
        None => Ok((None, None)),
        Some(tag) => {
            if let Some((key, value)) = tag.split_once('=') {
                Ok((Some(key.to_string()), Some(value.to_string())))
            } else {
                Ok((Some(tag), None))
            }
        }
    }
}

/// POSIX projection attribute names, mirroring `fuse.rs`: a symlink object
/// stores its target as content with `agentfs.posix.type=symlink`.
const POSIX_TYPE_ATTR: &str = "agentfs.posix.type";
const POSIX_MODE_ATTR: &str = "agentfs.posix.mode";
const MAX_SYMLINK_TARGET_BYTES: u64 = 4096;

fn collect_host_files(
    root: &Path,
    files: &mut Vec<PathBuf>,
    links: &mut Vec<PathBuf>,
    skipped: &mut usize,
) -> Result<()> {
    for entry in fs::read_dir(root).with_context(|| format!("reading {}", root.display()))? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        if file_type.is_dir() {
            collect_host_files(&path, files, links, skipped)?;
        } else if file_type.is_file() {
            files.push(path);
        } else if file_type.is_symlink() {
            // Never followed: stored as a symlink object below, so import
            // cannot leak host files outside the source tree via links.
            links.push(path);
        } else {
            *skipped += 1;
        }
    }
    Ok(())
}

fn join_virtual(prefix: &str, relative: &str) -> String {
    let prefix = prefix.trim_matches('/');
    let relative = relative.trim_matches('/');
    if prefix.is_empty() {
        relative.to_string()
    } else if relative.is_empty() {
        prefix.to_string()
    } else {
        format!("{prefix}/{relative}")
    }
}

struct VolumeAccess<'a> {
    at: Option<u64>,
    options: &'a VolumeOpenOptions,
}

fn import_command(
    volume_path: &Path,
    source: &Path,
    prefix: &str,
    worldline: &str,
    batch_size: usize,
    relaxed: bool,
    access: VolumeAccess<'_>,
) -> Result<()> {
    if batch_size == 0 {
        return Err(anyhow!("--batch must be greater than zero"));
    }
    // Readers for the whole batch are open simultaneously; cap the
    // effective batch well under typical per-process fd limits.
    let batch_size = batch_size.min(256);
    let volume = open_volume(volume_path, access.at, access.options)?;
    let mut files = Vec::new();
    let mut links = Vec::new();
    let mut skipped = 0usize;
    collect_host_files(source, &mut files, &mut links, &mut skipped)?;
    files.sort();
    links.sort();
    if files.is_empty() && links.is_empty() {
        println!("no files found");
        return Ok(());
    }

    let mut imported = 0usize;
    let mut bytes = 0u64;
    for chunk in files.chunks(batch_size) {
        let mut readers = Vec::with_capacity(chunk.len());
        let mut paths = Vec::with_capacity(chunk.len());
        for host_path in chunk {
            let reader = fs::File::open(host_path)
                .with_context(|| format!("opening {}", host_path.display()))?;
            bytes += reader.metadata()?.len();
            readers.push(reader);
            let relative = host_path
                .strip_prefix(source)
                .with_context(|| format!("stripping {}", source.display()))?;
            let relative = relative.to_string_lossy().replace('\\', "/");
            paths.push((join_virtual(prefix, &relative), host_path.clone()));
        }
        let mut batch = Vec::with_capacity(readers.len());
        for ((virtual_path, host_path), reader) in paths.iter().zip(readers.iter_mut()) {
            let mut write = StreamingWrite::new(virtual_path, reader);
            write.attrs.insert(
                "source.host_path".to_string(),
                host_path.to_string_lossy().into_owned(),
            );
            batch.push(write);
        }
        volume.commit_streaming_batch_with_options(
            worldline,
            batch,
            Vec::new(),
            write_options(relaxed),
        )?;
        imported += chunk.len();
    }

    let mut imported_links = 0usize;
    for chunk in links.chunks(batch_size) {
        let mut writes = Vec::with_capacity(chunk.len());
        for host_path in chunk {
            let target = fs::read_link(host_path)
                .with_context(|| format!("reading link {}", host_path.display()))?;
            let relative = host_path
                .strip_prefix(source)
                .with_context(|| format!("stripping {}", source.display()))?;
            let relative = relative.to_string_lossy().replace('\\', "/");
            let mut write = agentfs::WriteFile::new(
                join_virtual(prefix, &relative),
                target.as_os_str().as_encoded_bytes().to_vec(),
            );
            write
                .attrs
                .insert(POSIX_TYPE_ATTR.to_string(), "symlink".to_string());
            write
                .attrs
                .insert(POSIX_MODE_ATTR.to_string(), "777".to_string());
            write.attrs.insert(
                "source.host_path".to_string(),
                host_path.to_string_lossy().into_owned(),
            );
            writes.push(write);
        }
        volume.put_batch(worldline, writes)?;
        imported_links += chunk.len();
    }

    if imported_links > 0 || skipped > 0 {
        println!(
            "imported {imported} files, {bytes} bytes, {imported_links} symlinks, {skipped} skipped non-regular"
        );
    } else {
        println!("imported {imported} files, {bytes} bytes");
    }
    Ok(())
}

fn export_command(
    volume_path: &Path,
    output: &Path,
    prefix: &str,
    worldline: &str,
    force: bool,
    access: VolumeAccess<'_>,
) -> Result<()> {
    let volume = open_read_volume(volume_path, access.at, access.options)?;
    let files = volume.list(worldline, prefix)?;
    fs::create_dir_all(output)?;
    let results: Vec<Result<()>> = files
        .par_iter()
        .map(|info| {
            let target = output.join(&info.path);
            if !force && fs::symlink_metadata(&target).is_ok() {
                anyhow::bail!(
                    "refusing to overwrite existing {} (pass --force to replace)",
                    target.display()
                );
            }
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            let is_symlink = info
                .attrs
                .get(POSIX_TYPE_ATTR)
                .is_some_and(|kind| kind == "symlink")
                && info.size <= MAX_SYMLINK_TARGET_BYTES;
            if is_symlink {
                use std::os::unix::ffi::OsStringExt as _;
                let target_bytes = volume.get(worldline, &info.path)?;
                let link_target = std::ffi::OsString::from_vec(target_bytes);
                if fs::symlink_metadata(&target).is_ok() {
                    fs::remove_file(&target)
                        .with_context(|| format!("replacing {}", target.display()))?;
                }
                std::os::unix::fs::symlink(&link_target, &target)
                    .with_context(|| format!("creating link {}", target.display()))?;
                return Ok(());
            }
            let mut reader = volume.open_reader(worldline, &info.path)?;
            let mut file = fs::File::create(&target)
                .with_context(|| format!("creating {}", target.display()))?;
            std::io::copy(&mut reader, &mut file)
                .with_context(|| format!("writing {}", target.display()))?;
            Ok(())
        })
        .collect();
    for result in results {
        result?;
    }
    println!("exported {} files", files.len());
    Ok(())
}

#[derive(Serialize)]
struct BenchReport {
    files: usize,
    bytes_per_file: usize,
    total_bytes: u64,
    generate_seconds: f64,
    ingest_seconds: f64,
    ingest_files_per_second: f64,
    ingest_mib_per_second: f64,
    read_seconds: f64,
    read_files_per_second: f64,
    read_mib_per_second: f64,
    query_seconds: f64,
    query_files_per_second: f64,
    baseline: Option<BaselineReport>,
}

#[derive(Serialize)]
struct BaselineReport {
    write_seconds: f64,
    write_files_per_second: f64,
    write_mib_per_second: f64,
    read_seconds: f64,
    read_files_per_second: f64,
    read_mib_per_second: f64,
}

fn bench_command(
    volume_path: &Path,
    files: usize,
    size: usize,
    baseline: bool,
    options: &VolumeOpenOptions,
) -> Result<BenchReport> {
    if files == 0 {
        return Err(anyhow!("--files must be greater than zero"));
    }
    if size < 64 {
        return Err(anyhow!(
            "--size must be at least 64 bytes so query tokens fit"
        ));
    }
    let volume = if volume_path.join("VOLUME").exists() {
        Volume::open_with_options(volume_path, options)?
    } else {
        Volume::create_with_options(volume_path, options)?
    };
    let run_id = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let prefix = format!("bench/{run_id:x}");

    let generate_start = Instant::now();
    let writes: Vec<WriteFile> = (0..files)
        .into_par_iter()
        .map(|index| {
            WriteFile::new(
                format!("{prefix}/file-{index:08}.bin"),
                synthetic_file(run_id as u64 ^ index as u64, size),
            )
        })
        .collect();
    let generate_seconds = generate_start.elapsed().as_secs_f64();
    let total_bytes = (files * size) as u64;

    let ingest_start = Instant::now();
    volume.put_batch_with_options(
        "main",
        writes,
        WriteOptions {
            durability: Durability::Relaxed,
        },
    )?;
    let ingest_seconds = ingest_start.elapsed().as_secs_f64();

    let read_start = Instant::now();
    let read_results: Vec<agentfs::Result<Vec<u8>>> = (0..files)
        .into_par_iter()
        .map(|index| volume.get("main", &format!("{prefix}/file-{index:08}.bin")))
        .collect();
    let mut read_bytes = 0u64;
    for result in read_results {
        read_bytes += result?.len() as u64;
    }
    if read_bytes != total_bytes {
        return Err(anyhow!(
            "benchmark readback size mismatch: got {read_bytes}, expected {total_bytes}"
        ));
    }
    let read_seconds = read_start.elapsed().as_secs_f64();

    let query_start = Instant::now();
    let hits = volume.query(
        "main",
        QueryFilter {
            contains: Some(b"agentfs-bench-token".to_vec()),
            path_contains: Some(prefix.clone()),
            ..QueryFilter::default()
        },
    )?;
    if hits.len() != files {
        return Err(anyhow!(
            "benchmark query found {} hits, expected {files}",
            hits.len()
        ));
    }
    let query_seconds = query_start.elapsed().as_secs_f64();

    let baseline_report = if baseline {
        Some(run_baseline(volume_path, files, size, run_id as u64)?)
    } else {
        None
    };

    Ok(BenchReport {
        files,
        bytes_per_file: size,
        total_bytes,
        generate_seconds,
        ingest_seconds,
        ingest_files_per_second: files as f64 / ingest_seconds,
        ingest_mib_per_second: total_bytes as f64 / (1024.0 * 1024.0) / ingest_seconds,
        read_seconds,
        read_files_per_second: files as f64 / read_seconds,
        read_mib_per_second: total_bytes as f64 / (1024.0 * 1024.0) / read_seconds,
        query_seconds,
        query_files_per_second: files as f64 / query_seconds,
        baseline: baseline_report,
    })
}

fn synthetic_file(seed: u64, size: usize) -> Vec<u8> {
    let mut out = vec![0u8; size];
    let mut state = splitmix64(seed);
    for chunk in out.chunks_mut(8) {
        state = splitmix64(state);
        let bytes = state.to_le_bytes();
        let len = chunk.len().min(8);
        chunk[..len].copy_from_slice(&bytes[..len]);
    }
    let token = format!("agentfs-bench-token seed={seed:016x}\n");
    let len = token.len().min(size);
    out[..len].copy_from_slice(&token.as_bytes()[..len]);
    out
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

fn run_baseline(
    volume_path: &Path,
    files: usize,
    size: usize,
    seed: u64,
) -> Result<BaselineReport> {
    let parent = volume_path.parent().unwrap_or_else(|| Path::new("."));
    let temp = tempfile::tempdir_in(parent)?;
    let paths: Vec<PathBuf> = (0..files)
        .map(|index| temp.path().join(format!("file-{index:08}.bin")))
        .collect();

    let write_start = Instant::now();
    for (index, path) in paths.iter().enumerate() {
        fs::write(path, synthetic_file(seed ^ index as u64, size))?;
    }
    let write_seconds = write_start.elapsed().as_secs_f64();

    let read_start = Instant::now();
    let mut read_bytes = 0u64;
    for path in &paths {
        read_bytes += fs::read(path)?.len() as u64;
    }
    let read_seconds = read_start.elapsed().as_secs_f64();
    let total_bytes = (files * size) as u64;
    if read_bytes != total_bytes {
        return Err(anyhow!("baseline readback size mismatch"));
    }

    Ok(BaselineReport {
        write_seconds,
        write_files_per_second: files as f64 / write_seconds,
        write_mib_per_second: total_bytes as f64 / (1024.0 * 1024.0) / write_seconds,
        read_seconds,
        read_files_per_second: files as f64 / read_seconds,
        read_mib_per_second: total_bytes as f64 / (1024.0 * 1024.0) / read_seconds,
    })
}

fn print_bench_report(report: &BenchReport) {
    println!("files:              {}", report.files);
    println!("bytes/file:         {}", report.bytes_per_file);
    println!(
        "total MiB:          {:.2}",
        report.total_bytes as f64 / (1024.0 * 1024.0)
    );
    println!("generate:           {:.3}s", report.generate_seconds);
    println!(
        "ingest:             {:.3}s  {:.0} files/s  {:.1} MiB/s",
        report.ingest_seconds, report.ingest_files_per_second, report.ingest_mib_per_second
    );
    println!(
        "parallel read:      {:.3}s  {:.0} files/s  {:.1} MiB/s",
        report.read_seconds, report.read_files_per_second, report.read_mib_per_second
    );
    println!(
        "content query:      {:.3}s  {:.0} files/s",
        report.query_seconds, report.query_files_per_second
    );
    if let Some(baseline) = &report.baseline {
        println!(
            "host write baseline: {:.3}s  {:.0} files/s  {:.1} MiB/s",
            baseline.write_seconds, baseline.write_files_per_second, baseline.write_mib_per_second
        );
        println!(
            "host read baseline:  {:.3}s  {:.0} files/s  {:.1} MiB/s",
            baseline.read_seconds, baseline.read_files_per_second, baseline.read_mib_per_second
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{
        claim_replication_epoch, claim_replication_epoch_with_joint, generation_link,
        managed_generation_leaf, newest_appendable_replication_files, newest_hex_managed_file,
        now_unix_ms, open_read_volume, open_volume, parse_pruned_generation_output,
        parse_remote_doctor_verification, parse_ssh_destination, parse_volume_inspection,
        read_bounded, read_replication_epoch, read_replication_lease, read_replication_membership,
        release_replication_lease, remote_doctor_identity, remote_parent, rename_noreplace,
        renew_replication_lease, shell_quote, shell_quote_remote, ssh_allocate_sequence_script,
        ssh_break_appendable_hardlinks_script, ssh_capability_probe_script,
        ssh_prune_generations_script, ssh_publish_script, ssh_replication_rsync_rules,
        synchronous_control_path, validate_remote_doctor_identity, validate_replication_epoch,
        validate_sync_quorum, write_replication_lease_locked, Cli, Commands, JointPhase,
        ReplicationLease, ReplicationMembership, SshRestoreConfig,
    };
    use agentfs::{Volume, VolumeOpenOptions};
    use clap::Parser as _;

    #[test]
    fn bounded_read_accepts_within_limit() {
        let data = read_bounded(std::io::Cursor::new(b"hello"), 5).unwrap();
        assert_eq!(data, b"hello");
    }

    #[test]
    fn bounded_read_rejects_over_limit() {
        let result = read_bounded(std::io::Cursor::new(b"hello!"), 5);
        assert!(result.is_err());
    }

    #[test]
    fn erasure_file_round_trips_after_shard_loss() {
        use super::{erasure_decode_file, erasure_encode_file};
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("input.bin");
        let data: Vec<u8> = (0..10_000u32).map(|index| (index % 251) as u8).collect();
        std::fs::write(&input, &data).unwrap();
        let shards = temp.path().join("shards");
        erasure_encode_file(&input, &shards, 4, 2).unwrap();

        std::fs::remove_file(shards.join("shard-000.bin")).unwrap();
        std::fs::remove_file(shards.join("shard-003.bin")).unwrap();
        let output = temp.path().join("output.bin");
        erasure_decode_file(&shards, &output).unwrap();
        assert_eq!(std::fs::read(&output).unwrap(), data);
    }

    #[test]
    fn erasure_file_decode_falls_back_past_corrupt_shards() {
        use super::{erasure_decode_file, erasure_encode_file};
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("input.bin");
        let data: Vec<u8> = (0..4096u32).map(|index| (index % 97) as u8).collect();
        std::fs::write(&input, &data).unwrap();
        let shards = temp.path().join("shards");
        erasure_encode_file(&input, &shards, 3, 2).unwrap();

        // One corrupt shard of five falls back like a lost site; the file
        // still reconstructs and the manifest digest still verifies.
        let shard = shards.join("shard-001.bin");
        let mut bytes = std::fs::read(&shard).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&shard, &bytes).unwrap();
        let output = temp.path().join("output.bin");
        erasure_decode_file(&shards, &output).unwrap();
        assert_eq!(std::fs::read(&output).unwrap(), data);

        // Corrupting three of five drops below k: decode fails and nothing
        // is published.
        for name in ["shard-000.bin", "shard-002.bin", "shard-004.bin"] {
            let shard = shards.join(name);
            let mut bytes = std::fs::read(&shard).unwrap();
            bytes[0] ^= 0xff;
            std::fs::write(&shard, &bytes).unwrap();
        }
        let error = erasure_decode_file(&shards, &output).err().unwrap();
        assert!(format!("{error:#}").contains("shards"), "{error:#}");
    }

    #[test]
    fn erasure_spread_and_gather_round_trip_with_lost_sites() {
        use super::erasure_spread;
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("tree");
        std::fs::create_dir_all(input.join("nested")).unwrap();
        let alpha = b"alpha".repeat(100);
        let binary: Vec<u8> = (0..5000u32).map(|index| (index % 251) as u8).collect();
        std::fs::write(input.join("a.txt"), &alpha).unwrap();
        std::fs::write(input.join("nested/b.bin"), &binary).unwrap();
        std::fs::write(input.join("empty.txt"), b"").unwrap();
        let sites = temp.path().join("sites");
        let site_list = super::ErasureSite::Local(sites.clone()).children(6);
        erasure_spread(&input, &site_list, 4, 2).unwrap();

        // Lose two of six sites: four remain, exactly the data shard count.
        std::fs::remove_dir_all(sites.join("site-00")).unwrap();
        std::fs::remove_dir_all(sites.join("site-03")).unwrap();
        let output = temp.path().join("restored");
        super::erasure_gather_sites(
            &super::ErasureSite::Local(sites.clone())
                .list_site_children()
                .unwrap(),
            &output,
        )
        .unwrap();

        assert_eq!(std::fs::read(output.join("a.txt")).unwrap(), alpha);
        assert_eq!(std::fs::read(output.join("nested/b.bin")).unwrap(), binary);
        assert_eq!(
            std::fs::read(output.join("empty.txt")).unwrap(),
            Vec::<u8>::new()
        );
    }

    #[test]
    fn erasure_gather_detects_corrupt_site_shard() {
        use super::erasure_spread;
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("tree");
        std::fs::create_dir_all(&input).unwrap();
        std::fs::write(input.join("a.txt"), b"corruption-detection".repeat(50)).unwrap();
        let sites = temp.path().join("sites");
        let site_list = super::ErasureSite::Local(sites.clone()).children(5);
        erasure_spread(&input, &site_list, 3, 2).unwrap();

        let shard_dir = sites.join("site-01/data/a.txt");
        let shard = std::fs::read_dir(&shard_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut bytes = std::fs::read(&shard).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&shard, &bytes).unwrap();

        // The corrupt shard counts as a lost site: four clean shards
        // remain >= k, so the file still verifies and publishes.
        let output = temp.path().join("restored");
        super::erasure_gather_sites(
            &super::ErasureSite::Local(sites.clone())
                .list_site_children()
                .unwrap(),
            &output,
        )
        .unwrap();
        assert_eq!(
            std::fs::read(output.join("a.txt")).unwrap(),
            b"corruption-detection".repeat(50)
        );
    }

    #[test]
    fn erasure_gather_lost_quorum_reports_blocked_not_err() {
        use super::erasure_spread;
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("tree");
        std::fs::create_dir_all(input.join("sub")).unwrap();
        std::fs::write(input.join("a.txt"), b"quorum-loss".repeat(100)).unwrap();
        std::fs::write(input.join("sub/b.bin"), b"quorum-loss-b".repeat(100)).unwrap();
        let sites = temp.path().join("sites");
        let site_list = super::ErasureSite::Local(sites.clone()).children(5);
        erasure_spread(&input, &site_list, 3, 2).unwrap();

        // Destroy a.txt shards on enough sites that fewer than `data`
        // can possibly be found — the file is unrecoverable but must
        // not abort the gather: it reports blocked, b.bin still serves.
        for site in ["site-00", "site-01", "site-02"] {
            let dir = sites.join(site).join("data/a.txt");
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for entry in entries.flatten() {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        let output = temp.path().join("restored");
        let report = super::erasure_gather_sites(
            &super::ErasureSite::Local(sites.clone())
                .list_site_children()
                .unwrap(),
            &output,
        )
        .expect("one unrecoverable file must not abort the gather");
        assert!(!output.join("a.txt").exists());
        assert_eq!(
            std::fs::read(output.join("sub/b.bin")).unwrap(),
            b"quorum-loss-b".repeat(100)
        );
        assert_eq!(report["files_incomplete"].as_u64().unwrap_or(0), 1);
        assert_eq!(report["files_blocked"], serde_json::json!(["a.txt"]));
    }

    #[test]
    fn erasure_spread_resumes_and_refuses_divergent_manifests() {
        use super::{erasure_spread, ErasureSite, ErasureSiteError, ErasureSiteErrorKind};
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("tree");
        std::fs::create_dir_all(&input).unwrap();
        std::fs::write(input.join("a.txt"), b"resumable".repeat(200)).unwrap();
        let sites: Vec<ErasureSite> = (0..5)
            .map(|index| ErasureSite::Local(temp.path().join(format!("s{index}"))))
            .collect();
        let report = erasure_spread(&input, &sites, 3, 2).unwrap();
        assert!(report["objects_uploaded"].as_u64().unwrap() > 0);

        // A full re-run is a no-op: every object is already present.
        let report = erasure_spread(&input, &sites, 3, 2).unwrap();
        assert_eq!(report["objects_uploaded"].as_u64().unwrap(), 0);

        // Simulate an interrupted upload on site 2: manifest committed
        // elsewhere but lost here along with the shard being written.
        let data_dir = temp.path().join("s2/data/a.txt");
        let shard = std::fs::read_dir(&data_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::remove_file(&shard).unwrap();
        let manifest_name = std::fs::read_dir(temp.path().join("s2/manifest"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .find(|n| n.starts_with("a.txt"))
            .unwrap();
        std::fs::remove_file(temp.path().join("s2/manifest").join(manifest_name)).unwrap();
        let report = erasure_spread(&input, &sites, 3, 2).unwrap();
        // Only the shard is a counted upload; the manifest commit object
        // is rewritten unconditionally per missing/divergent-free pass.
        assert_eq!(report["objects_uploaded"].as_u64().unwrap(), 1);
        assert!(std::fs::read_dir(temp.path().join("s2/manifest"))
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("a.txt")));

        // A different file at the same site path is a divergent spread:
        // refused, never overwritten.
        let other = temp.path().join("other");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("a.txt"), b"different content".repeat(200)).unwrap();
        let error = erasure_spread(&other, &sites, 3, 2).err().unwrap();
        let site_error = error.downcast_ref::<ErasureSiteError>().unwrap();
        assert_eq!(site_error.kind, ErasureSiteErrorKind::Divergent);
    }

    #[test]
    fn erasure_spread_requires_enough_sites() {
        use super::{erasure_spread, ErasureSite, ErasureSiteError, ErasureSiteErrorKind};
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("tree");
        std::fs::create_dir_all(&input).unwrap();
        std::fs::write(input.join("a.txt"), b"x").unwrap();
        let sites: Vec<ErasureSite> = (0..3)
            .map(|index| ErasureSite::Local(temp.path().join(format!("s{index}"))))
            .collect();
        let error = erasure_spread(&input, &sites, 3, 2).err().unwrap();
        let site_error = error.downcast_ref::<ErasureSiteError>().unwrap();
        assert_eq!(site_error.kind, ErasureSiteErrorKind::InsufficientSites);
    }

    #[test]
    fn erasure_remote_transport_failures_are_typed() {
        use super::{ErasureSite, ErasureSiteError, ErasureSiteErrorKind};
        // Port 1 refuses instantly — a transport failure naming the site,
        // never a panic or a silent partial success.
        let site = ErasureSite::parse("127.0.0.1:/tmp/erasure-nowhere", Some(1), None).unwrap();
        let error = site
            .read_object_bounded("manifest/a.json", super::MAX_COORD_OBJECT_BYTES)
            .err()
            .unwrap();
        let site_error = error.downcast_ref::<ErasureSiteError>().unwrap();
        assert_eq!(site_error.kind, ErasureSiteErrorKind::Transport);
        assert!(site_error.site.contains("127.0.0.1"));
        let error = site
            .write_object_atomic("t", "data/x/shard-000-0000000000000000.bin", b"x")
            .err()
            .unwrap();
        let site_error = error.downcast_ref::<ErasureSiteError>().unwrap();
        assert_eq!(site_error.kind, ErasureSiteErrorKind::Transport);
    }

    #[test]
    fn erasure_relative_path_validation_rejects_traversal() {
        use super::validate_erasure_relative;
        assert!(validate_erasure_relative("a/b.txt").is_ok());
        assert!(validate_erasure_relative("../evil").is_err());
        assert!(validate_erasure_relative("a/../../evil").is_err());
        assert!(validate_erasure_relative("/absolute").is_err());
        assert!(validate_erasure_relative("a\\b").is_err());
        assert!(validate_erasure_relative("").is_err());
        assert!(validate_erasure_relative("a//b").is_err());
    }

    #[test]
    fn erasure_gather_uses_site_index_markers_for_out_of_order_sites() {
        use super::{erasure_gather_sites, erasure_spread, gather_arg_sites, ErasureSite};
        let temp = tempfile::tempdir().unwrap();
        let input = temp.path().join("tree");
        std::fs::create_dir_all(&input).unwrap();
        let payload: Vec<u8> = (0..8000u32).map(|index| (index % 211) as u8).collect();
        std::fs::write(input.join("a.bin"), &payload).unwrap();
        let site_dirs: Vec<String> = (0..6)
            .map(|index| {
                temp.path()
                    .join(format!("site{index}"))
                    .to_string_lossy()
                    .to_string()
            })
            .collect();
        let sites: Vec<ErasureSite> = site_dirs
            .iter()
            .map(|dir| ErasureSite::parse(dir, None, None).unwrap())
            .collect();
        erasure_spread(&input, &sites, 4, 2).unwrap();

        // Gather from a reordered subset (indices 1,2,4,5): .site-index
        // markers must restore the real shard-index mapping.
        let subset: Vec<String> = vec![
            site_dirs[1].clone(),
            site_dirs[2].clone(),
            site_dirs[4].clone(),
            site_dirs[5].clone(),
        ];
        let mapped = gather_arg_sites(&subset, None, None).unwrap();
        let output = temp.path().join("restored");
        erasure_gather_sites(&mapped, &output).unwrap();
        assert_eq!(std::fs::read(output.join("a.bin")).unwrap(), payload);
    }

    #[test]
    fn failover_candidate_requires_majority_agreement() {
        use super::select_failover_candidate;
        let digest = |n: u8| format!("{n:064x}");

        // Majority already at tx 7; a lone replica ahead at tx 8 is not chosen.
        let observations = vec![(7u64, digest(7)), (7, digest(7)), (8, digest(8))];
        assert_eq!(
            select_failover_candidate(&observations, 2),
            Some((7, digest(7)))
        );

        // Highest majority-agreed state wins when several qualify.
        let observations = vec![(5u64, digest(5)), (7, digest(7)), (7, digest(7))];
        assert_eq!(
            select_failover_candidate(&observations, 2),
            Some((7, digest(7)))
        );

        // Same height, different digests: no majority agreement.
        let observations = vec![(7u64, digest(7)), (7, digest(8)), (7, digest(9))];
        assert_eq!(select_failover_candidate(&observations, 2), None);

        // Empty or minority-only sets are refused.
        assert_eq!(select_failover_candidate(&[], 2), None);
        assert_eq!(select_failover_candidate(&[(3u64, digest(3))], 2), None);
    }

    #[test]
    fn status_sync_ssh_cli_parses() {
        let parsed = Cli::try_parse_from([
            "afs",
            "status-sync-ssh",
            "/volume",
            "--replica",
            "a@example:/r1",
            "--replica",
            "b@example:/r2",
        ])
        .unwrap();
        let Commands::StatusSyncSsh {
            volume, replica, ..
        } = parsed.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(volume, std::path::PathBuf::from("/volume"));
        assert_eq!(replica.len(), 2);
    }

    #[test]
    fn failover_ssh_cli_parses() {
        let parsed = Cli::try_parse_from([
            "afs",
            "failover-ssh",
            "/volume",
            "/new-primary",
            "--replica",
            "a@example:/r1",
            "--replica",
            "b@example:/r2",
            "--replica",
            "c@example:/r3",
        ])
        .unwrap();
        let Commands::FailoverSsh {
            volume,
            target,
            replica,
            ..
        } = parsed.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(volume, std::path::PathBuf::from("/volume"));
        assert_eq!(target, std::path::PathBuf::from("/new-primary"));
        assert_eq!(replica.len(), 3);
    }

    #[test]
    fn sync_quorum_must_be_majority() {
        assert_eq!(validate_sync_quorum(3, None).unwrap(), 3);
        assert_eq!(validate_sync_quorum(3, Some(2)).unwrap(), 2);
        assert_eq!(validate_sync_quorum(2, Some(2)).unwrap(), 2);
        assert_eq!(validate_sync_quorum(1, Some(1)).unwrap(), 1);
        assert!(validate_sync_quorum(3, Some(1)).is_err());
        assert!(validate_sync_quorum(2, Some(1)).is_err());
        assert!(validate_sync_quorum(3, Some(0)).is_err());
        assert!(validate_sync_quorum(3, Some(4)).is_err());
        assert!(validate_sync_quorum(0, None).is_err());
    }

    #[test]
    fn mount_sync_quorum_flag_parses() {
        let parsed = Cli::try_parse_from([
            "afs",
            "mount",
            "/volume",
            "/mnt",
            "--sync-ssh",
            "a@example:/r1",
            "--sync-ssh",
            "b@example:/r2",
            "--sync-ssh",
            "c@example:/r3",
            "--sync-ssh-quorum",
            "2",
        ])
        .unwrap();
        let Commands::Mount {
            sync_ssh,
            sync_ssh_quorum,
            ..
        } = parsed.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(sync_ssh.len(), 3);
        assert_eq!(sync_ssh_quorum, Some(2));
    }

    #[test]
    fn ssh_destination_requires_absolute_non_root_path() {
        let parsed = parse_ssh_destination("nolan@example:/srv/replica").unwrap();
        assert_eq!(parsed.target, "nolan@example");
        assert_eq!(parsed.path, "/srv/replica");
        assert!(parse_ssh_destination("host:relative/replica").is_err());
        assert!(parse_ssh_destination("host:/").is_err());
        assert!(parse_ssh_destination("/local/path:/replica").is_err());
        assert!(parse_ssh_destination("-host:/replica").is_err());
        assert!(parse_ssh_destination("bad host:/replica").is_err());
        assert!(parse_ssh_destination("host:/replica\n").is_err());
    }

    #[test]
    fn synchronous_control_path_rejects_symlinked_directory() {
        let temp = tempfile::tempdir().unwrap();
        let runtime = temp.path().join("runtime");
        std::fs::create_dir_all(&runtime).unwrap();
        let uid = unsafe { libc::geteuid() };
        let directory = runtime.join(format!("agentfs-sync-{uid}"));
        std::os::unix::fs::symlink(temp.path(), &directory).unwrap();
        let previous = std::env::var_os("XDG_RUNTIME_DIR");
        std::env::set_var("XDG_RUNTIME_DIR", &runtime);

        let remote = parse_ssh_destination("nolan@example:/srv/replica").unwrap();
        let config = SshRestoreConfig {
            remote_afs: "afs",
            remote_key_file: None,
            ssh_port: None,
            identity_file: None,
            local_external_key: false,
        };
        let result = synchronous_control_path(&remote, config);
        match previous {
            Some(value) => std::env::set_var("XDG_RUNTIME_DIR", value),
            None => std::env::remove_var("XDG_RUNTIME_DIR"),
        }
        assert!(
            result.is_err(),
            "symlinked control directory must be refused"
        );
    }

    #[test]
    fn replication_epoch_claims_are_monotonic_and_strict() {
        let temp = tempfile::tempdir().unwrap();
        assert_eq!(
            claim_replication_epoch(temp.path(), false, &[], false).unwrap(),
            1
        );
        // The active lease blocks a takeover...
        assert!(claim_replication_epoch(temp.path(), false, &[], false).is_err());
        // ...until an explicit break-lease claim supersedes it.
        assert_eq!(
            claim_replication_epoch(temp.path(), true, &[], false).unwrap(),
            2
        );
        assert_eq!(read_replication_epoch(temp.path()).unwrap(), Some(2));
        validate_replication_epoch(temp.path(), 2).unwrap();
        assert!(validate_replication_epoch(temp.path(), 1).is_err());
        std::fs::write(temp.path().join("replication.epoch"), "not-an-epoch\n").unwrap();
        assert!(read_replication_epoch(temp.path()).is_err());
    }

    #[test]
    fn replication_lease_blocks_takeover_until_renewed_or_released() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert_eq!(claim_replication_epoch(root, false, &[], false).unwrap(), 1);

        // Renewal keeps the same epoch and extends its expiry.
        let before = read_replication_lease(root).unwrap().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        renew_replication_lease(root, 1).unwrap();
        let after = read_replication_lease(root).unwrap().unwrap();
        assert_eq!(after.epoch, 1);
        assert!(after.expires_unix_ms > before.expires_unix_ms);
        assert!(claim_replication_epoch(root, false, &[], false).is_err());

        // Renewing a stale epoch is refused.
        assert!(renew_replication_lease(root, 2).is_err());

        // Release frees the set for the next claim without lowering epoch.
        release_replication_lease(root, 1).unwrap();
        assert_eq!(read_replication_lease(root).unwrap(), None);
        assert_eq!(claim_replication_epoch(root, false, &[], false).unwrap(), 2);

        // An expired lease no longer blocks a claim.
        write_replication_lease_locked(
            root,
            &ReplicationLease {
                epoch: 2,
                expires_unix_ms: now_unix_ms().saturating_sub(1),
            },
        )
        .unwrap();
        assert_eq!(claim_replication_epoch(root, false, &[], false).unwrap(), 3);
    }

    #[test]
    fn replication_membership_requires_explicit_reconfiguration() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let set_a = vec!["b@example:/r2".to_string(), "a@example:/r1".to_string()];
        let set_b = vec!["a@example:/r1".to_string()];

        assert_eq!(
            claim_replication_epoch(root, false, &set_a, false).unwrap(),
            1
        );
        release_replication_lease(root, 1).unwrap();
        // Same set in a different order is the same membership.
        let reordered = vec!["a@example:/r1".to_string(), "b@example:/r2".to_string()];
        assert_eq!(
            claim_replication_epoch(root, false, &reordered, false).unwrap(),
            2
        );
        release_replication_lease(root, 2).unwrap();

        // A different set is refused without explicit adoption...
        assert!(claim_replication_epoch(root, false, &set_b, false).is_err());
        // ...and even with adoption it is refused when the new set cannot
        // fence the old writer (it lacks a majority of {a, b}).
        assert!(
            claim_replication_epoch(root, false, &set_b, true).is_err(),
            "a new set without a majority of the old set must be refused"
        );
        // The same refusal applies to a fully disjoint set.
        let disjoint = vec!["z@example:/rz".to_string()];
        assert!(claim_replication_epoch(root, false, &disjoint, true).is_err());

        // A superset keeps the old majority, so explicit adoption works.
        let superset = vec![
            "a@example:/r1".to_string(),
            "b@example:/r2".to_string(),
            "c@example:/r3".to_string(),
        ];
        assert_eq!(
            claim_replication_epoch(root, false, &superset, true).unwrap(),
            3
        );
        assert_eq!(
            read_replication_membership(root).unwrap(),
            Some(ReplicationMembership::Plain(superset.clone()))
        );

        // Removing one member from a three-member set still keeps a
        // majority of the old set and is accepted.
        release_replication_lease(root, 3).unwrap();
        let reduced = vec!["a@example:/r1".to_string(), "c@example:/r3".to_string()];
        assert_eq!(
            claim_replication_epoch(root, false, &reduced, true).unwrap(),
            4
        );
        assert_eq!(
            read_replication_membership(root).unwrap(),
            Some(ReplicationMembership::Plain(reduced))
        );
    }

    #[test]
    fn joint_membership_transition_is_two_phase() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let old = vec![
            "a@example:/r1".to_string(),
            "b@example:/r2".to_string(),
            "c@example:/r3".to_string(),
        ];
        let new = vec![
            "a@example:/r1".to_string(),
            "b@example:/r2".to_string(),
            "d@example:/r4".to_string(),
        ];
        assert_eq!(
            claim_replication_epoch(root, false, &old, false).unwrap(),
            1
        );
        release_replication_lease(root, 1).unwrap();

        // Phase 1 records the intermediate C_old,new state.
        assert_eq!(
            claim_replication_epoch_with_joint(root, false, &new, false, Some(JointPhase::Begin))
                .unwrap(),
            2
        );
        assert_eq!(
            read_replication_membership(root).unwrap(),
            Some(ReplicationMembership::Joint {
                old: old.clone(),
                new: new.clone()
            })
        );
        release_replication_lease(root, 2).unwrap();

        // Finalizing to anything but C_new is refused.
        assert!(claim_replication_epoch_with_joint(
            root,
            false,
            &old,
            false,
            Some(JointPhase::Finalize)
        )
        .is_err());

        // Phase 2 commits C_new.
        assert_eq!(
            claim_replication_epoch_with_joint(
                root,
                false,
                &new,
                false,
                Some(JointPhase::Finalize)
            )
            .unwrap(),
            3
        );
        assert_eq!(
            read_replication_membership(root).unwrap(),
            Some(ReplicationMembership::Plain(new.clone()))
        );
        release_replication_lease(root, 3).unwrap();

        // The old configuration is no longer accepted without adoption.
        assert!(claim_replication_epoch(root, false, &old, false).is_err());
    }

    #[test]
    fn shell_quote_preserves_single_quotes() {
        assert_eq!(shell_quote("it's"), "'it'\"'\"'s'");
    }

    #[test]
    fn remote_home_path_expands_only_home_prefix() {
        assert_eq!(
            shell_quote_remote("$HOME/.local/bin/afs"),
            "\"$HOME\"/'.local/bin/afs'"
        );
        assert_eq!(shell_quote_remote("afs"), "'afs'");
    }

    #[test]
    fn replicate_ssh_keep_generations_flag_is_optional() {
        let without_retention =
            Cli::try_parse_from(["afs", "replicate-ssh", "/volume", "host:/srv/replica"]).unwrap();
        let Commands::ReplicateSsh {
            keep_generations,
            watch,
            ..
        } = without_retention.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(keep_generations, None);
        assert_eq!(watch, 0);

        let with_retention = Cli::try_parse_from([
            "afs",
            "replicate-ssh",
            "/volume",
            "host:/srv/replica",
            "--keep-generations",
            "3",
            "--watch",
            "5",
        ])
        .unwrap();
        let Commands::ReplicateSsh {
            keep_generations, ..
        } = with_retention.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(keep_generations, Some(3));
        let Commands::ReplicateSsh { watch, .. } = with_retention.command else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(watch, 5);
    }

    #[test]
    fn restore_ssh_cli_parses_remote_options() {
        let parsed = Cli::try_parse_from([
            "afs",
            "--key-file",
            "/operator/key",
            "restore-ssh",
            "host:/srv/replica",
            "/restore/output",
            "--remote-key-file",
            "$HOME/operator/key",
            "--ssh-port",
            "2222",
        ])
        .unwrap();
        let Commands::RestoreSsh {
            source,
            destination,
            remote_key_file,
            ssh_port,
            ..
        } = parsed.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(source, "host:/srv/replica");
        assert_eq!(destination, std::path::PathBuf::from("/restore/output"));
        assert_eq!(remote_key_file.as_deref(), Some("$HOME/operator/key"));
        assert_eq!(ssh_port, Some(2222));
    }

    #[test]
    fn read_only_open_helper_tolerates_live_writer() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        let writer = Volume::create(&root).unwrap();
        writer.put("main", "live.txt", b"live".to_vec()).unwrap();
        let snapshot = open_read_volume(&root, None, &VolumeOpenOptions::default()).unwrap();
        assert_eq!(snapshot.get("main", "live.txt").unwrap(), b"live");
        assert!(open_volume(&root, None, &VolumeOpenOptions::default()).is_err());
    }

    #[test]
    fn inspect_cli_parses_volume() {
        let parsed = Cli::try_parse_from(["afs", "inspect", "/volume"]).unwrap();
        let Commands::Inspect { volume } = parsed.command else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(volume, std::path::PathBuf::from("/volume"));
    }

    #[test]
    fn status_ssh_cli_parses_remote_options() {
        let parsed = Cli::try_parse_from([
            "afs",
            "status-ssh",
            "/volume",
            "host:/srv/replica",
            "--ssh-port",
            "2222",
        ])
        .unwrap();
        let Commands::StatusSsh {
            volume,
            destination,
            ssh_port,
            ..
        } = parsed.command
        else {
            panic!("parsed wrong subcommand");
        };
        assert_eq!(volume, std::path::PathBuf::from("/volume"));
        assert_eq!(destination, "host:/srv/replica");
        assert_eq!(ssh_port, Some(2222));
    }

    #[test]
    fn rename_noreplace_refuses_existing_destination() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let destination = temp.path().join("destination");
        std::fs::create_dir(&source).unwrap();
        rename_noreplace(&source, &destination).unwrap();
        assert!(destination.is_dir());
        assert!(!source.exists());

        let second = temp.path().join("second");
        std::fs::create_dir(&second).unwrap();
        assert!(rename_noreplace(&second, &destination).is_err());
        assert!(second.is_dir());
    }

    #[test]
    fn generation_link_accepts_only_fixed_width_tx_sequence_children() {
        let base = "/srv/replica.agentfs-generations";
        assert_eq!(
            generation_link(
                base,
                "/srv/replica.agentfs-generations/000000000000002a-0000000000000007"
            ),
            Some(42)
        );
        for link in [
            "/srv/replica.agentfs-generations/000000000000002a",
            "/srv/replica.agentfs-generations/000000000000002a-0000000000000007/extra",
            "/srv/replica.agentfs-generations/../000000000000002a-0000000000000007",
            "/elsewhere/000000000000002a-0000000000000007",
            "/srv/replica.agentfs-generations/000000000000002A-0000000000000007",
            "/srv/replica.agentfs-generations/000000000000002a-000000000000000G",
        ] {
            assert_eq!(generation_link(base, link), None, "accepted {link}");
        }
    }

    #[test]
    fn remote_parent_handles_root_and_nested_paths() {
        assert_eq!(remote_parent("/replica"), "/");
        assert_eq!(remote_parent("/srv/replica"), "/srv");
        assert_eq!(remote_parent("/srv/deep/replica"), "/srv/deep");
    }

    fn shell_commands_available() -> bool {
        ["flock", "readlink", "mv", "ln", "sync", "cp", "rm"]
            .iter()
            .all(|cmd| {
                std::process::Command::new("sh")
                    .arg("-c")
                    .arg(format!("command -v {cmd} >/dev/null 2>&1"))
                    .status()
                    .map(|status| status.success())
                    .unwrap_or(false)
            })
    }

    fn run_shell_script(script: &str) -> std::process::Output {
        std::process::Command::new("sh")
            .arg("-c")
            .arg(script)
            .output()
            .unwrap()
    }

    #[test]
    fn volume_inspection_requires_canonical_digest() {
        let valid = br#"{"last_tx":7,"state_digest":"0000000000000000000000000000000000000000000000000000000000000000","volume_identity":null,"writer_locked":false}"#;
        let parsed = parse_volume_inspection(valid, "/generation").unwrap();
        assert_eq!(parsed.last_tx, 7);
        assert!(parse_volume_inspection(br#"not json"#, "/generation").is_err());
        assert!(parse_volume_inspection(
            br#"{"last_tx":7,"state_digest":"not-hex","volume_identity":null,"writer_locked":false}"#,
            "/generation",
        )
        .is_err());
    }

    #[test]
    fn remote_doctor_verification_requires_clean_current_head() {
        let valid_value = serde_json::json!({
            "healthy": true,
            "bad_chunks": 0,
            "missing_chunk_refs": 0,
            "size_mismatch_files": 0,
            "missing_slab_files": 0,
            "journal_gaps": 0,
            "corrupt_manifests": 0,
            "capability_key_ok": true,
            "chunks_checked": 7,
            "last_tx": 42,
            "volume_identity": null,
            "state_digest": "0000000000000000000000000000000000000000000000000000000000000000",
        });
        let valid = serde_json::to_vec(&valid_value).unwrap();
        let parsed = parse_remote_doctor_verification(
            &valid,
            42,
            "0000000000000000000000000000000000000000000000000000000000000000",
            "/generation",
        )
        .unwrap();
        assert!(parsed.healthy);
        assert_eq!(parsed.bad_chunks, 0);
        assert_eq!(parsed.verified_chunks, 7);
        assert_eq!(parsed.destination_last_tx, 42);

        let mut unhealthy = valid_value.clone();
        unhealthy["healthy"] = serde_json::json!(false);
        let mut bad_chunks = valid_value.clone();
        bad_chunks["bad_chunks"] = serde_json::json!(1);
        let mut wrong_tx = valid_value.clone();
        wrong_tx["last_tx"] = serde_json::json!(41);
        let mut missing_field = valid_value.clone();
        missing_field
            .as_object_mut()
            .unwrap()
            .remove("journal_gaps");
        let mut journal_gap = valid_value.clone();
        journal_gap["journal_gaps"] = serde_json::json!(1);
        let mut bad_key = valid_value.clone();
        bad_key["capability_key_ok"] = serde_json::json!(false);
        let wrong_digest = valid_value.clone();
        for (value, tx) in [
            (unhealthy, 42),
            (bad_chunks, 42),
            (wrong_tx, 42),
            (missing_field, 42),
            (journal_gap, 42),
            (bad_key, 42),
        ] {
            let json = serde_json::to_vec(&value).unwrap();
            assert!(
                parse_remote_doctor_verification(
                    &json,
                    tx,
                    "0000000000000000000000000000000000000000000000000000000000000000",
                    "/generation",
                )
                .is_err(),
                "accepted unsafe doctor output: {}",
                String::from_utf8_lossy(&json)
            );
        }
        assert!(parse_remote_doctor_verification(
            br#"not json"#,
            42,
            "0000000000000000000000000000000000000000000000000000000000000000",
            "/generation",
        )
        .is_err());
        validate_remote_doctor_identity(&valid, None).unwrap();
        assert_eq!(remote_doctor_identity(&valid).unwrap(), None);
        let mut identified = valid_value.clone();
        identified["volume_identity"] = serde_json::json!("abc123");
        let identified = serde_json::to_vec(&identified).unwrap();
        validate_remote_doctor_identity(&identified, Some("abc123")).unwrap();
        assert_eq!(
            remote_doctor_identity(&identified).unwrap().as_deref(),
            Some("abc123")
        );
        assert!(validate_remote_doctor_identity(&identified, Some("def456")).is_err());
        assert!(validate_remote_doctor_identity(&identified, None).is_err());
        assert!(validate_remote_doctor_identity(&valid, Some("abc123")).is_err());
        let wrong_digest_json = serde_json::to_vec(&wrong_digest).unwrap();
        assert!(
            parse_remote_doctor_verification(
                &wrong_digest_json,
                42,
                "1111111111111111111111111111111111111111111111111111111111111111",
                "/generation",
            )
            .is_err(),
            "same-height divergent state digest must fail closed"
        );
    }

    #[test]
    fn newest_appendable_files_select_highest_hex_journal_and_slab() {
        let temp = tempfile::tempdir().unwrap();
        let volume = temp.path().join("volume");
        std::fs::create_dir_all(volume.join("journal")).unwrap();
        std::fs::create_dir_all(volume.join("slabs")).unwrap();
        for name in [
            "journal/0000000000000001.journal",
            "journal/000000000000000a.journal",
            "journal/0000000000000002.journal",
            "journal/not-a-journal.journal",
            "slabs/0000000000000003.slab",
            "slabs/000000000000000b.slab",
            "slabs/0000000000000004.slab",
        ] {
            std::fs::write(volume.join(name), b"x").unwrap();
        }
        assert_eq!(
            newest_hex_managed_file(&volume.join("journal"), ".journal").unwrap(),
            Some("000000000000000a.journal".to_string())
        );
        assert_eq!(
            newest_appendable_replication_files(&volume).unwrap(),
            vec![
                "journal/000000000000000a.journal".to_string(),
                "slabs/000000000000000b.slab".to_string()
            ]
        );
    }

    #[test]
    fn break_appendable_hardlinks_separates_only_shared_inodes() {
        use std::os::unix::fs::MetadataExt as _;

        assert!(
            shell_commands_available(),
            "hardlink separation test requires Linux flock/readlink/mv/ln/sync/cp tools"
        );
        let temp = tempfile::tempdir().unwrap();
        let previous = temp.path().join("previous");
        let generation = temp.path().join("generation");
        std::fs::create_dir_all(previous.join("journal")).unwrap();
        std::fs::create_dir_all(generation.join("journal")).unwrap();
        let previous_file = previous.join("journal/0000000000000001.journal");
        let linked = generation.join("journal/0000000000000001.journal");
        std::fs::write(&previous_file, b"journal bytes").unwrap();
        std::fs::hard_link(&previous_file, &linked).unwrap();
        let independent = generation.join("journal/0000000000000002.journal");
        std::fs::write(&independent, b"independent").unwrap();
        let independent_inode = std::fs::metadata(&independent).unwrap().ino();

        let script = ssh_break_appendable_hardlinks_script(
            &generation.to_string_lossy(),
            &previous.to_string_lossy(),
            &["journal/0000000000000001.journal".to_string()],
        );
        let output = run_shell_script(&script);
        assert!(
            output.status.success(),
            "hardlink separation failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_ne!(
            std::fs::metadata(&linked).unwrap().ino(),
            std::fs::metadata(&previous_file).unwrap().ino()
        );
        assert_eq!(std::fs::read(&linked).unwrap(), b"journal bytes");
        assert_eq!(
            std::fs::metadata(&independent).unwrap().ino(),
            independent_inode
        );
    }

    #[test]
    fn remote_capability_probe_exercises_required_gnu_shell_semantics() {
        assert!(
            shell_commands_available(),
            "capability probe test requires Linux flock/readlink/mv/ln/sync tools"
        );
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("base with space");
        std::fs::create_dir_all(&base).unwrap();
        let output = run_shell_script(&ssh_capability_probe_script(&base.to_string_lossy()));
        assert!(
            output.status.success(),
            "capability probe failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read_dir(&base).unwrap().count(),
            0,
            "capability probe left scratch files behind"
        );
    }

    #[test]
    fn remote_sequence_script_allocates_monotonic_hex_sequences() {
        assert!(
            shell_commands_available(),
            "publication/sequence tests require Linux flock/readlink/mv/ln/sync tools"
        );
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica.agentfs-generations");
        std::fs::create_dir_all(&base).unwrap();
        let script = ssh_allocate_sequence_script(&base.to_string_lossy());
        let first = run_shell_script(&script);
        assert!(
            first.status.success(),
            "first allocation failed: {}",
            String::from_utf8_lossy(&first.stderr)
        );
        let second = run_shell_script(&script);
        assert!(
            second.status.success(),
            "second allocation failed: {}",
            String::from_utf8_lossy(&second.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&first.stdout).trim(),
            "0000000000000001"
        );
        assert_eq!(
            String::from_utf8_lossy(&second.stdout).trim(),
            "0000000000000002"
        );
        assert_eq!(
            std::fs::read_to_string(base.join("replicate.seq")).unwrap(),
            "2\n"
        );
    }

    fn retention_leaf(tx: u64, sequence: u64) -> String {
        format!("{tx:016x}-{sequence:016x}")
    }

    fn create_retention_generation(base: &std::path::Path, leaf: &str) {
        let generation = base.join(leaf);
        std::fs::create_dir_all(&generation).unwrap();
        std::fs::write(generation.join("VOLUME"), b"volume").unwrap();
    }

    #[test]
    fn retention_script_requires_valid_managed_generation_and_positive_keep() {
        let base = "/srv/replica.agentfs-generations";
        let destination = "/srv/replica";
        let leaf = retention_leaf(42, 7);
        let generation = format!("{base}/{leaf}");
        assert!(ssh_prune_generations_script(base, destination, &generation, 0).is_err());
        let outside_result = ssh_prune_generations_script(
            base,
            destination,
            "/elsewhere/000000000000002a-0000000000000007",
            1,
        );
        assert!(outside_result.is_err());
        let malformed_result =
            ssh_prune_generations_script(base, destination, &format!("{base}/not-a-generation"), 1);
        assert!(malformed_result.is_err());
        assert_eq!(
            managed_generation_leaf(base, &generation).unwrap(),
            leaf.as_str()
        );

        let script = ssh_prune_generations_script(base, destination, &generation, 2).unwrap();
        assert!(script.contains("rm -r --one-file-system -- \"$candidate\""));
        assert!(!script.contains("rm -rf"));
        assert!(script.contains("replicate.lock|replicate.seq"));
        assert!(script.contains("destination no longer points at the newly published generation"));
    }

    #[test]
    fn retention_prune_output_rejects_malformed_protected_or_repeated_leaves() {
        let first = retention_leaf(1, 1);
        let second = retention_leaf(1, 2);
        let protected = retention_leaf(2, 1);
        let valid = format!("{first}\n{second}\n");
        assert_eq!(
            parse_pruned_generation_output(valid.as_bytes(), &protected).unwrap(),
            vec![first.clone(), second]
        );
        for output in [
            "not-a-generation\n".to_string(),
            format!("{protected}\n"),
            format!("{first}\n{first}\n"),
            format!("{first}\nnot-a-generation\n"),
        ] {
            assert!(
                parse_pruned_generation_output(output.as_bytes(), &protected).is_err(),
                "accepted unsafe prune output {output:?}"
            );
        }
        assert!(parse_pruned_generation_output(&[0xff], &protected).is_err());
    }

    #[test]
    fn retention_script_prunes_only_oldest_valid_generations_after_validation() {
        assert!(
            shell_commands_available(),
            "retention tests require Linux flock/readlink/mv/ln/sync/cp/rm tools"
        );
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica generations.agentfs-generations");
        std::fs::create_dir_all(&base).unwrap();
        std::fs::write(base.join("replicate.seq"), b"4\n").unwrap();
        let leaves: Vec<String> = [(1, 1), (1, 2), (2, 1), (3, 1)]
            .into_iter()
            .map(|(tx, sequence)| retention_leaf(tx, sequence))
            .collect();
        for leaf in &leaves {
            create_retention_generation(&base, leaf);
        }
        let outside = temp.path().join("outside-target");
        std::fs::write(&outside, b"outside bytes").unwrap();
        std::os::unix::fs::symlink(&outside, base.join(&leaves[0]).join("escape")).unwrap();

        let protected_path = base.join(&leaves[3]).to_string_lossy().into_owned();
        let destination = temp.path().join("replica");
        std::os::unix::fs::symlink(base.join(&leaves[3]), &destination).unwrap();
        let script = ssh_prune_generations_script(
            &base.to_string_lossy(),
            &destination.to_string_lossy(),
            &protected_path,
            2,
        )
        .unwrap();
        let output = run_shell_script(&script);
        assert!(
            output.status.success(),
            "retention prune failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).to_string(),
            format!("{}\n{}\n", leaves[0], leaves[1])
        );
        assert!(!base.join(&leaves[0]).exists());
        assert!(!base.join(&leaves[1]).exists());
        assert!(base.join(&leaves[2]).is_dir());
        assert!(base.join(&leaves[3]).is_dir());
        assert!(base.join("replicate.lock").is_file());
        assert!(base.join("replicate.seq").is_file());
        assert_eq!(
            std::fs::read(&outside).unwrap(),
            b"outside bytes",
            "recursive removal followed a symlink outside the managed generation"
        );
    }

    #[test]
    fn retention_script_always_protects_newly_published_generation() {
        assert!(
            shell_commands_available(),
            "retention tests require Linux flock/readlink/mv/ln/sync/cp/rm tools"
        );
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica.agentfs-generations");
        std::fs::create_dir_all(&base).unwrap();
        let leaves: Vec<String> = [(1, 1), (1, 2), (2, 1)]
            .into_iter()
            .map(|(tx, sequence)| retention_leaf(tx, sequence))
            .collect();
        for leaf in &leaves {
            create_retention_generation(&base, leaf);
        }

        // This is an ordering anomaly caused by stray newer unpublished
        // generations: newest-one selection would normally prune the oldest
        // leaf, but it is the just-published generation and must survive.
        let protected_path = base.join(&leaves[0]).to_string_lossy().into_owned();
        let destination = temp.path().join("replica");
        std::os::unix::fs::symlink(base.join(&leaves[0]), &destination).unwrap();
        let script = ssh_prune_generations_script(
            &base.to_string_lossy(),
            &destination.to_string_lossy(),
            &protected_path,
            1,
        )
        .unwrap();
        let output = run_shell_script(&script);
        assert!(
            output.status.success(),
            "retention prune failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).to_string(),
            format!("{}\n", leaves[1])
        );
        assert!(base.join(&leaves[0]).is_dir());
        assert!(!base.join(&leaves[1]).exists());
        assert!(base.join(&leaves[2]).is_dir());
    }

    #[test]
    fn retention_script_refuses_unexpected_entries_and_symlink_generations() {
        assert!(
            shell_commands_available(),
            "retention tests require Linux flock/readlink/mv/ln/sync/cp/rm tools"
        );

        for unexpected in [
            "stray",
            ".hidden-stray",
            "0000000000000001-000000000000000Z",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().join("replica.agentfs-generations");
            std::fs::create_dir_all(&base).unwrap();
            let old = retention_leaf(1, 1);
            let protected = retention_leaf(2, 1);
            create_retention_generation(&base, &old);
            create_retention_generation(&base, &protected);
            std::fs::write(base.join(unexpected), b"unexpected").unwrap();
            let protected_path = base.join(&protected).to_string_lossy().into_owned();
            let destination = temp.path().join("replica");
            std::os::unix::fs::symlink(base.join(&protected), &destination).unwrap();
            let script = ssh_prune_generations_script(
                &base.to_string_lossy(),
                &destination.to_string_lossy(),
                &protected_path,
                1,
            )
            .unwrap();
            let output = run_shell_script(&script);
            assert_eq!(output.status.code(), Some(46), "accepted {unexpected}");
            assert!(base.join(&old).is_dir(), "pruned despite {unexpected}");
            assert!(base.join(&protected).is_dir());
        }

        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica.agentfs-generations");
        std::fs::create_dir_all(&base).unwrap();
        let linked_leaf = retention_leaf(1, 1);
        let protected = retention_leaf(2, 1);
        let outside_generation = temp.path().join("outside-generation");
        std::fs::create_dir_all(&outside_generation).unwrap();
        std::os::unix::fs::symlink(&outside_generation, base.join(&linked_leaf)).unwrap();
        create_retention_generation(&base, &protected);
        let protected_path = base.join(&protected).to_string_lossy().into_owned();
        let destination = temp.path().join("replica");
        std::os::unix::fs::symlink(base.join(&protected), &destination).unwrap();
        let script = ssh_prune_generations_script(
            &base.to_string_lossy(),
            &destination.to_string_lossy(),
            &protected_path,
            1,
        )
        .unwrap();
        let output = run_shell_script(&script);
        assert_eq!(output.status.code(), Some(46));
        assert!(base
            .join(&linked_leaf)
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(outside_generation.is_dir());
        assert!(base.join(&protected).is_dir());

        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica.agentfs-generations");
        std::fs::create_dir_all(&base).unwrap();
        let regular_file_leaf = retention_leaf(1, 1);
        let protected = retention_leaf(2, 1);
        std::fs::write(base.join(&regular_file_leaf), b"not a directory").unwrap();
        create_retention_generation(&base, &protected);
        let protected_path = base.join(&protected).to_string_lossy().into_owned();
        let destination = temp.path().join("replica");
        std::os::unix::fs::symlink(base.join(&protected), &destination).unwrap();
        let script = ssh_prune_generations_script(
            &base.to_string_lossy(),
            &destination.to_string_lossy(),
            &protected_path,
            1,
        )
        .unwrap();
        let output = run_shell_script(&script);
        assert_eq!(output.status.code(), Some(46));
        assert_eq!(
            std::fs::read(base.join(&regular_file_leaf)).unwrap(),
            b"not a directory"
        );
        assert!(base.join(&protected).is_dir());

        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica.agentfs-generations");
        std::fs::create_dir_all(&base).unwrap();
        let old = retention_leaf(1, 1);
        let protected = retention_leaf(2, 1);
        create_retention_generation(&base, &old);
        create_retention_generation(&base, &protected);
        let destination = temp.path().join("replica");
        // A concurrent publisher/operator change means the retention scan no
        // longer knows which generation is live, so it must refuse cleanup.
        std::os::unix::fs::symlink(base.join(&old), &destination).unwrap();
        let protected_path = base.join(&protected).to_string_lossy().into_owned();
        let script = ssh_prune_generations_script(
            &base.to_string_lossy(),
            &destination.to_string_lossy(),
            &protected_path,
            1,
        )
        .unwrap();
        let output = run_shell_script(&script);
        assert_eq!(output.status.code(), Some(46));
        assert!(String::from_utf8_lossy(&output.stderr).contains("destination no longer points"));
        assert!(base.join(&old).is_dir());
        assert!(base.join(&protected).is_dir());

        let temp = tempfile::tempdir().unwrap();
        let real_base = temp.path().join("real.agentfs-generations");
        let linked_base = temp.path().join("linked.agentfs-generations");
        std::fs::create_dir_all(&real_base).unwrap();
        let protected = retention_leaf(2, 1);
        create_retention_generation(&real_base, &protected);
        std::os::unix::fs::symlink(&real_base, &linked_base).unwrap();
        let destination = temp.path().join("replica");
        std::os::unix::fs::symlink(linked_base.join(&protected), &destination).unwrap();
        let protected_path = linked_base.join(&protected).to_string_lossy().into_owned();
        let script = ssh_prune_generations_script(
            &linked_base.to_string_lossy(),
            &destination.to_string_lossy(),
            &protected_path,
            1,
        )
        .unwrap();
        let output = run_shell_script(&script);
        assert_eq!(output.status.code(), Some(46));
        assert!(String::from_utf8_lossy(&output.stderr).contains("generation base"));
        assert!(real_base.join(&protected).is_dir());
    }

    #[test]
    fn publish_script_switches_atomically_and_never_regresses_generation_order() {
        assert!(
            shell_commands_available(),
            "publication/sequence tests require Linux flock/readlink/mv/ln/sync tools"
        );
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("replica.agentfs-generations");
        let destination = temp.path().join("replica");
        let gen1 = base.join("0000000000000001-0000000000000001");
        let gen2 = base.join("0000000000000001-0000000000000002");
        let gen3 = base.join("0000000000000002-0000000000000001");
        for generation in [&gen1, &gen2, &gen3] {
            std::fs::create_dir_all(generation).unwrap();
        }
        let base = base.to_string_lossy().into_owned();
        let destination = destination.to_string_lossy().into_owned();
        let gen1 = gen1.to_string_lossy().into_owned();
        let gen2 = gen2.to_string_lossy().into_owned();
        let gen3 = gen3.to_string_lossy().into_owned();
        let temp_link = format!("{destination}.agentfs-link.test");

        let missing_generation = format!("{base}/0000000000000009-0000000000000001");
        let missing = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &missing_generation,
            &temp_link,
            None,
            false,
        ));
        assert_eq!(missing.status.code(), Some(45));
        assert!(!std::path::Path::new(&destination).exists());

        let first = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen1,
            &temp_link,
            None,
            false,
        ));
        assert!(
            first.status.success(),
            "first publish failed: {}",
            String::from_utf8_lossy(&first.stderr)
        );
        assert_eq!(
            std::fs::read_link(&destination).unwrap(),
            std::path::Path::new(&gen1)
        );

        let second = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            None,
            false,
        ));
        assert!(
            second.status.success(),
            "same-tx newer sequence failed: {}",
            String::from_utf8_lossy(&second.stderr)
        );
        assert_eq!(
            std::fs::read_link(&destination).unwrap(),
            std::path::Path::new(&gen2)
        );

        let same_tx_regression = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen1,
            &temp_link,
            None,
            false,
        ));
        assert_eq!(same_tx_regression.status.code(), Some(42));
        assert_eq!(
            std::fs::read_link(&destination).unwrap(),
            std::path::Path::new(&gen2)
        );

        let newer_tx = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen3,
            &temp_link,
            None,
            false,
        ));
        assert!(
            newer_tx.status.success(),
            "newer tx failed: {}",
            String::from_utf8_lossy(&newer_tx.stderr)
        );
        let older_tx = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            None,
            false,
        ));
        assert_eq!(older_tx.status.code(), Some(42));
        assert_eq!(
            std::fs::read_link(&destination).unwrap(),
            std::path::Path::new(&gen3)
        );

        std::fs::remove_file(&destination).unwrap();
        let outside = temp
            .path()
            .join("outside/0000000000000001-0000000000000001");
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, &destination).unwrap();
        let outside_result = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen3,
            &temp_link,
            None,
            false,
        ));
        assert_eq!(outside_result.status.code(), Some(43));
        assert_eq!(std::fs::read_link(&destination).unwrap(), outside);

        std::fs::remove_file(&destination).unwrap();
        std::fs::write(&destination, b"operator data").unwrap();
        let regular_result = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen3,
            &temp_link,
            None,
            false,
        ));
        assert_eq!(regular_result.status.code(), Some(41));
        assert_eq!(std::fs::read(&destination).unwrap(), b"operator data");
    }

    #[test]
    fn ssh_publish_lineage_identity_is_enforced_under_lock() {
        if !shell_commands_available() {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let base_path = temp.path().join("replica.agentfs-generations");
        let gen1_path = base_path.join("0000000000000001-0000000000000001");
        let gen2_path = base_path.join("0000000000000001-0000000000000002");
        std::fs::create_dir_all(&gen1_path).unwrap();
        std::fs::create_dir_all(&gen2_path).unwrap();
        let destination_path = temp.path().join("replica");
        let base = base_path.to_string_lossy().into_owned();
        let destination = destination_path.to_string_lossy().into_owned();
        let gen1 = gen1_path.to_string_lossy().into_owned();
        let gen2 = gen2_path.to_string_lossy().into_owned();
        let temp_link = format!("{destination}.agentfs-link.test");
        let identity =
            "agentfs-volume-id-v1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        assert!(run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen1,
            &temp_link,
            Some(identity),
            false,
        ))
        .status
        .success());
        let missing_identity = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            Some(identity),
            false,
        ));
        assert_eq!(missing_identity.status.code(), Some(48));
        assert_eq!(std::fs::read_link(&destination).unwrap(), gen1_path);

        let adopted = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            Some(identity),
            true,
        ));
        assert!(
            adopted.status.success(),
            "{}",
            String::from_utf8_lossy(&adopted.stderr)
        );
        std::fs::write(gen2_path.join("volume.id"), b"").unwrap();
        let malformed = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            Some(identity),
            true,
        ));
        assert_eq!(malformed.status.code(), Some(48));
        std::fs::write(gen2_path.join("volume.id"), format!("{identity}\n")).unwrap();
        let matching = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            Some(identity),
            false,
        ));
        assert!(
            matching.status.success(),
            "{}",
            String::from_utf8_lossy(&matching.stderr)
        );
        std::fs::write(gen2_path.join("volume.id"), "agentfs-volume-id-v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\n").unwrap();
        let mismatch = run_shell_script(&ssh_publish_script(
            &base,
            &destination,
            &gen2,
            &temp_link,
            Some(identity),
            false,
        ));
        assert_eq!(mismatch.status.code(), Some(48));
    }

    #[test]
    fn ssh_replication_filter_copies_exact_managed_layout() {
        let rsync_version = std::process::Command::new("rsync")
            .arg("--version")
            .output()
            .expect("rsync must be installed for SSH replication filter tests");
        assert!(
            rsync_version.status.success(),
            "rsync --version failed for SSH replication filter tests"
        );
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let destination = temp.path().join("destination");
        for directory in [
            source.join("journal"),
            source.join("manifests"),
            source.join("slabs"),
            source.join("indexes"),
            destination.join("journal"),
            destination.join("slabs"),
        ] {
            std::fs::create_dir_all(&directory).unwrap();
        }
        for (path, bytes) in [
            (source.join("VOLUME"), b"volume".as_slice()),
            (source.join("volume.id"), b"identity".as_slice()),
            (source.join("key.meta"), b"binding".as_slice()),
            (source.join("prune.watermark"), b"7".as_slice()),
            (source.join("capability.key"), b"key".as_slice()),
            (source.join("capability.key.prev"), b"prev".as_slice()),
            (source.join("capability.key.next"), b"next".as_slice()),
            (
                source.join("journal/0000000000000001.journal"),
                b"journal".as_slice(),
            ),
            (
                source.join("manifests/0000000000000001.manifest"),
                b"manifest".as_slice(),
            ),
            (
                source.join("slabs/0000000000000001.slab"),
                b"slab".as_slice(),
            ),
            (source.join("writer.lock"), b"exclude".as_slice()),
            (source.join("snapshot.lock"), b"exclude".as_slice()),
            (source.join("indexes/trigram.bin"), b"exclude".as_slice()),
            (source.join("journal/fragment.tmp"), b"exclude".as_slice()),
        ] {
            std::fs::write(path, bytes).unwrap();
        }
        std::fs::write(source.join("slabs/2.slab"), b"noncanonical").unwrap();
        std::os::unix::fs::symlink(
            source.join("slabs/0000000000000001.slab"),
            source.join("slabs/0000000000000009.slab"),
        )
        .unwrap();
        std::fs::write(
            destination.join("journal/0000000000000002.journal"),
            b"stale",
        )
        .unwrap();
        std::fs::write(destination.join("writer.lock"), b"stale").unwrap();

        let mut command = std::process::Command::new("rsync");
        command
            .arg("-a")
            .arg("--no-links")
            .arg("--delete")
            .arg("--delete-excluded");
        for rule in ssh_replication_rsync_rules(true) {
            command.arg(rule);
        }
        command
            .arg(format!("{}/", source.display()))
            .arg(format!("{}/", destination.display()));
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "rsync failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        for relative in [
            "VOLUME",
            "volume.id",
            "key.meta",
            "prune.watermark",
            "capability.key",
            "capability.key.prev",
            "capability.key.next",
            "journal/0000000000000001.journal",
            "manifests/0000000000000001.manifest",
            "slabs/0000000000000001.slab",
        ] {
            assert!(
                destination.join(relative).is_file(),
                "missing managed file {relative}"
            );
        }
        for relative in [
            "writer.lock",
            "snapshot.lock",
            "indexes/trigram.bin",
            "journal/fragment.tmp",
            "journal/0000000000000002.journal",
            "slabs/2.slab",
            "slabs/0000000000000009.slab",
        ] {
            assert!(
                destination.join(relative).symlink_metadata().is_err(),
                "unmanaged/stale file survived: {relative}"
            );
        }

        let external_destination = temp.path().join("external-destination");
        std::fs::create_dir_all(&external_destination).unwrap();
        let mut command = std::process::Command::new("rsync");
        command
            .arg("-a")
            .arg("--no-links")
            .arg("--delete")
            .arg("--delete-excluded");
        for rule in ssh_replication_rsync_rules(false) {
            command.arg(rule);
        }
        command
            .arg(format!("{}/", source.display()))
            .arg(format!("{}/", external_destination.display()));
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "external rsync failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(external_destination.join("key.meta").is_file());
        assert!(external_destination
            .join("slabs/0000000000000001.slab")
            .is_file());
        for relative in [
            "capability.key",
            "capability.key.prev",
            "capability.key.next",
        ] {
            assert!(
                !external_destination.join(relative).exists(),
                "external-custody replication copied key material: {relative}"
            );
        }
    }
    // ---- crash-consistency fault injection (AGENTFS_ERASURE_FAULT) ----
    //
    // Every fault point dies as kill -9 would, mid-operation, leaving the
    // exact on-disk state a crash leaves. The recursive-child harness
    // re-runs the same test name in a subprocess with the fault armed;
    // the parent then verifies post-crash state and resume convergence.

    fn erasure_fault_fixture(root: &std::path::Path) -> std::path::PathBuf {
        let input = root.join("tree");
        std::fs::create_dir_all(input.join("sub")).unwrap();
        std::fs::write(input.join("a.txt"), b"fault-injection-a".repeat(300)).unwrap();
        let pattern: Vec<u8> = (0..48_000u32).map(|i| (i % 197) as u8).collect();
        std::fs::write(input.join("sub/b.bin"), &pattern).unwrap();
        input
    }

    fn erasure_fault_local_sites(root: &std::path::Path) -> Vec<super::ErasureSite> {
        (0..5)
            .map(|index| super::ErasureSite::Local(root.join(format!("s{index}"))))
            .collect()
    }

    fn erasure_fault_mapped_sites(
        root: &std::path::Path,
    ) -> Vec<Option<(usize, super::ErasureSite)>> {
        (0..5)
            .map(|index| {
                Some((
                    index,
                    super::ErasureSite::Local(root.join(format!("s{index}"))),
                ))
            })
            .collect()
    }

    fn erasure_fault_remote_sites(root: &std::path::Path) -> Option<Vec<super::ErasureSite>> {
        let available = std::process::Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "localhost",
                "true",
            ])
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        available.then(|| {
            (0..5)
                .map(|index| {
                    super::ErasureSite::parse(
                        &format!("localhost:{}", root.join(format!("r{index}")).display()),
                        None,
                        None,
                    )
                    .unwrap()
                })
                .collect()
        })
    }

    /// Mixed site set: indices 0-1 local, 2-4 over real SSH. None when
    /// ssh localhost is unavailable (the test skips).
    fn erasure_fault_mixed_sites(root: &std::path::Path) -> Option<Vec<super::ErasureSite>> {
        erasure_fault_remote_sites(root)?;
        let mut sites: Vec<super::ErasureSite> = (0..2)
            .map(|index| super::ErasureSite::Local(root.join(format!("s{index}"))))
            .collect();
        for index in 2..5 {
            sites.push(
                super::ErasureSite::parse(
                    &format!("localhost:{}", root.join(format!("r{index}")).display()),
                    None,
                    None,
                )
                .unwrap(),
            );
        }
        Some(sites)
    }

    /// Spawn the named test as a child process with extra env vars,
    /// capturing stdout/stderr so the parent can check exit status and
    /// the typed refusal text.
    /// Wait for a child with a hard cap: on timeout the child is killed so a
    /// pathological coordination wait becomes a bounded, diagnosable failure
    /// instead of hanging the suite.
    fn erasure_wait_bounded(
        child: std::process::Child,
        cap: std::time::Duration,
    ) -> std::process::Output {
        let pid = child.id();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watched = done.clone();
        std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + cap;
            while std::time::Instant::now() < deadline {
                if watched.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            if !watched.load(std::sync::atomic::Ordering::SeqCst) {
                let _ = std::process::Command::new("kill")
                    .args(["-9", &pid.to_string()])
                    .status();
            }
        });
        let output = child.wait_with_output().unwrap();
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        output
    }

    fn erasure_spawn_child(
        test_name: &str,
        root: &std::path::Path,
        envs: &[(&str, &str)],
    ) -> std::process::Child {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                format!("tests::{test_name}"),
                "--exact".to_string(),
                "--include-ignored".to_string(),
                "--nocapture".to_string(),
            ])
            .env("AGENTFS_FAULT_CHILD", "1")
            .env("AGENTFS_FAULT_ROOT", root)
            .env("AGENTFS_CHILD_WRITER", "w-unset")
            .env("AGENTFS_CHILD_INPUT", "a")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        for (key, value) in envs {
            command.env(key, value);
        }
        command.spawn().unwrap()
    }

    /// Child arm for the racing-claim tests: spread the input named by
    /// AGENTFS_CHILD_INPUT ("a" = the shared fixture, "b" = the divergent
    /// `other/` tree the parent wrote) as AGENTFS_CHILD_WRITER, exit 0 on
    /// success or 2 with the typed error on stderr.
    fn erasure_coord_child(mixed: bool) -> ! {
        let root = std::path::PathBuf::from(std::env::var("AGENTFS_FAULT_ROOT").unwrap());
        if std::env::var("AGENTFS_CHILD_MODE").ok().as_deref() == Some("prune") {
            // Prune-child arm: run `erasure_prune_sites --apply` so a
            // `prune-mid` fault can kill it inside the deletion loop.
            let freeze_ms: u64 = std::env::var("AGENTFS_CHILD_TTL_MS")
                .ok()
                .and_then(|v| v.replace('_', "").parse().ok())
                .unwrap_or(2_000);
            let sites = erasure_fault_local_sites(&root);
            match super::erasure_prune_sites(&sites, true, freeze_ms) {
                Ok(_) => std::process::exit(0),
                Err(error) => {
                    eprintln!("{error:#}");
                    std::process::exit(2);
                }
            }
        }
        let writer = std::env::var("AGENTFS_CHILD_WRITER").unwrap();
        let input = match std::env::var("AGENTFS_CHILD_INPUT").unwrap().as_str() {
            "b" => root.join("other"),
            "c" => root.join("third"),
            _ => erasure_fault_fixture(&root),
        };
        let sites = if mixed {
            erasure_fault_mixed_sites(&root).expect("ssh localhost required for fault child")
        } else {
            erasure_fault_local_sites(&root)
        };
        let mut opts = erasure_coord_opts(&writer);
        if let Ok(ttl) = std::env::var("AGENTFS_CHILD_TTL_MS") {
            opts.lease_ttl_ms = ttl.replace('_', "").parse().unwrap();
        }
        if let Ok(wait) = std::env::var("AGENTFS_CHILD_WAIT_MS") {
            opts.lease_wait_ms = wait.replace('_', "").parse().unwrap();
        }
        let data: usize = std::env::var("AGENTFS_CHILD_DATA")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3);
        let parity: usize = std::env::var("AGENTFS_CHILD_PARITY")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2);
        match super::erasure_spread_opts(&input, &sites, data, parity, &opts) {
            Ok(_) => std::process::exit(0),
            Err(error) => {
                eprintln!("{error:#}");
                std::process::exit(2);
            }
        }
    }

    /// Seed an expired lease at a known epoch so a normal claimant is
    /// forced to a higher epoch — combined with a floor-blind writer
    /// claiming epoch 1, this deterministically produces the
    /// different-epoch racing-commit interleaving.
    fn erasure_seed_expired_lease(
        root: &std::path::Path,
        sites: &[super::ErasureSite],
        epoch: u64,
    ) {
        let _ = root;
        let stale = super::ErasureLease {
            writer: "w-old".to_string(),
            epoch,
            deadline_unix_ms: 1,
            nonce: 0,
        };
        for site in sites {
            site.write_object_atomic(
                "w-old",
                &super::erasure_lease_rel("w-old"),
                &serde_json::to_vec(&stale).unwrap(),
            )
            .unwrap();
        }
    }

    /// Re-run the named test in a child process with a fault point armed.
    /// The child dies at the fault (exit 137); the parent verifies the
    /// crash state and drives the resume.
    fn erasure_run_faulted_child(
        test_name: &str,
        root: &std::path::Path,
        fault: &str,
    ) -> std::process::ExitStatus {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                format!("tests::{test_name}"),
                "--exact".to_string(),
                "--include-ignored".to_string(),
                "--nocapture".to_string(),
            ])
            .env("AGENTFS_FAULT_CHILD", "1")
            .env("AGENTFS_FAULT_ROOT", root)
            .env("AGENTFS_ERASURE_FAULT", fault)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
    }

    /// Short lease TTL in fault tests: a crashed child holds its lease
    /// until expiry, and the parent's resume must take over quickly.
    fn erasure_fault_opts(writer: &str) -> super::ErasureSpreadOptions {
        super::ErasureSpreadOptions {
            writer: writer.to_string(),
            lease_ttl_ms: 2_000,
            lease_wait_ms: 30_000,
        }
    }

    fn erasure_fault_spread_child(remote: bool) -> ! {
        let root = std::path::PathBuf::from(std::env::var("AGENTFS_FAULT_ROOT").unwrap());
        let input = erasure_fault_fixture(&root);
        let (sites, opts) = if remote {
            // A remote spread's per-site round trips dwarf the short
            // fault TTL — the coordination TTL with extra headroom so
            // the lease survives the spread's own latency under load.
            let opts = super::ErasureSpreadOptions {
                writer: "w-child".to_string(),
                lease_ttl_ms: 60_000,
                lease_wait_ms: 180_000,
            };
            (
                erasure_fault_remote_sites(&root).expect("ssh localhost required for fault child"),
                opts,
            )
        } else {
            (
                erasure_fault_local_sites(&root),
                erasure_fault_opts("w-child"),
            )
        };
        let _ = super::erasure_spread_opts(&input, &sites, 3, 2, &opts);
        std::process::exit(42); // reaching here means the fault never fired
    }

    /// After crash + resume: gather is byte-identical and a further spread
    /// is a verified no-op (zero counted uploads).
    fn erasure_fault_assert_converged(root: &std::path::Path) {
        erasure_fault_assert_converged_to(root, &erasure_fault_fixture(root));
    }

    fn erasure_fault_assert_converged_to(root: &std::path::Path, input: &std::path::Path) {
        let sites = erasure_fault_local_sites(root);
        // First post-crash run is the resume; second must be a no-op.
        // A different writer id: the resume is a true takeover, not the
        // dead writer continuing.
        let resume = erasure_fault_opts("w-resume");
        super::erasure_spread_opts(input, &sites, 3, 2, &resume).unwrap();
        let report = super::erasure_spread_opts(input, &sites, 3, 2, &resume).unwrap();
        assert_eq!(report["objects_uploaded"].as_u64().unwrap(), 0);
        let output = root.join("restored");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(input.join(relative)).unwrap(),
                std::fs::read(output.join(relative)).unwrap(),
                "{relative} must restore byte-identically after crash + resume"
            );
        }
    }

    #[test]
    fn erasure_fault_upload_mid_resume_converges() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let status = erasure_run_faulted_child(
            "erasure_fault_upload_mid_resume_converges",
            temp.path(),
            "upload-mid",
        );
        assert_eq!(status.code(), Some(137), "child must die at upload-mid");

        // The crash leaves a torn staging temp (truncated, never renamed);
        // no partial object is visible under a committed name.
        let dir = temp.path().join("s0/data/a.txt");
        let names: Vec<String> = std::fs::read_dir(&dir)
            .map(|d| {
                d.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            names.iter().any(|n| n.contains(".tmp-")),
            "torn staging temp expected under s0: {names:?}"
        );
        assert_eq!(
            names.iter().filter(|n| n.starts_with("shard-")).count(),
            0,
            "no committed shard may exist before rename: {names:?}"
        );

        // Resume converges; the stale temp is cleaned by the writer.
        let input = erasure_fault_fixture(temp.path());
        super::erasure_spread_opts(
            &input,
            &erasure_fault_local_sites(temp.path()),
            3,
            2,
            &erasure_fault_opts("w-resume"),
        )
        .unwrap();
        let names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            !names.iter().any(|n| n.contains(".tmp-")),
            "stale staging temps must be cleaned on resume: {names:?}"
        );
        erasure_fault_assert_converged(temp.path());
    }

    #[test]
    fn erasure_fault_post_rename_resume_converges() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let status = erasure_run_faulted_child(
            "erasure_fault_post_rename_resume_converges",
            temp.path(),
            "post-rename",
        );
        assert_eq!(status.code(), Some(137));

        // Crash landed after the shard rename but before the manifest:
        // the shard object exists, the manifest does not.
        let dir = temp.path().join("s0/data/a.txt");
        let names: Vec<String> = std::fs::read_dir(&dir)
            .map(|d| {
                d.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        assert_eq!(
            names.iter().filter(|n| n.starts_with("shard-")).count(),
            1,
            "committed shard expected after post-rename crash: {names:?}"
        );
        assert!(!temp.path().join("s0/manifest/a.txt.json").exists());
        erasure_fault_assert_converged(temp.path());
    }

    #[test]
    fn erasure_fault_post_manifest_missing_site_index() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let status = erasure_run_faulted_child(
            "erasure_fault_post_manifest_missing_site_index",
            temp.path(),
            "post-manifest",
        );
        assert_eq!(status.code(), Some(137));

        // Crash landed after a manifest commit but before .site-index
        // markers: an epoch-named manifest exists, no site index marker.
        let manifest_dir = temp.path().join("s0/manifest");
        assert!(std::fs::read_dir(&manifest_dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("a.txt.e")));
        assert!(!temp.path().join("s0/.site-index").exists());

        // Resume converges and rewrites the markers.
        let input = erasure_fault_fixture(temp.path());
        super::erasure_spread_opts(
            &input,
            &erasure_fault_local_sites(temp.path()),
            3,
            2,
            &erasure_fault_opts("w-resume"),
        )
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(temp.path().join("s0/.site-index"))
                .unwrap()
                .trim(),
            "0"
        );
        erasure_fault_assert_converged(temp.path());
    }

    #[test]
    fn erasure_fault_gather_pre_publish_no_partial_output() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            let root = std::path::PathBuf::from(std::env::var("AGENTFS_FAULT_ROOT").unwrap());
            let output = root.join("out");
            let _ = super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output);
            std::process::exit(42);
        }
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        super::erasure_spread_opts(
            &input,
            &erasure_fault_local_sites(temp.path()),
            3,
            2,
            &erasure_fault_opts("w-setup"),
        )
        .unwrap();

        let status = erasure_run_faulted_child(
            "erasure_fault_gather_pre_publish_no_partial_output",
            temp.path(),
            "gather-pre-publish",
        );
        assert_eq!(status.code(), Some(137));

        // No partial file ever appears at the destination path.
        let output = temp.path().join("out");
        if output.exists() {
            let mut strays = Vec::new();
            super::collect_tree_files(&output, &output, &mut strays).unwrap();
            assert!(strays.is_empty(), "no output may be published: {strays:?}");
        }

        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        assert_eq!(
            std::fs::read(input.join("a.txt")).unwrap(),
            std::fs::read(output.join("a.txt")).unwrap()
        );
    }

    #[test]
    fn erasure_fault_severed_ssh_upload_resume_converges() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(true);
        }
        let temp = tempfile::tempdir().unwrap();
        let Some(sites) = erasure_fault_remote_sites(temp.path()) else {
            eprintln!("skipping: ssh localhost unavailable");
            return;
        };
        let input = erasure_fault_fixture(temp.path());
        let status = erasure_run_faulted_child(
            "erasure_fault_severed_ssh_upload_resume_converges",
            temp.path(),
            "upload-mid",
        );
        assert_eq!(status.code(), Some(137), "child must die mid-remote-upload");

        // Resume over SSH converges; stale remote .upload-* temps are
        // removed by the next upload into that directory.
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_coord_opts("w-resume")).unwrap();
        let leftover = ["r0", "r1", "r2", "r3", "r4"]
            .iter()
            .flat_map(|site| {
                let dir = temp.path().join(site).join("data/a.txt");
                std::fs::read_dir(&dir)
                    .map(|d| {
                        d.flatten()
                            .map(|e| e.file_name().to_string_lossy().into_owned())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            })
            .filter(|name| name.starts_with(".upload-"))
            .count();
        assert_eq!(leftover, 0, "remote .upload-* temps must be cleaned");

        let mapped: Vec<Option<(usize, super::ErasureSite)>> = (0..5)
            .map(|index| {
                Some((
                    index,
                    super::ErasureSite::parse(
                        &format!(
                            "localhost:{}",
                            temp.path().join(format!("r{index}")).display()
                        ),
                        None,
                        None,
                    )
                    .unwrap(),
                ))
            })
            .collect();
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&mapped, &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(input.join(relative)).unwrap(),
                std::fs::read(output.join(relative)).unwrap()
            );
        }
    }

    #[test]
    fn erasure_stale_temps_ignored_and_cleaned() {
        use super::erasure_gather_sites;
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());

        // Pre-seed a first spread so stale temps sit beside live objects.
        let opts = super::ErasureSpreadOptions {
            writer: "w-stale".to_string(),
            lease_ttl_ms: 2_000,
            lease_wait_ms: 30_000,
        };
        super::erasure_spread_opts(&input, &sites, 3, 2, &opts).unwrap();

        // Simulate an interrupted upload on s0: committed shard + manifest
        // gone, a foreign-PID staging temp and a remote-style .upload-*
        // stray left behind. The resuming writer must clean the .tmp-
        // form; .upload-* belongs to the remote writer's namespace and is
        // left untouched but ignored.
        let dir = temp.path().join("s0/data/a.txt");
        let committed = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .find(|n| n.starts_with("shard-"))
            .unwrap();
        std::fs::remove_file(dir.join(&committed)).unwrap();
        let manifest_name = std::fs::read_dir(temp.path().join("s0/manifest"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .find(|n| n.starts_with("a.txt"))
            .unwrap();
        std::fs::remove_file(temp.path().join("s0/manifest").join(manifest_name)).unwrap();
        std::fs::write(dir.join(format!(".{committed}.tmp-99999999")), b"torn").unwrap();
        std::fs::write(dir.join(".upload-99999999"), b"torn-remote").unwrap();
        super::erasure_spread_opts(&input, &sites, 3, 2, &opts).unwrap();
        let names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            !names.iter().any(|n| n.contains(".tmp-")),
            "stale staging temps must be cleaned: {names:?}"
        );
        // The .upload-* stray is ignored rather than deleted: only the
        // remote writer that owns that namespace may clean it.
        assert!(names.iter().any(|n| n == ".upload-99999999"));
        // Live shards untouched.
        assert!(names.iter().any(|n| n.starts_with("shard-000-")));

        let output = temp.path().join("restored");
        erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        assert_eq!(
            std::fs::read(input.join("a.txt")).unwrap(),
            std::fs::read(output.join("a.txt")).unwrap()
        );
    }

    #[test]
    fn erasure_manifest_v1_layout_still_reads() {
        use super::{erasure_gather_sites, ErasureSite};
        let temp = tempfile::tempdir().unwrap();
        // Craft the v1 site layout directly: shard-NNN.bin names and a
        // manifest without shard_digests.
        let payload = b"version-one-manifest".repeat(500);
        let coded = agentfs::erasure_encode(&payload, 3, 2).unwrap();
        let manifest = serde_json::json!({
            "version": 1,
            "data": 3,
            "parity": 2,
            "original_len": coded.original_len,
            "blake3": blake3::hash(&payload).to_hex().to_string(),
            "shard_len": coded.shards.first().map(Vec::len).unwrap_or(0),
        });
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
        for (index, shard) in coded.shards.iter().enumerate() {
            let site = temp.path().join(format!("v{index}"));
            std::fs::create_dir_all(site.join("data/f.txt")).unwrap();
            std::fs::create_dir_all(site.join("manifest")).unwrap();
            std::fs::write(site.join(format!("data/f.txt/shard-{index:03}.bin")), shard).unwrap();
            std::fs::write(site.join("manifest/f.txt.json"), &manifest_bytes).unwrap();
        }
        let mapped: Vec<Option<(usize, ErasureSite)>> = (0..5)
            .map(|index| {
                Some((
                    index,
                    ErasureSite::Local(temp.path().join(format!("v{index}"))),
                ))
            })
            .collect();
        let output = temp.path().join("restored");
        erasure_gather_sites(&mapped, &output).unwrap();
        assert_eq!(std::fs::read(output.join("f.txt")).unwrap(), payload);
    }

    /// Mixed-fault soak: cycles every fault point through real faulted
    /// children, resuming after each and asserting convergence. Ignored
    /// by default; run with `forge test -- --ignored erasure_fault_soak`.
    #[test]
    #[ignore = "long-running fault soak"]
    fn erasure_fault_soak() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        let faults = [
            "upload-mid",
            "post-rename",
            "post-manifest",
            "pre-intent",
            "intent-publish",
            "intent-settle",
            "pre-commit",
            "confirm-pre",
            "confirm-mid",
        ];
        for round in 0..16u64 {
            let temp = tempfile::tempdir().unwrap();
            let fault = faults[(round % faults.len() as u64) as usize];
            let status = erasure_run_faulted_child("erasure_fault_soak", temp.path(), fault);
            assert_eq!(status.code(), Some(137), "round {round} ({fault})");
            erasure_fault_assert_converged(temp.path());
        }
    }
    // ---- writer coordination: lease, fencing epoch, takeover, zombies ----

    fn erasure_coord_opts(writer: &str) -> super::ErasureSpreadOptions {
        super::ErasureSpreadOptions {
            writer: writer.to_string(),
            // 60s: nonce-guarded renewals cost a read+write per site, so a
            // single arbitration pass on SSH sites can exceed 30s under
            // load — a 30s TTL would lapse inside the pass that is trying
            // to renew it.
            lease_ttl_ms: 60_000,
            lease_wait_ms: 180_000,
        }
    }

    #[test]
    fn erasure_concurrent_same_content_converges() {
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let root = temp.path().to_path_buf();
        let run = |writer: &'static str| {
            let input = input.clone();
            let root = root.clone();
            std::thread::spawn(move || {
                let sites: Vec<super::ErasureSite> = (0..5)
                    .map(|i| super::ErasureSite::Local(root.join(format!("s{i}"))))
                    .collect();
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_coord_opts(writer))
            })
        };
        let a = run("w-alpha");
        let b = run("w-beta");
        // Both writers converge: the loser waited out the lease, then
        // adopted the winner's identical manifests.
        a.join().unwrap().unwrap();
        b.join().unwrap().unwrap();
        erasure_fault_assert_converged(temp.path());
    }

    #[test]
    fn erasure_concurrent_divergent_writers_one_winner() {
        let temp = tempfile::tempdir().unwrap();
        let input_a = erasure_fault_fixture(temp.path());
        let input_b = temp.path().join("other");
        std::fs::create_dir_all(&input_b).unwrap();
        std::fs::write(input_b.join("a.txt"), b"completely-different".repeat(300)).unwrap();
        let root = temp.path().to_path_buf();
        let run = |writer: &'static str, input: std::path::PathBuf| {
            let root = root.clone();
            std::thread::spawn(move || {
                let sites: Vec<super::ErasureSite> = (0..5)
                    .map(|i| super::ErasureSite::Local(root.join(format!("s{i}"))))
                    .collect();
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_coord_opts(writer))
            })
        };
        let a = run("w-alpha", input_a.clone());
        let b = run("w-beta", input_b.clone());
        let results = [a.join().unwrap(), b.join().unwrap()];
        let winners = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(winners, 1, "exactly one divergent writer may commit");
        let refusal = results.iter().find_map(|r| r.as_ref().err()).unwrap();
        let site_error = refusal.downcast_ref::<super::ErasureSiteError>().unwrap();
        // The loser is refused — either serialized out by the lease or by
        // the manifest divergence check once the winner's epoch commits.
        assert!(matches!(
            site_error.kind,
            super::ErasureSiteErrorKind::Divergent
                | super::ErasureSiteErrorKind::LeaseContended
                | super::ErasureSiteErrorKind::Fenced
        ));
        // The winner is whichever writer held the lease; the gathered
        // tree must equal the winner's input exactly — no mixed
        // generation, no extra files.
        let winner_input = if results[0].is_ok() {
            &input_a
        } else {
            &input_b
        };
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        let mut expected = Vec::new();
        super::collect_tree_files(winner_input, winner_input, &mut expected).unwrap();
        let mut actual = Vec::new();
        super::collect_tree_files(&output, &output, &mut actual).unwrap();
        assert_eq!(
            expected.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            actual.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            "gathered tree must contain exactly the winner's files"
        );
        for (rel, _) in &expected {
            assert_eq!(
                std::fs::read(winner_input.join(rel)).unwrap(),
                std::fs::read(output.join(rel)).unwrap(),
                "{rel} must restore byte-identically"
            );
        }
    }

    #[test]
    fn erasure_gather_during_live_spread_sees_committed_snapshot() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            // `-slow` pauses rather than kills: the child finishes its
            // spread and exits 0.
            let root = std::path::PathBuf::from(std::env::var("AGENTFS_FAULT_ROOT").unwrap());
            let input = erasure_fault_fixture(&root);
            let sites = erasure_fault_local_sites(&root);
            let _ =
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_coord_opts("w-child"));
            std::process::exit(0);
        }
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        // Child spreads with a 1.5s pause after every manifest commit —
        // a wide deterministic window where a.txt is committed on fewer
        // than data sites.
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "tests::erasure_gather_during_live_spread_sees_committed_snapshot",
                "--exact",
                "--include-ignored",
                "--nocapture",
            ])
            .env("AGENTFS_FAULT_CHILD", "1")
            .env("AGENTFS_FAULT_ROOT", temp.path())
            .env("AGENTFS_ERASURE_FAULT", "post-manifest-slow")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        // Wait until the first manifest lands on s0 (at most one site can
        // have it while the child sleeps between commits).
        let first = temp.path().join("s0/manifest");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while std::time::Instant::now() < deadline {
            let committed = std::fs::read_dir(&first)
                .map(|d| {
                    d.flatten()
                        .any(|e| e.file_name().to_string_lossy().starts_with("a.txt.e"))
                })
                .unwrap_or(false);
            if committed {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        let output = temp.path().join("restored-mid");
        let report = super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output);
        if let Ok(report) = report {
            // Every file gather produced must be whole and byte-identical
            // to the input — a partial or mixed-generation file is never
            // published. Files whose manifest has not reached quorum are
            // skipped (counted in files_incomplete).
            for relative in ["a.txt", "sub/b.bin"] {
                let path = output.join(relative);
                if path.exists() {
                    assert_eq!(
                        std::fs::read(&path).unwrap(),
                        std::fs::read(input.join(relative)).unwrap(),
                        "a published file is always complete"
                    );
                }
            }
            let mut strays = Vec::new();
            super::collect_tree_files(&output, &output, &mut strays).unwrap();
            assert!(
                strays
                    .iter()
                    .all(|(rel, _)| rel == "a.txt" || rel == "sub/b.bin"),
                "no unexpected files published: {strays:?}"
            );
            let _ = report;
        }
        let status = child.wait().unwrap();
        assert_eq!(status.code(), Some(0), "slow child completes its spread");
        // After the spread, a gather restores the complete tree.
        let output = temp.path().join("restored-final");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(output.join(relative)).unwrap(),
                std::fs::read(input.join(relative)).unwrap()
            );
        }
    }

    #[test]
    fn erasure_concurrent_mixed_sites_same_content_converges() {
        let temp = tempfile::tempdir().unwrap();
        let Some(_) = erasure_fault_remote_sites(temp.path()) else {
            eprintln!("skipping: ssh localhost unavailable");
            return;
        };
        let input = erasure_fault_fixture(temp.path());
        let root = temp.path().to_path_buf();
        // Mixed set: sites 0-1 local, sites 2-4 over real SSH.
        let make_sites = |root: &std::path::Path| -> Vec<super::ErasureSite> {
            let mut sites: Vec<super::ErasureSite> = (0..2)
                .map(|i| super::ErasureSite::Local(root.join(format!("s{i}"))))
                .collect();
            for i in 2..5 {
                sites.push(
                    super::ErasureSite::parse(
                        &format!("localhost:{}", root.join(format!("r{i}")).display()),
                        None,
                        None,
                    )
                    .unwrap(),
                );
            }
            sites
        };
        let run = |writer: &'static str| {
            let input = input.clone();
            let root = root.clone();
            std::thread::spawn(move || {
                super::erasure_spread_opts(
                    &input,
                    &make_sites(&root),
                    3,
                    2,
                    &erasure_coord_opts(writer),
                )
            })
        };
        let a = run("w-alpha");
        let b = run("w-beta");
        // Same-content race: at least one writer must converge; the
        // loser may also converge (adopt) or refuse typed once its
        // bounded wait expires against the winner's live lease —
        // LeaseContended is the lawful outcome, not a failure.
        let outcomes = [a.join().unwrap(), b.join().unwrap()];
        assert!(
            outcomes.iter().any(|result| result.is_ok()),
            "same-content race must converge at least one writer: {outcomes:?}"
        );
        for result in &outcomes {
            if let Err(error) = result {
                assert!(
                    erasure_is_typed_refusal(&format!("{error:#}")),
                    "loser must refuse typed: {error:#}"
                );
            }
        }
        let mapped: Vec<Option<(usize, super::ErasureSite)>> = make_sites(temp.path())
            .into_iter()
            .enumerate()
            .map(|(index, site)| Some((index, site)))
            .collect();
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&mapped, &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(input.join(relative)).unwrap(),
                std::fs::read(output.join(relative)).unwrap()
            );
        }
    }

    #[test]
    fn erasure_concurrent_mixed_sites_divergent_one_winner() {
        let temp = tempfile::tempdir().unwrap();
        let Some(_) = erasure_fault_remote_sites(temp.path()) else {
            eprintln!("skipping: ssh localhost unavailable");
            return;
        };
        let input_a = erasure_fault_fixture(temp.path());
        let input_b = temp.path().join("other");
        std::fs::create_dir_all(&input_b).unwrap();
        std::fs::write(input_b.join("a.txt"), b"completely-different".repeat(300)).unwrap();
        let root = temp.path().to_path_buf();
        let make_sites = |root: &std::path::Path| -> Vec<super::ErasureSite> {
            let mut sites: Vec<super::ErasureSite> = (0..2)
                .map(|i| super::ErasureSite::Local(root.join(format!("s{i}"))))
                .collect();
            for i in 2..5 {
                sites.push(
                    super::ErasureSite::parse(
                        &format!("localhost:{}", root.join(format!("r{i}")).display()),
                        None,
                        None,
                    )
                    .unwrap(),
                );
            }
            sites
        };
        let run = |writer: &'static str, input: std::path::PathBuf| {
            let root = root.clone();
            std::thread::spawn(move || {
                super::erasure_spread_opts(
                    &input,
                    &make_sites(&root),
                    3,
                    2,
                    &erasure_coord_opts(writer),
                )
            })
        };
        let a = run("w-alpha", input_a.clone());
        let b = run("w-beta", input_b.clone());
        let results = [a.join().unwrap(), b.join().unwrap()];
        let winners = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(winners, 1, "exactly one divergent writer may commit");
        let refusal = results.iter().find_map(|r| r.as_ref().err()).unwrap();
        let site_error = refusal.downcast_ref::<super::ErasureSiteError>().unwrap();
        assert!(matches!(
            site_error.kind,
            super::ErasureSiteErrorKind::Divergent
                | super::ErasureSiteErrorKind::LeaseContended
                | super::ErasureSiteErrorKind::Fenced
        ));
        let winner_input = if results[0].is_ok() {
            &input_a
        } else {
            &input_b
        };
        let mapped: Vec<Option<(usize, super::ErasureSite)>> = make_sites(temp.path())
            .into_iter()
            .enumerate()
            .map(|(index, site)| Some((index, site)))
            .collect();
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&mapped, &output).unwrap();
        let mut expected = Vec::new();
        super::collect_tree_files(winner_input, winner_input, &mut expected).unwrap();
        let mut actual = Vec::new();
        super::collect_tree_files(&output, &output, &mut actual).unwrap();
        assert_eq!(
            expected.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            actual.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            "gathered tree must contain exactly the winner's files"
        );
        for (rel, _) in &expected {
            assert_eq!(
                std::fs::read(winner_input.join(rel)).unwrap(),
                std::fs::read(output.join(rel)).unwrap(),
                "{rel} must restore byte-identically"
            );
        }
    }

    #[test]
    fn erasure_zombie_late_commit_is_inert() {
        // A writer holding fencing token epoch 9 commits a file; a zombie
        // writer (crashed, presumed dead, resumed with stale token epoch
        // 8) then commits a DIVERGENT manifest for the same file under
        // its own epoch-8 name. Gather must still resolve to the epoch-9
        // winner — the late write can never overwrite because epochs and
        // writers are names, not mutable slots.
        use super::erasure_gather_sites;
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        // Seed an expired epoch-8 lease so the winner claims epoch 9.
        let stale = super::ErasureLease {
            writer: "w-zombie".to_string(),
            epoch: 8,
            deadline_unix_ms: 1,
            nonce: 0,
        };
        for site in &sites {
            site.write_object_atomic(
                "w-zombie",
                &super::erasure_lease_rel("w-zombie"),
                &serde_json::to_vec(&stale).unwrap(),
            )
            .unwrap();
        }
        let opts = super::ErasureSpreadOptions {
            writer: "w-winner".to_string(),
            lease_ttl_ms: 2_000,
            lease_wait_ms: 20_000,
        };
        let report = super::erasure_spread_opts(&input, &sites, 3, 2, &opts).unwrap();
        assert_eq!(report["epoch"].as_u64().unwrap(), 9);

        // The zombie's late commit: a divergent manifest at its stale
        // epoch under its own writer name — exactly what a stale-token
        // commit writes — on EVERY site, quorum and all.
        let zombie_manifest = serde_json::json!({
            "version": 1, "data": 3, "parity": 2,
            "original_len": 6, "blake3": "deadbeef".repeat(8),
            "shard_len": 2, "shard_digests": ["00", "11", "22", "33", "44"],
            "path": "a.txt", "writer": "w-zombie", "epoch": 8,
        });
        for site_dir in (0..5).map(|i| temp.path().join(format!("s{i}"))) {
            std::fs::write(
                site_dir.join("manifest/a.txt.e8.w-zombie.json"),
                serde_json::to_vec_pretty(&zombie_manifest).unwrap(),
            )
            .unwrap();
        }
        // Gathering still yields the winner's committed content; the
        // zombie manifest is shadowed and reported, never used.
        let output = temp.path().join("restored");
        erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        assert_eq!(
            std::fs::read(output.join("a.txt")).unwrap(),
            std::fs::read(input.join("a.txt")).unwrap()
        );
        assert_eq!(
            std::fs::read(output.join("sub/b.bin")).unwrap(),
            std::fs::read(input.join("sub/b.bin")).unwrap()
        );
    }

    #[test]
    fn erasure_blind_divergent_race_one_winner() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let input_a = erasure_fault_fixture(temp.path());
        let input_b = temp.path().join("other");
        std::fs::create_dir_all(&input_b).unwrap();
        std::fs::write(input_b.join("a.txt"), b"completely-different".repeat(300)).unwrap();
        // Seed an expired epoch-4 lease: the honest writer claims epoch
        // 5 while the floor-blind writer claims epoch 1 — a deterministic
        // different-epoch racing-commit interleaving, the exact residual
        // case.
        let sites = erasure_fault_local_sites(temp.path());
        erasure_seed_expired_lease(temp.path(), &sites, 4);
        let a = erasure_spawn_child(
            "erasure_blind_divergent_race_one_winner",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
            ],
        );
        let b = erasure_spawn_child(
            "erasure_blind_divergent_race_one_winner",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_ERASURE_FAULT", "claim-floor-blind"),
            ],
        );
        let a = a.wait_with_output().unwrap();
        let b = b.wait_with_output().unwrap();
        let outcomes = [a, b];
        let oks = outcomes.iter().filter(|o| o.status.success()).count();
        assert_eq!(
            oks, 1,
            "exactly one divergent writer may report success: {outcomes:?}"
        );
        let loser = outcomes.iter().find(|o| !o.status.success()).unwrap();
        let stderr = String::from_utf8_lossy(&loser.stderr);
        assert!(
            stderr.contains("(Divergent)")
                || stderr.contains("(Fenced)")
                || stderr.contains("(LeaseContended)"),
            "loser must carry a typed refusal, got: {stderr}"
        );
        // Gather must return exactly the successful writer's tree.
        let winner_input = if outcomes[0].status.success() {
            &input_a
        } else {
            &input_b
        };
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        let mut expected = Vec::new();
        super::collect_tree_files(winner_input, winner_input, &mut expected).unwrap();
        let mut actual = Vec::new();
        super::collect_tree_files(&output, &output, &mut actual).unwrap();
        assert_eq!(
            expected.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            actual.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            "gathered tree must contain exactly the winner's files"
        );
        for (rel, _) in &expected {
            assert_eq!(
                std::fs::read(winner_input.join(rel)).unwrap(),
                std::fs::read(output.join(rel)).unwrap(),
                "{rel} must restore byte-identically"
            );
        }
    }

    #[test]
    fn erasure_blind_same_content_race_converges() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        erasure_seed_expired_lease(temp.path(), &sites, 4);
        let a = erasure_spawn_child(
            "erasure_blind_same_content_race_converges",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
            ],
        );
        let b = erasure_spawn_child(
            "erasure_blind_same_content_race_converges",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_ERASURE_FAULT", "claim-floor-blind"),
            ],
        );
        let a = a.wait_with_output().unwrap();
        let b = b.wait_with_output().unwrap();
        assert!(
            a.status.success() && b.status.success(),
            "same-content racing writers must both converge: {:?} / {:?}",
            String::from_utf8_lossy(&a.stderr),
            String::from_utf8_lossy(&b.stderr)
        );
        // Byte-identical gather and a verified no-op re-run.
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(input.join(relative)).unwrap(),
                std::fs::read(output.join(relative)).unwrap()
            );
        }
        let report = super::erasure_spread_opts(
            &input,
            &erasure_fault_local_sites(temp.path()),
            3,
            2,
            &erasure_fault_opts("w-verify"),
        )
        .unwrap();
        assert_eq!(report["objects_uploaded"].as_u64().unwrap(), 0);
    }

    #[test]
    fn erasure_blind_divergent_race_mixed_sites_one_winner() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(true);
        }
        let temp = tempfile::tempdir().unwrap();
        let Some(sites) = erasure_fault_mixed_sites(temp.path()) else {
            eprintln!("skipping: ssh localhost unavailable");
            return;
        };
        let input_a = erasure_fault_fixture(temp.path());
        let input_b = temp.path().join("other");
        std::fs::create_dir_all(&input_b).unwrap();
        std::fs::write(input_b.join("a.txt"), b"completely-different".repeat(300)).unwrap();
        erasure_seed_expired_lease(temp.path(), &sites, 4);
        let a = erasure_spawn_child(
            "erasure_blind_divergent_race_mixed_sites_one_winner",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
            ],
        );
        let b = erasure_spawn_child(
            "erasure_blind_divergent_race_mixed_sites_one_winner",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_ERASURE_FAULT", "claim-floor-blind"),
            ],
        );
        let a = a.wait_with_output().unwrap();
        let b = b.wait_with_output().unwrap();
        let outcomes = [a, b];
        let oks = outcomes.iter().filter(|o| o.status.success()).count();
        assert_eq!(
            oks, 1,
            "exactly one divergent writer may report success: {outcomes:?}"
        );
        let loser = outcomes.iter().find(|o| !o.status.success()).unwrap();
        let stderr = String::from_utf8_lossy(&loser.stderr);
        assert!(
            stderr.contains("(Divergent)")
                || stderr.contains("(Fenced)")
                || stderr.contains("(LeaseContended)"),
            "loser must carry a typed refusal, got: {stderr}"
        );
        let winner_input = if outcomes[0].status.success() {
            &input_a
        } else {
            &input_b
        };
        let mapped: Vec<Option<(usize, super::ErasureSite)>> =
            erasure_fault_mixed_sites(temp.path())
                .unwrap()
                .into_iter()
                .enumerate()
                .map(|(index, site)| Some((index, site)))
                .collect();
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&mapped, &output).unwrap();
        let mut expected = Vec::new();
        super::collect_tree_files(winner_input, winner_input, &mut expected).unwrap();
        let mut actual = Vec::new();
        super::collect_tree_files(&output, &output, &mut actual).unwrap();
        assert_eq!(
            expected.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            actual.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            "gathered tree must contain exactly the winner's files"
        );
        for (rel, _) in &expected {
            assert_eq!(
                std::fs::read(winner_input.join(rel)).unwrap(),
                std::fs::read(output.join(rel)).unwrap(),
                "{rel} must restore byte-identically"
            );
        }
    }

    #[test]
    fn erasure_fault_confirm_pre_takeover_converges() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let status = erasure_run_faulted_child(
            "erasure_fault_confirm_pre_takeover_converges",
            temp.path(),
            "confirm-pre",
        );
        assert_eq!(status.code(), Some(137));
        // The child committed every manifest and died entering confirm:
        // the resuming writer takes over at a higher epoch, adopts the
        // identical committed generation, and converges.
        erasure_fault_assert_converged(temp.path());
    }

    /// Craft a divergent manifest + its site object for injection:
    /// epoch `epoch`, writer `writer`, rel `relative`, fake digests.
    fn erasure_craft_manifest_object(
        site: &super::ErasureSite,
        writer: &str,
        relative: &str,
        epoch: u64,
        content: &[u8],
    ) {
        let manifest = super::ErasureManifest {
            version: 1,
            data: 3,
            parity: 2,
            original_len: content.len() as u64,
            blake3: blake3::hash(content).to_hex().to_string(),
            shard_len: content.len(),
            shard_digests: (0..5)
                .map(|i| {
                    blake3::hash(&[content, &[i as u8]].concat())
                        .to_hex()
                        .to_string()
                })
                .collect(),
            path: Some(relative.to_string()),
            writer: Some(writer.to_string()),
            epoch: Some(epoch),
        };
        site.write_object_atomic(
            writer,
            &super::erasure_site_manifest_rel(relative, epoch, writer),
            &serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
    }

    fn erasure_craft_intent_object(
        site: &super::ErasureSite,
        writer: &str,
        epoch: u64,
        deadline_unix_ms: u64,
        files: &[(&str, serde_json::Value)],
    ) {
        let intent = super::ErasureIntent {
            writer: writer.to_string(),
            epoch,
            deadline_unix_ms,
            nonce: 0,
            files: files
                .iter()
                .map(|(rel, key)| (rel.to_string(), key.clone()))
                .collect(),
        };
        site.write_object_atomic(
            writer,
            &super::erasure_intent_rel(epoch, writer),
            &serde_json::to_vec(&intent).unwrap(),
        )
        .unwrap();
    }

    /// Publish a writer's own claim evidence (lease + epoch holder) on
    /// every site, the way a real claim would — the visibility
    /// self-check rightly refuses when it cannot see it.
    fn erasure_publish_own_claim(sites: &[super::ErasureSite], lease: &super::ErasureLease) {
        for site in sites {
            site.write_object_atomic(
                &lease.writer,
                &super::erasure_lease_rel(&lease.writer),
                &serde_json::to_vec(lease).unwrap(),
            )
            .unwrap();
            site.create_object_new(
                &super::erasure_holder_rel(lease.epoch),
                &serde_json::to_vec(&serde_json::json!({
                    "writer": lease.writer,
                    "epoch": lease.epoch,
                    "nonce": lease.nonce,
                }))
                .unwrap(),
            )
            .unwrap();
        }
    }

    /// Directly drive `erasure_confirm_commit` against crafted site
    /// states — deterministic partial-visibility interleavings without
    /// relying on timing.
    #[test]
    fn erasure_confirm_partial_visibility() {
        let temp = tempfile::tempdir().unwrap();
        let sites = erasure_fault_local_sites(temp.path());
        let mut lease = super::ErasureLease {
            writer: "w-mine".to_string(),
            epoch: 5,
            deadline_unix_ms: super::erasure_now_unix_ms() + 60_000,
            nonce: 0x5eed,
        };
        let our_manifest = super::ErasureManifest {
            version: 1,
            data: 3,
            parity: 2,
            original_len: 4,
            blake3: blake3::hash(b"ours").to_hex().to_string(),
            shard_len: 4,
            shard_digests: (0..5)
                .map(|i| {
                    blake3::hash(&[b"ours".as_slice(), &[i]].concat())
                        .to_hex()
                        .to_string()
                })
                .collect(),
            path: Some("a.txt".to_string()),
            writer: Some("w-mine".to_string()),
            epoch: Some(5),
        };
        let our_key = super::erasure_manifest_key(&our_manifest);
        let planned = vec![("a.txt".to_string(), our_key.clone())];
        let opts = super::ErasureSpreadOptions {
            writer: "w-mine".to_string(),
            lease_ttl_ms: 2_000,
            lease_wait_ms: 10_000,
        };
        erasure_publish_own_claim(&sites, &lease);
        // The confirm's own-evidence check requires this generation's
        // manifest to be represented on every site — commit it as the
        // real spread would have.
        for site in &sites {
            site.write_object_atomic(
                "w-mine",
                &super::erasure_site_manifest_rel("a.txt", 5, "w-mine"),
                &serde_json::to_vec_pretty(&our_manifest).unwrap(),
            )
            .unwrap();
        }
        let mut tracker = super::DeadlineTracker::new(opts.lease_ttl_ms);
        let mut floors = vec![0u64; sites.len()];

        // Each crafted-state removal below models a *fresh* spread
        // looking at the site — a live writer's floor must never drop,
        // but a new observer legitimately starts from what it sees.
        // (i) senior divergent manifest on 1 of 5 sites -> Divergent.
        erasure_craft_manifest_object(&sites[0], "w-senior", "a.txt", 9, b"theirs");
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("(Divergent)"), "{err:#}");
        sites[0]
            .remove_object("manifest/a.txt.e9.w-senior.json")
            .unwrap();

        // (ii) senior divergent manifest on 2 of 5 sites -> Divergent.
        for site in &sites[..2] {
            erasure_craft_manifest_object(site, "w-senior", "a.txt", 9, b"theirs");
        }
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("(Divergent)"), "{err:#}");
        for site in &sites[..2] {
            site.remove_object("manifest/a.txt.e9.w-senior.json")
                .unwrap();
            floors = vec![0u64; sites.len()];
        }

        // (iii) live senior intent with a divergent key on 1 site ->
        // refused before any manifest of theirs exists.
        let now = super::erasure_now_unix_ms();
        erasure_craft_intent_object(
            &sites[0],
            "w-senior",
            9,
            now + 60_000,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("(Divergent)"), "{err:#}");
        sites[0].remove_object("intent-e9.w-senior.json").unwrap();
        floors = vec![0u64; sites.len()];

        // (iv) expired senior divergent intent -> proven dead by the
        // ratchet rule after a freeze window, then ignored -> clean.
        // (Under clock skew a deadline in our past can still belong to
        // a live writer; the freeze observation is what makes ignoring
        // it safe.) A distinct writer name: reusing (name, epoch) after
        // a removal would itself look like a ratchet.
        erasure_craft_intent_object(
            &sites[0],
            "w-old",
            9,
            1,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .expect("expired intent must not block");
        sites[0].remove_object("intent-e9.w-old.json").unwrap();
        floors = vec![0u64; sites.len()];

        // (v) identical-key live senior intent that expires shortly:
        // the wait resolves to a clean pass.
        erasure_craft_intent_object(&sites[1], "w-same", 9, now + 900, &[("a.txt", our_key)]);
        super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .expect("identical-content senior intent resolves to a clean pass");
        sites[1].remove_object("intent-e9.w-same.json").unwrap();
        floors = vec![0u64; sites.len()];

        // (vi) a higher-epoch lease that keeps ratcheting — a genuinely
        // live writer (a static far-future deadline is now provably dead
        // once frozen) — blocks the wait until the bound -> Fenced.
        // Write the initial lease before spawning the renewer: local
        // staging temps are named by object+pid only, so two in-process
        // writes of the same object race the rename if concurrent.
        let contending = super::ErasureLease {
            writer: "w-senior".to_string(),
            epoch: 9,
            deadline_unix_ms: super::erasure_now_unix_ms() + 60_000,
            nonce: 9,
        };
        sites[2]
            .write_object_atomic(
                "w-senior",
                &super::erasure_lease_rel("w-senior"),
                &serde_json::to_vec(&contending).unwrap(),
            )
            .unwrap();
        let ratchet_root = temp.path().to_path_buf();
        let keep_ratcheting = std::thread::spawn(move || {
            for tick in 0..40u64 {
                let renewed = super::ErasureLease {
                    writer: "w-senior".to_string(),
                    epoch: 9,
                    deadline_unix_ms: super::erasure_now_unix_ms() + 60_000 + tick,
                    nonce: 9,
                };
                let site = super::ErasureSite::Local(ratchet_root.join("s2"));
                let _ = site.write_object_atomic(
                    "w-senior",
                    &super::erasure_lease_rel("w-senior"),
                    &serde_json::to_vec(&renewed).unwrap(),
                );
                std::thread::sleep(std::time::Duration::from_millis(300));
            }
        });
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        keep_ratcheting.join().unwrap();
        assert!(format!("{err:#}").contains("(Fenced)"), "{err:#}");
    }

    /// A senior divergent manifest that lands *between* the two confirm
    /// passes — the exact tail window — is caught by the deciding pass.
    #[test]
    fn erasure_confirm_gap_manifest_caught() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        erasure_fault_fixture(temp.path());
        let child = erasure_spawn_child(
            "erasure_confirm_gap_manifest_caught",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
            ],
        );
        let manifest_dir = temp.path().join("s0/manifest");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while std::time::Instant::now() < deadline {
            if std::fs::read_dir(&manifest_dir)
                .map(|d| {
                    d.flatten()
                        .any(|e| e.file_name().to_string_lossy().starts_with("a.txt.e"))
                })
                .unwrap_or(false)
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        let sites = erasure_fault_local_sites(temp.path());
        // Corroborated senior evidence: a sub-quorum manifest plant is
        // inert by design — the injection needs a quorum of sites to
        // certify history.
        for site in &sites[..3] {
            erasure_craft_manifest_object(site, "w-senior", "a.txt", 9, b"injected");
        }
        let output = child.wait_with_output().unwrap();
        assert!(!output.status.success(), "child must not report success");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("(Divergent)")
                || stderr.contains("(Fenced)")
                || stderr.contains("(LeaseContended)"),
            "child must carry a typed refusal, got: {stderr}"
        );
    }

    /// Three divergent writers — one blind, two honest — racing the
    /// same claim window: exactly one Ok, two typed refusals.
    #[test]
    fn erasure_three_writer_race_one_winner() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let input_a = erasure_fault_fixture(temp.path());
        for (name, bytes) in [
            ("other", b"second".repeat(200)),
            ("third", b"third".repeat(200)),
        ] {
            let dir = temp.path().join(name);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("a.txt"), bytes).unwrap();
        }
        let input_b = temp.path().join("other");
        let input_c = temp.path().join("third");
        let sites = erasure_fault_local_sites(temp.path());
        erasure_seed_expired_lease(temp.path(), &sites, 4);
        let name = "erasure_three_writer_race_one_winner";
        let a = erasure_spawn_child(
            name,
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
            ],
        );
        let b = erasure_spawn_child(
            name,
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_ERASURE_FAULT", "claim-floor-blind"),
            ],
        );
        let c = erasure_spawn_child(
            name,
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-gamma"),
                ("AGENTFS_CHILD_INPUT", "c"),
            ],
        );
        let outcomes = [
            a.wait_with_output().unwrap(),
            b.wait_with_output().unwrap(),
            c.wait_with_output().unwrap(),
        ];
        let oks = outcomes.iter().filter(|o| o.status.success()).count();
        assert_eq!(oks, 1, "exactly one divergent writer may report success");
        for outcome in outcomes.iter().filter(|o| !o.status.success()) {
            let stderr = String::from_utf8_lossy(&outcome.stderr);
            assert!(
                stderr.contains("(Divergent)")
                    || stderr.contains("(Fenced)")
                    || stderr.contains("(LeaseContended)"),
                "loser must carry a typed refusal, got: {stderr}"
            );
        }
        let inputs = [&input_a, &input_b, &input_c];
        let winner_input = inputs[outcomes.iter().position(|o| o.status.success()).unwrap()];
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        let mut expected = Vec::new();
        super::collect_tree_files(winner_input, winner_input, &mut expected).unwrap();
        let mut actual = Vec::new();
        super::collect_tree_files(&output, &output, &mut actual).unwrap();
        assert_eq!(
            expected.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            actual.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
            "gathered tree must contain exactly the winner's files"
        );
        for (rel, _) in &expected {
            assert_eq!(
                std::fs::read(winner_input.join(rel)).unwrap(),
                std::fs::read(output.join(rel)).unwrap(),
                "{rel} must restore byte-identically"
            );
        }
    }

    /// Suspended writer resuming after its lease lapsed and a takeover
    /// committed: at each suspend point it must be refused (typed) or
    /// prove inert — never Ok on a shadowed generation.
    #[test]
    fn erasure_zombie_suspend_points_refused() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        for point in ["pre-intent-slow", "intent-settle-slow", "confirm-mid-slow"] {
            let temp = tempfile::tempdir().unwrap();
            erasure_fault_fixture(temp.path());
            let child = erasure_spawn_child(
                "erasure_zombie_suspend_points_refused",
                temp.path(),
                &[
                    ("AGENTFS_CHILD_WRITER", "w-zed"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_ERASURE_FAULT", point),
                    ("AGENTFS_CHILD_TTL_MS", "500"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(1_000));
            let takeover = super::erasure_spread_opts(
                &erasure_fault_fixture(temp.path()),
                &erasure_fault_local_sites(temp.path()),
                3,
                2,
                &erasure_fault_opts("w-takeover"),
            );
            let output = child.wait_with_output().unwrap();
            assert!(
                !output.status.success(),
                "{point}: suspended writer must not report success: {:?}",
                output.status
            );
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("(Divergent)")
                    || stderr.contains("(Fenced)")
                    || stderr.contains("(LeaseContended)"),
                "{point}: typed refusal expected, got: {stderr}"
            );
            assert!(takeover.is_ok(), "{point}: takeover must converge");
        }
    }

    /// kill -9 at each new coordination phase leaves a takeover to
    /// converge; stranded intents never block past expiry.
    #[test]
    fn erasure_fault_intent_phase_takeovers() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        for fault in [
            "pre-intent",
            "intent-publish",
            "intent-settle",
            "pre-commit",
            "confirm-mid",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let status = erasure_run_faulted_child(
                "erasure_fault_intent_phase_takeovers",
                temp.path(),
                fault,
            );
            assert_eq!(status.code(), Some(137), "{fault}");
            erasure_fault_assert_converged(temp.path());
        }
    }

    /// Gather during the confirm phase sees the committed generation —
    /// never a partial file.
    #[test]
    fn erasure_gather_during_confirm_sees_committed() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let mut child = erasure_spawn_child(
            "erasure_gather_during_confirm_sees_committed",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
            ],
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut all_committed = false;
        while std::time::Instant::now() < deadline {
            // sub/b.bin is the last file committed; s4 is the last
            // site — its presence means the commit phase is over and
            // the child is suspended between confirm passes.
            all_committed = std::fs::read_dir(temp.path().join("s4/manifest/sub"))
                .map(|d| {
                    d.flatten()
                        .any(|e| e.file_name().to_string_lossy().starts_with("b.bin.e"))
                })
                .unwrap_or(false);
            if all_committed {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        assert!(all_committed, "child should have committed on all sites");
        // Small settle so the child is inside the confirm gap, not the
        // tail of the commit loop.
        std::thread::sleep(std::time::Duration::from_millis(400));
        let output = temp.path().join("restored-mid");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(input.join(relative)).unwrap(),
                std::fs::read(output.join(relative)).unwrap(),
                "gather during confirm publishes only complete files"
            );
        }
        assert_eq!(child.wait().unwrap().code(), Some(0));
    }

    /// Read-after-write self-check: a site scan that hides this
    /// writer's own just-written coordination evidence must abort the
    /// spread with a typed Visibility refusal *before* a single manifest
    /// is committed — a writer may never proceed on a scan path known to
    /// be lying.
    #[test]
    fn erasure_visibility_hidden_own_evidence_refused() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        for mode in ["hide:w-xray", "hide:w-xray@s3,s4"] {
            let temp = tempfile::tempdir().unwrap();
            erasure_fault_fixture(temp.path());
            let child = erasure_spawn_child(
                "erasure_visibility_hidden_own_evidence_refused",
                temp.path(),
                &[
                    ("AGENTFS_CHILD_WRITER", "w-xray"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_WAIT_MS", "4_000"),
                    ("AGENTFS_ERASURE_SCAN_FAULT", mode),
                ],
            );
            let output = child.wait_with_output().unwrap();
            assert!(!output.status.success(), "{mode}: must refuse");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("(Visibility)"),
                "{mode}: hidden own evidence must refuse as Visibility, got: {stderr}"
            );
            // No manifests committed on any site — the refusal came
            // before a single shadowed object was written.
            for site in erasure_fault_local_sites(temp.path()) {
                assert!(
                    site.list_objects("manifest").unwrap().is_empty(),
                    "{mode}: refusing writer must leave no manifests"
                );
            }
        }
    }

    /// A scan that regresses — shows epoch N persistent evidence, then
    /// later shows less — must fail hard at the next arbitration pass;
    /// nothing a replaying-snapshot site reports can be trusted.
    #[test]
    fn erasure_visibility_regressing_scan_refused() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        // Seed a dead lease at epoch 4 so the claim must go to e5 —
        // then after 12 list calls the site stops showing anything at
        // epoch >= 4: the claim saw the floor, the protocol regressed.
        erasure_seed_expired_lease(temp.path(), &sites, 4);
        let child = erasure_spawn_child(
            "erasure_visibility_regressing_scan_refused",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-reg"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "8_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide-ge-after:12:4"),
            ],
        );
        let output = child.wait_with_output().unwrap();
        assert!(!output.status.success(), "regressing scan must refuse");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("(Visibility)"),
            "regressed scan must refuse as Visibility, got: {stderr}"
        );
    }

    /// Partial-site visibility: a peer's senior divergent intent
    /// visible on 1 of 5, then 2 of 5 sites during arbitration — a
    /// single site reporting it is enough for the typed refusal; the
    /// winner is unaffected.
    #[test]
    fn erasure_partial_site_senior_intent_refuses() {
        let temp = tempfile::tempdir().unwrap();
        let sites = erasure_fault_local_sites(temp.path());
        let mut lease = super::ErasureLease {
            writer: "w-mine".to_string(),
            epoch: 5,
            deadline_unix_ms: super::erasure_now_unix_ms() + 60_000,
            nonce: 0x5eed,
        };
        let opts = super::ErasureSpreadOptions {
            writer: "w-mine".to_string(),
            lease_ttl_ms: 2_000,
            lease_wait_ms: 10_000,
        };
        erasure_publish_own_claim(&sites, &lease);
        let mut tracker = super::DeadlineTracker::new(opts.lease_ttl_ms);
        let mut floors = vec![0u64; sites.len()];
        let our_manifest = super::ErasureManifest {
            version: 1,
            data: 3,
            parity: 2,
            original_len: 4,
            blake3: blake3::hash(b"ours").to_hex().to_string(),
            shard_len: 4,
            shard_digests: (0..5)
                .map(|i| {
                    blake3::hash(&[b"ours".as_slice(), &[i]].concat())
                        .to_hex()
                        .to_string()
                })
                .collect(),
            path: Some("a.txt".to_string()),
            writer: Some("w-mine".to_string()),
            epoch: Some(5),
        };
        // Commit our manifest on all sites so the own-manifest check
        // also exercises the confirm path.
        for site in &sites {
            site.write_object_atomic(
                "w-mine",
                &super::erasure_site_manifest_rel("a.txt", 5, "w-mine"),
                &serde_json::to_vec_pretty(&our_manifest).unwrap(),
            )
            .unwrap();
        }
        let planned = vec![(
            "a.txt".to_string(),
            super::erasure_manifest_key(&our_manifest),
        )];
        let now = super::erasure_now_unix_ms();
        // Senior divergent intent on 1 of 5 sites -> Divergent.
        erasure_craft_intent_object(
            &sites[2],
            "w-senior",
            9,
            now + 60_000,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("(Divergent)"),
            "1-of-5 visible senior intent must refuse: {err:#}"
        );
        // Now on a second site too — same refusal.
        erasure_craft_intent_object(
            &sites[4],
            "w-senior",
            9,
            now + 60_000,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("(Divergent)"), "{err:#}");
        // And a clean control run on the same state minus the intents.
        for site in [&sites[2], &sites[4]] {
            site.remove_object("intent-e9.w-senior.json").unwrap();
        }
        super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .expect("own evidence + committed manifest visible => clean confirm");
    }

    /// Clock-skew hardening: a writer whose clock is ~1.5 TTLs BEHIND
    /// this host's produces deadlines that look expired to us — yet it
    /// is alive and still ratcheting. The contender must not claim over
    /// it: it either waits it out (and is refused on divergence) or
    /// fails with a typed ClockSkew naming the observed offset. Never
    /// two successes.
    #[test]
    fn erasure_skewed_peer_behind_blocks_or_converges() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        erasure_fault_fixture(temp.path());
        let other_dir = temp.path().join("other");
        std::fs::create_dir_all(&other_dir).unwrap();
        std::fs::write(other_dir.join("a.txt"), b"second".repeat(200)).unwrap();
        // Skewed writer: clock 45s behind, 30s TTL — every deadline it
        // writes looks ~15s expired to an unskewed reader. Its renewals
        // still ratchet on schedule, so peers must see it as live.
        let skewed = erasure_spawn_child(
            "erasure_skewed_peer_behind_blocks_or_converges",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-lag"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "-45000"),
            ],
        );
        // Let the skewed writer establish its claim before the honest
        // divergent contender starts.
        std::thread::sleep(std::time::Duration::from_millis(1_500));
        let honest = erasure_spawn_child(
            "erasure_skewed_peer_behind_blocks_or_converges",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-honest"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
            ],
        );
        let out_a = skewed.wait_with_output().unwrap();
        let out_b = honest.wait_with_output().unwrap();
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert_eq!(oks, 1, "skewed race must still produce one winner");
        let stderr = String::from_utf8_lossy(&out_b.stderr);
        assert!(
            out_b.status.success()
                || stderr.contains("(Divergent)")
                || stderr.contains("(Fenced)")
                || stderr.contains("(LeaseContended)")
                || stderr.contains("(ClockSkew)"),
            "honest contender must be refused typed, got: {stderr}"
        );
        erasure_fault_assert_converged(temp.path());
    }

    /// Clock-rate boundary: inside the ~3x ratchet bound a live writer is
    /// never fenced; beyond it the failure mode must stay liveness-only
    /// (typed refusal), never two divergent successes.
    #[test]
    fn erasure_clock_rate_boundary_keeps_single_winner() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        for rate in ["1/2", "4/1", "1/4"] {
            let temp = tempfile::tempdir().unwrap();
            erasure_fault_fixture(temp.path());
            let other_dir = temp.path().join("other");
            std::fs::create_dir_all(&other_dir).unwrap();
            std::fs::write(other_dir.join("a.txt"), b"second".repeat(200)).unwrap();
            let shifted = erasure_spawn_child(
                "erasure_clock_rate_boundary_keeps_single_winner",
                temp.path(),
                &[
                    ("AGENTFS_CHILD_WRITER", "w-shifted"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "30_000"),
                    ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                    ("AGENTFS_ERASURE_CLOCK_RATE", rate),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(1_500));
            let honest = erasure_spawn_child(
                "erasure_clock_rate_boundary_keeps_single_winner",
                temp.path(),
                &[
                    ("AGENTFS_CHILD_WRITER", "w-honest"),
                    ("AGENTFS_CHILD_INPUT", "b"),
                    ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ],
            );
            // Under full-suite load the honest writer's ratchet-proof
            // window can stretch; give it the whole lease-wait budget
            // before the harness kills it, so a slow-but-correct proof
            // is not mistaken for a lost winner.
            let out_shifted = erasure_wait_bounded(shifted, std::time::Duration::from_secs(320));
            let out_honest = erasure_wait_bounded(honest, std::time::Duration::from_secs(320));
            let oks = [out_shifted.status.success(), out_honest.status.success()]
                .iter()
                .filter(|ok| **ok)
                .count();
            assert_eq!(
                oks, 1,
                "rate {rate}: exactly one winner, got shifted={:?} honest={:?}",
                out_shifted.status, out_honest.status
            );
            for out in [&out_shifted, &out_honest] {
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    assert!(
                        stderr.contains("(Divergent)")
                            || stderr.contains("(Fenced)")
                            || stderr.contains("(LeaseContended)")
                            || stderr.contains("(ClockSkew)"),
                        "rate {rate}: refusal must be typed, got: {stderr}"
                    );
                }
            }
            let winner_input = if out_shifted.status.success() {
                erasure_fault_fixture(temp.path())
            } else {
                temp.path().join("other")
            };
            erasure_fault_assert_converged_to(temp.path(), &winner_input);
        }
    }

    /// Mid-phase visibility hiding: a writer whose scans stop showing the
    /// peer's lease evidence only *after* the protocol is underway. Its
    /// commits must still produce at most one winner, a typed refusal for
    /// the loser, and deterministic convergence.
    #[test]
    fn erasure_mid_phase_hiding_keeps_single_winner() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        erasure_fault_fixture(temp.path());
        let other_dir = temp.path().join("other");
        std::fs::create_dir_all(&other_dir).unwrap();
        std::fs::write(other_dir.join("a.txt"), b"second".repeat(200)).unwrap();
        let victim = erasure_spawn_child(
            "erasure_mid_phase_hiding_keeps_single_winner",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-victim"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(1_500));
        let sneak = erasure_spawn_child(
            "erasure_mid_phase_hiding_keeps_single_winner",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-sneak"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                // Hide lease-holder evidence on every site starting after
                // 20 list calls: contact first, lies later.
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide-after:20:lease-holder"),
            ],
        );
        let out_victim = erasure_wait_bounded(victim, std::time::Duration::from_secs(180));
        let out_sneak = erasure_wait_bounded(sneak, std::time::Duration::from_secs(180));
        let oks = [out_victim.status.success(), out_sneak.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert_eq!(
            oks, 1,
            "mid-phase hiding must still yield one winner: victim={:?} sneak={:?}",
            out_victim.status, out_sneak.status
        );
        for out in [&out_victim, &out_sneak] {
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    stderr.contains("(Divergent)")
                        || stderr.contains("(Fenced)")
                        || stderr.contains("(LeaseContended)")
                        || stderr.contains("(Visibility)")
                        || stderr.contains("(ClockSkew)"),
                    "loser must be refused typed, got: {stderr}"
                );
            }
        }
        let winner_input = if out_victim.status.success() {
            erasure_fault_fixture(temp.path())
        } else {
            temp.path().join("other")
        };
        erasure_fault_assert_converged_to(temp.path(), &winner_input);
    }

    /// Read every file under `dir` into a relative-path → bytes map.
    fn erasure_tree_map(dir: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
        fn walk(
            dir: &std::path::Path,
            prefix: &str,
            map: &mut std::collections::BTreeMap<String, Vec<u8>>,
        ) {
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                let path = entry.path();
                let name = format!("{prefix}{}", entry.file_name().to_string_lossy());
                if path.is_dir() {
                    walk(&path, &format!("{name}/"), map);
                } else {
                    map.insert(name, std::fs::read(&path).unwrap());
                }
            }
        }
        let mut map = std::collections::BTreeMap::new();
        walk(dir, "", &mut map);
        map
    }

    /// Write a divergent two-file input tree (a.txt + sub/b.bin) under
    /// `root/<name>` and return its path.
    fn erasure_divergent_input(root: &std::path::Path, name: &str) -> std::path::PathBuf {
        let dir = root.join(name);
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("a.txt"), format!("{name}-a").repeat(200)).unwrap();
        std::fs::write(dir.join("sub/b.bin"), format!("{name}-b").repeat(200)).unwrap();
        dir
    }

    /// Poll until every site holds at least one manifest for `epoch`, or
    /// time out — a deterministic "the suspended writer committed"
    /// barrier so takeover tests do not race on load-dependent sleeps.
    fn erasure_wait_epoch_manifests(
        root: &std::path::Path,
        epoch: u64,
        timeout: std::time::Duration,
    ) -> bool {
        let needle = format!(".e{epoch}.");
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if (0..5).all(|index| {
                std::fs::read_dir(root.join(format!("s{index}/manifest")))
                    .map(|entries| {
                        entries
                            .flatten()
                            .any(|entry| entry.file_name().to_string_lossy().contains(&needle))
                    })
                    .unwrap_or(false)
            }) {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        false
    }

    /// Total manifest objects for `epoch` across all five sites.
    fn erasure_epoch_manifest_count(root: &std::path::Path, epoch: u64) -> usize {
        let needle = format!(".e{epoch}.");
        (0..5)
            .map(|index| {
                std::fs::read_dir(root.join(format!("s{index}/manifest")))
                    .map(|entries| {
                        entries
                            .flatten()
                            .filter(|entry| entry.file_name().to_string_lossy().contains(&needle))
                            .count()
                    })
                    .unwrap_or(0)
            })
            .sum()
    }

    /// A refusal is typed when the error text names a protocol kind —
    /// never a bare crash, panic, or silent success.
    fn erasure_is_typed_refusal(text: &str) -> bool {
        [
            "(Divergent)",
            "(Fenced)",
            "(LeaseContended)",
            "(Visibility)",
            "(ClockSkew)",
            "(InsufficientSites)",
            "(Transport)",
        ]
        .iter()
        .any(|kind| text.contains(kind))
    }

    /// Containment battery — commit-side paths. A writer whose scans hid
    /// a committed peer from first contact reports a vacuous Ok; every
    /// later operation must stay contained: gather deterministic and
    /// byte-identical to the top generation, prune removing only
    /// verifiably-shadowed residue, every other writer refused typed —
    /// never a silent merge. Also covers hiding that starts mid-phase.
    #[test]
    fn erasure_containment_battery_commit_paths() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        erasure_fault_fixture(&root);
        let other = erasure_divergent_input(&root, "other");
        let third = erasure_divergent_input(&root, "third");
        let sites = erasure_fault_local_sites(&root);
        erasure_seed_expired_lease(&root, &sites, 4);

        // alpha commits generation e5 (input a) cleanly.
        let alpha = erasure_spawn_child(
            "erasure_containment_battery_commit_paths",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        let out_alpha = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        assert!(
            out_alpha.status.success(),
            "alpha commit: {}",
            String::from_utf8_lossy(&out_alpha.stderr)
        );

        // beta is blind to every w-alpha object from first contact. The
        // writer-anonymous e5 epoch holder still floors its claim to
        // e6, where it commits and confirms — the documented vacuous Ok.
        let beta = erasure_spawn_child(
            "erasure_containment_battery_commit_paths",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha"),
            ],
        );
        let out_beta = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        assert!(
            out_beta.status.success(),
            "beta vacuous commit: {}",
            String::from_utf8_lossy(&out_beta.stderr)
        );

        // Gather — the containment boundary — deterministically returns
        // the top generation: beta's e6 bytes, identical across calls.
        for tag in ["g1", "g2"] {
            let output = root.join(tag);
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
            assert_eq!(erasure_tree_map(&output), erasure_tree_map(&other));
        }

        // Prune may remove alpha's shadowed e5 only because e6 is
        // verifiably committed on >=data sites; gather output is stable.
        let _dry = super::erasure_prune_sites(&sites, false, 1_500).unwrap();
        assert!(erasure_epoch_manifest_count(&root, 5) > 0);
        super::erasure_prune_sites(&sites, true, 1_500).unwrap();
        assert_eq!(
            erasure_epoch_manifest_count(&root, 5),
            0,
            "shadowed e5 residue must be pruned once e6 is verifiably committed"
        );
        let output = root.join("g3");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&other));

        // A third writer with divergent content meets the sealed e6:
        // typed Divergent, no silent merge or overwrite.
        let err = super::erasure_spread_opts(&third, &sites, 3, 2, &erasure_fault_opts("w-gamma"))
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("Divergent"),
            "third divergent writer must be refused Divergent, got {err:#}"
        );

        // The shadowed loser resuming meets the same sealed e6.
        let err = super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        )
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("Divergent"),
            "loser resume must be refused Divergent, got {err:#}"
        );

        // The winner resuming converges on its own generation — an Ok
        // that writes nothing divergent and leaves gather unchanged.
        super::erasure_spread_opts(&other, &sites, 3, 2, &erasure_fault_opts("w-beta")).unwrap();
        let output = root.join("g4");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&other));

        // ---- Mid-phase hiding: beta sees alpha's evidence for its
        // first list calls, then it is hidden — same contained outcome.
        let root2 = temp.path().join("midphase");
        std::fs::create_dir_all(&root2).unwrap();
        erasure_fault_fixture(&root2);
        let other2 = erasure_divergent_input(&root2, "other");
        let third2 = erasure_divergent_input(&root2, "third");
        let sites2 = erasure_fault_local_sites(&root2);
        erasure_seed_expired_lease(&root2, &sites2, 4);
        let alpha2 = erasure_spawn_child(
            "erasure_containment_battery_commit_paths",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        let out_alpha2 = erasure_wait_bounded(alpha2, std::time::Duration::from_secs(240));
        assert!(out_alpha2.status.success());
        let beta2 = erasure_spawn_child(
            "erasure_containment_battery_commit_paths",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide-after:3:w-alpha"),
            ],
        );
        let out_beta2 = erasure_wait_bounded(beta2, std::time::Duration::from_secs(240));
        assert!(
            out_beta2.status.success(),
            "mid-phase hidden beta must still commit vacuously: {}",
            String::from_utf8_lossy(&out_beta2.stderr)
        );
        for tag in ["m1", "m2"] {
            let output = root2.join(tag);
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root2), &output).unwrap();
            assert_eq!(erasure_tree_map(&output), erasure_tree_map(&other2));
        }
        let err =
            super::erasure_spread_opts(&third2, &sites2, 3, 2, &erasure_fault_opts("w-gamma"))
                .unwrap_err();
        assert!(
            format!("{err:#}").contains("Divergent"),
            "mid-phase case: third writer must be refused, got {err:#}"
        );
    }

    /// Containment battery — recovery-side paths: zombie resume after a
    /// takeover, a hidden peer dying mid-commit (under-replicated
    /// winner), repair by re-spread, and mutual first-contact hiding.
    #[test]
    fn erasure_containment_battery_recovery_paths() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }

        // ---- Zombie resume: a writer suspended mid-confirm leaves an
        // incomplete generation (its claim residue is still on the
        // sites); a takeover at the next epoch shadows it, and on
        // resume the zombie must see the senior generation and be
        // refused typed — never a second winner.
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        erasure_fault_fixture(&root);
        let other = erasure_divergent_input(&root, "other");
        let third = erasure_divergent_input(&root, "third");
        let sites = erasure_fault_local_sites(&root);
        erasure_seed_expired_lease(&root, &sites, 4);
        let zombie = erasure_spawn_child(
            "erasure_containment_battery_recovery_paths",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-zombie"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "12_000"),
            ],
        );
        assert!(
            erasure_wait_epoch_manifests(&root, 5, std::time::Duration::from_secs(120)),
            "zombie must commit e5 manifests before suspension"
        );
        let beta = erasure_spawn_child(
            "erasure_containment_battery_recovery_paths",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "c"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
            ],
        );
        let out_zombie = erasure_wait_bounded(zombie, std::time::Duration::from_secs(240));
        let out_beta = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        let oks = [out_zombie.status.success(), out_beta.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert_eq!(
            oks, 1,
            "zombie takeover: exactly one winner, zombie={:?} beta={:?}",
            out_zombie.status, out_beta.status
        );
        for out in [&out_zombie, &out_beta] {
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    erasure_is_typed_refusal(&stderr),
                    "zombie takeover loser must be refused typed, got: {stderr}"
                );
            }
        }
        let winner = if out_zombie.status.success() {
            &other
        } else {
            &third
        };
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(winner));

        // ---- Hidden peer dies mid-commit: an under-replicated winner
        // keeps every generation on disk, blocks divergent takeover,
        // and heals via a same-content re-spread.
        let root2 = temp.path().join("partial");
        std::fs::create_dir_all(&root2).unwrap();
        erasure_fault_fixture(&root2);
        erasure_divergent_input(&root2, "other");
        let third2 = erasure_divergent_input(&root2, "third");
        let sites2 = erasure_fault_local_sites(&root2);
        erasure_seed_expired_lease(&root2, &sites2, 4);
        let alpha2 = erasure_spawn_child(
            "erasure_containment_battery_recovery_paths",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        assert!(
            erasure_wait_bounded(alpha2, std::time::Duration::from_secs(240))
                .status
                .success()
        );
        // beta (blind to alpha) claims e6, then dies after the first
        // manifest commit: a.txt's newest claim is e6 on one site only —
        // under-replicated, so the sealed e5 stays the servable winner.
        let beta2 = erasure_spawn_child(
            "erasure_containment_battery_recovery_paths",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        let out_beta2 = erasure_wait_bounded(beta2, std::time::Duration::from_secs(240));
        assert_eq!(out_beta2.status.code(), Some(137));
        let output = root2.join("g");
        let report =
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root2), &output).unwrap();
        assert_eq!(
            report["files_incomplete"].as_u64().unwrap(),
            0,
            "an under-replicated e6 claim must not displace the sealed e5 generation: {report}"
        );
        let gathered = erasure_tree_map(&output);
        assert_eq!(
            gathered["a.txt"],
            std::fs::read(root2.join("tree/a.txt")).unwrap(),
            "a.txt resolves to the sealed e5 bytes, never to partial e6 content"
        );
        assert_eq!(
            gathered["sub/b.bin"],
            std::fs::read(root2.join("tree/sub/b.bin")).unwrap(),
            "b.bin still resolves to the sealed e5 bytes"
        );
        // While beta's claim residue is still inside its TTL, prune
        // refuses typed — the dead writer's state stays protected.
        let err = super::erasure_prune_sites(&sites2, true, 1_500).unwrap_err();
        assert!(
            format!("{err:#}").contains("Fenced"),
            "prune over live residue must refuse Fenced, got {err:#}"
        );
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        // After expiry the shadowed generations still survive: e6's
        // under-replicated residue is kept-shadowed, and e5's sealed
        // manifests are the quorate winner.
        super::erasure_prune_sites(&sites2, true, 1_500).unwrap();
        assert!(erasure_epoch_manifest_count(&root2, 5) > 0);
        assert!(erasure_epoch_manifest_count(&root2, 6) > 0);
        // A divergent writer is still refused by the sealed e5.
        let err =
            super::erasure_spread_opts(&third2, &sites2, 3, 2, &erasure_fault_opts("w-gamma"))
                .unwrap_err();
        assert!(
            format!("{err:#}").contains("Divergent"),
            "partial hidden case: divergent writer must be refused, got {err:#}"
        );
        // Repair = re-spreading the sealed content under a new writer:
        // e5's key adopts on honest sites, e6's dead-writer residue is
        // shadowed, and gather republishes the complete input.
        super::erasure_spread_opts(
            &root2.join("tree"),
            &sites2,
            3,
            2,
            &erasure_fault_opts("w-delta"),
        )
        .unwrap();
        let output = root2.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root2), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root2.join("tree"))
        );

        // ---- Mutual first-contact hiding: both writers are blind to
        // each other — both may report vacuous Oks, but gather still
        // picks one deterministic winner and everything else is typed.
        let root3 = temp.path().join("mutual");
        std::fs::create_dir_all(&root3).unwrap();
        erasure_fault_fixture(&root3);
        let other3 = erasure_divergent_input(&root3, "other");
        let third3 = erasure_divergent_input(&root3, "third");
        let sites3 = erasure_fault_local_sites(&root3);
        erasure_seed_expired_lease(&root3, &sites3, 4);
        let alpha3 = erasure_spawn_child(
            "erasure_containment_battery_recovery_paths",
            &root3,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-beta"),
            ],
        );
        let beta3 = erasure_spawn_child(
            "erasure_containment_battery_recovery_paths",
            &root3,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha"),
            ],
        );
        let out_alpha3 = erasure_wait_bounded(alpha3, std::time::Duration::from_secs(240));
        let out_beta3 = erasure_wait_bounded(beta3, std::time::Duration::from_secs(240));
        // Both may Ok (documented irreducible residue); at least one
        // commits, and every refusal is typed.
        for out in [&out_alpha3, &out_beta3] {
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    erasure_is_typed_refusal(&stderr),
                    "mutual-hiding loser must be refused typed, got: {stderr}"
                );
            }
        }
        let a_map = erasure_tree_map(&root3.join("tree"));
        let b_map = erasure_tree_map(&other3);
        let output = root3.join("g");
        let first_gather =
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output);
        // Both-refused is legal liveness loss: under mutual hiding the
        // writers can CAS-collide at escalating epochs until the claim
        // bound fires for each — no manifests committed, gather has
        // nothing to read.
        if first_gather.is_err() {
            assert!(
                !out_alpha3.status.success() && !out_beta3.status.success(),
                "mutual hiding: empty gather requires both writers refused"
            );
            return;
        }
        let gathered = erasure_tree_map(&output);
        assert!(
            gathered == a_map || gathered == b_map,
            "mutual hiding: gather must return exactly one committed generation"
        );
        let output2 = root3.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output2).unwrap();
        assert_eq!(
            gathered,
            erasure_tree_map(&output2),
            "gather must be deterministic"
        );
        let _ = super::erasure_prune_sites(&sites3, true, 1_500);
        let output3 = root3.join("g3");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output3).unwrap();
        assert_eq!(
            gathered,
            erasure_tree_map(&output3),
            "prune must never change gathered output"
        );
        let sealed = out_alpha3.status.success() || out_beta3.status.success();
        match super::erasure_spread_opts(&third3, &sites3, 3, 2, &erasure_fault_opts("w-gamma")) {
            Err(err) => assert!(
                format!("{err:#}").contains("Divergent"),
                "mutual hiding: third divergent writer must be refused, got {err:#}"
            ),
            Ok(_) => assert!(
                !sealed,
                "mutual hiding: takeover Ok over a sealed divergent generation"
            ),
        }
    }

    /// Seeded containment fuzz: the two-writer race plus post-race
    /// containment operations (double gather, prune, divergent
    /// takeover) under a deterministic seed — writer-blind hiding,
    /// holder lies, clock rate, TTLs and kill points all vary per seed.
    /// `AGENTFS_FUZZ_SEEDS` scales it into a heavy soak.
    #[test]
    fn erasure_containment_seeded_fuzz() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        fn next(state: &mut u64) -> u64 {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        }
        let seeds: u64 = std::env::var("AGENTFS_FUZZ_SEEDS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(2);
        // Branch-coverage tallies: printed at the end so a soak run
        // reports how often each fault dim actually fired, not just
        // pass/fail.
        let mut cover = std::collections::BTreeMap::<&'static str, u64>::new();
        for seed in 1..=seeds {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(7) | 1;
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().to_path_buf();
            erasure_fault_fixture(&root);
            let other = erasure_divergent_input(&root, "other");
            let third = erasure_divergent_input(&root, "third");
            erasure_seed_expired_lease(&root, &erasure_fault_local_sites(&root), 4);

            let same_name = next(&mut state) % 5 == 0;
            let writer_b = if same_name { "w-alpha" } else { "w-beta" };
            // Per-writer scan fault: none / peer-blind (vacuous-eligible)
            // / mid-phase peer-blind / holder lie (non-vacuous).
            let mut scan = |peer: &str| match next(&mut state) % 7 {
                0 => Some(format!("hide:{peer}")),
                1 => Some(format!("hide-after:{}:{peer}", 5 + next(&mut state) % 30)),
                2 => Some(format!(
                    "hide-after:{}:lease-holder",
                    5 + next(&mut state) % 30
                )),
                // Stale view: the scan sees the world only up to an old
                // epoch — a reader stuck in the past, not just blind.
                3 => Some(format!("hide-ge:{}", 3 + next(&mut state) % 4)),
                4 => Some(format!(
                    "hide-ge-after:{}:{}",
                    5 + next(&mut state) % 25,
                    3 + next(&mut state) % 4
                )),
                _ => None,
            };
            let scan_a = scan("w-beta");
            let scan_b = scan("w-alpha");
            let mut faults = |tag: &str| match next(&mut state) % 6 {
                0 => Some(tag.to_string()),
                _ => None,
            };
            let kill_a = faults("post-manifest");
            let kill_b = faults("pre-intent");
            let rate_a = ["1/1", "1/2", "2/1", "1/4"][(next(&mut state) % 4) as usize];
            let rate_b = ["1/1", "1/2", "2/1", "4/1"][(next(&mut state) % 4) as usize];
            // Clock-step dims: backwards-running or oscillating clocks
            // on top of the rate — every wait must still terminate via
            // the monotonic bound.
            let mut step = || match next(&mut state) % 10 {
                0 => Some("reverse".to_string()),
                1 => Some("oscillate".to_string()),
                _ => None,
            };
            let step_a = step();
            let step_b = step();
            // Third concurrent writer (input "c") joining the race
            // mid-flight — widens the arbitration to a three-way epoch
            // contest with its own clock rate.
            let third_writer = next(&mut state) % 6 == 0;
            let rate_c = ["1/1", "2/1", "1/2"][(next(&mut state) % 3) as usize];
            // Quorum dim: 1-in-6 seeds run 2+1 instead of 3+2 — the
            // children place on the first 3 sites only.
            let small_quorum = next(&mut state) % 6 == 0;
            let ttl = ["2_000", "10_000"][(next(&mut state) % 2) as usize];
            // Power-cut dims: a torn write or lost rename landing inside
            // the writer's own spread (the hook fires at write time, so
            // it lands mid-claim / mid-renewal / mid-commit as it hits).
            let mut powercut = || match next(&mut state) % 8 {
                0 => Some("manifest@s3".to_string()),
                1 => Some("data@s4".to_string()),
                2 => Some("lease-w@s".to_string()),
                // Coordination objects: torn/lost intent or holder
                // objects landing mid-arbitration.
                3 if next(&mut state) % 2 == 0 => Some("intent-e@s1".to_string()),
                3 => Some("lease-holder-e@s2".to_string()),
                _ => None,
            };
            let tear_a = powercut();
            let tear_b = powercut();
            let lost_a = powercut();
            let lost_b = powercut();
            // Parent-side post-reboot damage between the race and the
            // containment ops: one manifest object on one site comes
            // back torn or missing.
            let post_damage = match next(&mut state) % 4 {
                0 => Some("tear"),
                1 => Some("lost"),
                _ => None,
            };
            for (key, on) in [
                ("scan_a", scan_a.is_some()),
                ("scan_b", scan_b.is_some()),
                ("kill_a", kill_a.is_some()),
                ("kill_b", kill_b.is_some()),
                ("same_name", same_name),
                ("tear", tear_a.is_some() || tear_b.is_some()),
                ("lost", lost_a.is_some() || lost_b.is_some()),
                ("post_damage", post_damage.is_some()),
                (
                    "same_name+tear_or_lost",
                    same_name
                        && (tear_a.is_some()
                            || tear_b.is_some()
                            || lost_a.is_some()
                            || lost_b.is_some()),
                ),
                (
                    "post_damage+powercut",
                    post_damage.is_some()
                        && (tear_a.is_some()
                            || tear_b.is_some()
                            || lost_a.is_some()
                            || lost_b.is_some()),
                ),
                (
                    "triple",
                    same_name
                        && post_damage.is_some()
                        && (tear_a.is_some()
                            || tear_b.is_some()
                            || lost_a.is_some()
                            || lost_b.is_some()),
                ),
                ("step_clock", step_a.is_some() || step_b.is_some()),
                ("third_writer", third_writer),
                ("small_quorum", small_quorum),
                (
                    "third_writer+step",
                    third_writer && (step_a.is_some() || step_b.is_some()),
                ),
                (
                    "step_clock+powercut",
                    (step_a.is_some() || step_b.is_some())
                        && (tear_a.is_some()
                            || tear_b.is_some()
                            || lost_a.is_some()
                            || lost_b.is_some()),
                ),
            ] {
                if on {
                    *cover.entry(key).or_insert(0) += 1;
                }
            }
            eprintln!(
                "containment fuzz seed {seed}: scan_a={scan_a:?} scan_b={scan_b:?} \
                 kill_a={kill_a:?} kill_b={kill_b:?} rate_a={rate_a} rate_b={rate_b} ttl={ttl} \
                 same_name={same_name} tear_a={tear_a:?} tear_b={tear_b:?} \
                 lost_a={lost_a:?} lost_b={lost_b:?} damage={post_damage:?} \
                 step_a={step_a:?} step_b={step_b:?} third={third_writer} \
                 small_quorum={small_quorum}"
            );

            let mut envs_a = vec![
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", ttl),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", rate_a),
            ];
            if small_quorum {
                envs_a.push(("AGENTFS_CHILD_DATA", "2"));
                envs_a.push(("AGENTFS_CHILD_PARITY", "1"));
            }
            if let Some(fault) = &scan_a {
                envs_a.push(("AGENTFS_ERASURE_SCAN_FAULT", fault));
            }
            if let Some(fault) = &kill_a {
                envs_a.push(("AGENTFS_ERASURE_FAULT", fault));
            }
            if let Some(spec) = &tear_a {
                envs_a.push(("AGENTFS_ERASURE_TEAR", spec));
            }
            if let Some(spec) = &lost_a {
                envs_a.push(("AGENTFS_ERASURE_LOST", spec));
            }
            match step_a.as_deref() {
                Some("reverse") => envs_a.push(("AGENTFS_ERASURE_CLOCK_REVERSE", "1")),
                Some("oscillate") => envs_a.push(("AGENTFS_ERASURE_CLOCK_OSCILLATE_MS", "300")),
                _ => {}
            }
            let alpha = erasure_spawn_child("erasure_containment_seeded_fuzz", &root, &envs_a);
            std::thread::sleep(std::time::Duration::from_millis(
                200 + next(&mut state) % 800,
            ));
            let mut envs_b = vec![
                ("AGENTFS_CHILD_WRITER", writer_b),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", ttl),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", rate_b),
            ];
            if small_quorum {
                envs_b.push(("AGENTFS_CHILD_DATA", "2"));
                envs_b.push(("AGENTFS_CHILD_PARITY", "1"));
            }
            if let Some(fault) = &scan_b {
                envs_b.push(("AGENTFS_ERASURE_SCAN_FAULT", fault));
            }
            if let Some(fault) = &kill_b {
                envs_b.push(("AGENTFS_ERASURE_FAULT", fault));
            }
            if let Some(spec) = &tear_b {
                envs_b.push(("AGENTFS_ERASURE_TEAR", spec));
            }
            if let Some(spec) = &lost_b {
                envs_b.push(("AGENTFS_ERASURE_LOST", spec));
            }
            match step_b.as_deref() {
                Some("reverse") => envs_b.push(("AGENTFS_ERASURE_CLOCK_REVERSE", "1")),
                Some("oscillate") => envs_b.push(("AGENTFS_ERASURE_CLOCK_OSCILLATE_MS", "300")),
                _ => {}
            }
            let beta = erasure_spawn_child("erasure_containment_seeded_fuzz", &root, &envs_b);
            let gamma = third_writer.then(|| {
                std::thread::sleep(std::time::Duration::from_millis(
                    100 + next(&mut state) % 400,
                ));
                erasure_spawn_child(
                    "erasure_containment_seeded_fuzz",
                    &root,
                    &[
                        ("AGENTFS_CHILD_WRITER", "w-gamma"),
                        ("AGENTFS_CHILD_INPUT", "c"),
                        ("AGENTFS_CHILD_TTL_MS", ttl),
                        ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                        ("AGENTFS_ERASURE_CLOCK_RATE", rate_c),
                    ],
                )
            });
            let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(300));
            let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(300));
            let out_c = gamma.map(|g| erasure_wait_bounded(g, std::time::Duration::from_secs(300)));

            // Vacuous-eligible = the writer's scans hid evidence it
            // needed to judge seniority — a hidden peer name, or a
            // hide-ge stale view that conceals recent epochs (peer and
            // own evidence alike). Its Ok proves nothing about peers.
            let vacuous_a = scan_a
                .as_deref()
                .is_some_and(|f| f.contains("w-beta") || f.starts_with("hide-ge"));
            let vacuous_b = scan_b
                .as_deref()
                .is_some_and(|f| f.contains("w-alpha") || f.starts_with("hide-ge"));
            let nonvac_oks = [
                (out_a.status.success(), vacuous_a),
                (out_b.status.success(), vacuous_b),
                // gamma never hides evidence — any Ok is non-vacuous.
                (
                    out_c.as_ref().map(|o| o.status.success()).unwrap_or(false),
                    false,
                ),
            ]
            .iter()
            .filter(|(ok, vacuous)| *ok && !vacuous)
            .count();
            assert!(
                nonvac_oks <= 1,
                "seed {seed}: at most one non-vacuous Ok, a={:?} b={:?}",
                out_a.status,
                out_b.status
            );
            // Same-name collision: one lease lineage, so at most one Ok
            // total regardless of hiding.
            if same_name {
                let oks = [out_a.status.success(), out_b.status.success()]
                    .iter()
                    .filter(|ok| **ok)
                    .count();
                assert!(
                    oks <= 1,
                    "seed {seed}: same-name race must serialise to <=1 Ok, a={:?} b={:?}",
                    out_a.status,
                    out_b.status
                );
            }

            // Post-reboot damage between the race and the containment
            // ops: a manifest object on one site comes back torn or
            // missing — gather and every later op must stay lawful.
            if let Some(kind) = post_damage {
                let site_dir = root.join(format!("s{}", next(&mut state) % 5));
                if let Some(entry) = std::fs::read_dir(site_dir.join("manifest"))
                    .map(|d| d.flatten().collect::<Vec<_>>())
                    .unwrap_or_default()
                    .into_iter()
                    .find(|e| e.file_name().to_string_lossy().contains(".e"))
                {
                    let path = entry.path();
                    if kind == "tear" {
                        let len = std::fs::metadata(&path).unwrap().len();
                        std::fs::OpenOptions::new()
                            .write(true)
                            .open(&path)
                            .unwrap()
                            .set_len(len / 2)
                            .unwrap();
                    } else {
                        std::fs::remove_file(&path).unwrap();
                    }
                }
            }
            let mut outs: Vec<(&str, &std::process::Output)> = vec![("a", &out_a), ("b", &out_b)];
            if let Some(out) = &out_c {
                outs.push(("c", out));
            }
            for (name, out) in outs {
                if !out.status.success() && out.status.code() != Some(137) {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    assert!(
                        erasure_is_typed_refusal(&stderr),
                        "seed {seed}: writer {name} must fail typed or be killed, \
                         status={:?} stderr: {stderr}",
                        out.status
                    );
                }
            }

            let sites = erasure_fault_local_sites(&root);
            let gather = |tag: &str| {
                super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &root.join(tag))
                    .map(|report| (report, erasure_tree_map(&root.join(tag))))
            };
            match (gather("g1"), gather("g2")) {
                (Ok((report1, map1)), Ok((_, map2))) => {
                    assert_eq!(map1, map2, "seed {seed}: gather must be deterministic");
                    // Every gathered file is byte-identical to one of
                    // the spread inputs — never a merge or corruption.
                    for (rel, bytes) in &map1 {
                        let allowed = [&root.join("tree"), &other, &third]
                            .iter()
                            .filter_map(|dir| std::fs::read(dir.join(rel)).ok())
                            .any(|candidate| candidate == *bytes);
                        assert!(
                            allowed,
                            "seed {seed}: gathered {rel} matches no committed input"
                        );
                    }
                    if report1["files_incomplete"].as_u64().unwrap() == 0 {
                        assert!(
                            map1 == erasure_tree_map(&root.join("tree"))
                                || map1 == erasure_tree_map(&other)
                                || map1 == erasure_tree_map(&third),
                            "seed {seed}: complete gather must equal one full input"
                        );
                    }
                    // Prune must never change gathered output — refuse
                    // typed or apply, then gather is byte-identical.
                    let _ = super::erasure_prune_sites(&sites, true, 1_500);
                    let (_, map3) = gather("g3").unwrap();
                    assert_eq!(
                        map1, map3,
                        "seed {seed}: prune must not alter gathered output"
                    );
                    // A divergent third writer must be refused typed
                    // when a sealed generation exists (any child that
                    // reported Ok committed+released one). With only
                    // incomplete generations left by dead/refused
                    // writers, takeover legitimately shadows them.
                    // A sealed generation whose content differs from the
                    // takeover's input must refuse Divergent; a sealed
                    // generation of identical content (e.g. the gamma
                    // child committed `third`) legally recommits.
                    let sealed_same = [
                        (out_a.status.success(), root.join("tree")),
                        (out_b.status.success(), other.clone()),
                        (
                            out_c.as_ref().map(|o| o.status.success()).unwrap_or(false),
                            third.clone(),
                        ),
                    ]
                    .iter()
                    .any(|(ok, dir)| *ok && *dir == third);
                    match super::erasure_spread_opts(
                        &third,
                        &sites,
                        3,
                        2,
                        &erasure_fault_opts("w-gamma"),
                    ) {
                        Err(err) => assert!(
                            erasure_is_typed_refusal(&format!("{err:#}")),
                            "seed {seed}: takeover refusal must be typed, got {err:#}"
                        ),
                        Ok(_) => {
                            assert!(
                                sealed_same,
                                "seed {seed}: takeover Ok over a sealed divergent generation — silent overwrite"
                            );
                            let (_, map4) = gather("g4").unwrap();
                            assert_eq!(
                                map4,
                                erasure_tree_map(&third),
                                "seed {seed}: takeover generation must gather to its own input"
                            );
                        }
                    }
                }
                (Err(_), Err(_)) => {
                    // No generation committed (every writer died early):
                    // a fresh divergent spread is legal and becomes the
                    // first generation.
                    super::erasure_spread_opts(
                        &third,
                        &sites,
                        3,
                        2,
                        &erasure_fault_opts("w-gamma"),
                    )
                    .unwrap();
                    let (_, map) = gather("g4").unwrap();
                    assert_eq!(map, erasure_tree_map(&third));
                }
                (first, second) => panic!(
                    "seed {seed}: gather must not flap between Ok/Err: \
                     {first:?} vs {second:?}"
                ),
            }
        }
        eprintln!("containment fuzz coverage over {seeds} seeds: {cover:?}");
    }

    /// Seeded interleaving fuzz over the combined fault space: clock rate,
    /// mid-phase visibility hiding, lease TTL and writer start delay vary
    /// with a deterministic xorshift seed, so every failure reproduces from
    /// its printed seed. The default run is light; set
    /// `AGENTFS_FUZZ_SEEDS` for a heavy soak.
    #[test]
    fn erasure_seeded_interleaving_fuzz() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        fn next(state: &mut u64) -> u64 {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        }
        let seeds: u64 = std::env::var("AGENTFS_FUZZ_SEEDS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(2);
        for seed in 1..=seeds {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let rate = ["1/2", "2/1", "1/4", "1/1"][(next(&mut state) % 4) as usize];
            let hide = match next(&mut state) % 4 {
                0 => None,
                1 => Some("hide-after:20:lease-holder".to_string()),
                2 => Some("hide-after:10:lease-holder".to_string()),
                _ => Some("hide-after:5:lease".to_string()),
            };
            let ttl = ["2_000", "10_000", "30_000"][(next(&mut state) % 3) as usize];
            let delay_ms = 300 + next(&mut state) % 1_200;
            eprintln!("fuzz seed {seed}: rate {rate} hide {hide:?} ttl {ttl} delay {delay_ms}ms");

            let temp = tempfile::tempdir().unwrap();
            erasure_fault_fixture(temp.path());
            let other_dir = temp.path().join("other");
            std::fs::create_dir_all(&other_dir).unwrap();
            std::fs::write(other_dir.join("a.txt"), b"second".repeat(200)).unwrap();
            let first = erasure_spawn_child(
                "erasure_seeded_interleaving_fuzz",
                temp.path(),
                &[
                    ("AGENTFS_CHILD_WRITER", "w-first"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", ttl),
                    ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            let mut second_envs = vec![
                ("AGENTFS_CHILD_WRITER", "w-second"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", ttl),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", rate),
            ];
            if let Some(hide) = &hide {
                second_envs.push(("AGENTFS_ERASURE_SCAN_FAULT", hide));
            }
            let second = erasure_spawn_child(
                "erasure_seeded_interleaving_fuzz",
                temp.path(),
                &second_envs,
            );
            let out_first = erasure_wait_bounded(first, std::time::Duration::from_secs(240));
            let out_second = erasure_wait_bounded(second, std::time::Duration::from_secs(240));
            let oks = [out_first.status.success(), out_second.status.success()]
                .iter()
                .filter(|ok| **ok)
                .count();
            assert!(
                oks <= 1,
                "seed {seed}: at most one winner (both-refused is legal liveness                  loss), got first={:?} second={:?}",
                out_first.status, out_second.status
            );
            for out in [&out_first, &out_second] {
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    assert!(
                        stderr.contains("(Divergent)")
                            || stderr.contains("(Fenced)")
                            || stderr.contains("(LeaseContended)")
                            || stderr.contains("(Visibility)")
                            || stderr.contains("(ClockSkew)"),
                        "seed {seed}: loser must be refused typed, got: {stderr}"
                    );
                }
            }
            let winner_input = if out_second.status.success() && !out_first.status.success() {
                temp.path().join("other")
            } else {
                // First writer won, or neither did: converging on the
                // fixture proves the residue is shadowable either way.
                erasure_fault_fixture(temp.path())
            };
            erasure_fault_assert_converged_to(temp.path(), &winner_input);
        }
    }

    /// Multi-fault composition battery: pairs of independent faults in
    /// one scenario. Every case ends with a deterministic gather and
    /// typed refusals — or no committed generation at all.
    #[test]
    fn erasure_multi_fault_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();

        // ---- Torn lease + torn manifest in the same generation.
        let root = temp.path().to_path_buf();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let child = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_TEAR", "manifest@s,lease-w@s"),
            ],
        );
        let out = erasure_wait_bounded(child, std::time::Duration::from_secs(240));
        assert!(
            !out.status.success()
                && erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
            "torn lease+manifest must refuse typed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-resume"),
        )
        .unwrap();
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- Lost rename + a live same-name contender: the contender
        // waits out the live lease, then owns the name.
        let root2 = temp.path().join("lost-plus-contender");
        std::fs::create_dir_all(&root2).unwrap();
        erasure_fault_fixture(&root2);
        let other2 = erasure_divergent_input(&root2, "other");
        let alpha = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "20_000"),
                ("AGENTFS_ERASURE_FAULT", "intent-settle-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "4_000"),
                ("AGENTFS_ERASURE_LOST", "a.txt.e@s"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(800));
        let beta = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(
            oks <= 1,
            "same-name race must serialise: {out_a:?} {out_b:?}"
        );
        for out in [&out_a, &out_b] {
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    erasure_is_typed_refusal(&stderr),
                    "loser must be typed: {stderr}"
                );
            }
        }
        let output = root2.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root2), &output).unwrap();
        let gathered = erasure_tree_map(&output);
        let expected = if out_b.status.success() {
            erasure_tree_map(&other2)
        } else {
            gathered.clone()
        };
        assert_eq!(gathered, expected, "gather must be the winner's input");

        // ---- Torn shard + peer-blind hide on a second site.
        let root3 = temp.path().join("tear-shard-hide");
        std::fs::create_dir_all(&root3).unwrap();
        erasure_fault_fixture(&root3);
        let other3 = erasure_divergent_input(&root3, "other");
        let sites3 = erasure_fault_local_sites(&root3);
        erasure_seed_expired_lease(&root3, &sites3, 4);
        let alpha = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root3,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        assert!(
            erasure_wait_bounded(alpha, std::time::Duration::from_secs(240))
                .status
                .success()
        );
        let beta = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root3,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha@s3"),
                ("AGENTFS_ERASURE_TEAR", "data@s4"),
            ],
        );
        let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        // Site-scoped hiding (s3 only) is detectable: refused typed or
        // a contained vacuous Ok — never a crash or silent merge.
        assert!(
            out_b.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out_b.stderr)),
            "beta must succeed or be refused typed: {}",
            String::from_utf8_lossy(&out_b.stderr)
        );
        let output = root3.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output).unwrap();
        let gathered = erasure_tree_map(&output);
        for (rel, bytes) in &gathered {
            let allowed = [&root3.join("tree"), &other3]
                .iter()
                .filter_map(|dir| std::fs::read(dir.join(rel)).ok())
                .any(|candidate| candidate == *bytes);
            assert!(allowed, "gathered {rel} matches no committed input");
        }

        // ---- SIGKILL inside prune + a torn coordination object.
        let root4 = temp.path().join("prune-kill");
        std::fs::create_dir_all(&root4).unwrap();
        erasure_fault_fixture(&root4);
        let other4 = erasure_divergent_input(&root4, "other");
        let sites4 = erasure_fault_local_sites(&root4);
        erasure_seed_expired_lease(&root4, &sites4, 4);
        let alpha = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root4,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        assert!(
            erasure_wait_bounded(alpha, std::time::Duration::from_secs(240))
                .status
                .success()
        );
        let beta = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root4,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha"),
                ("AGENTFS_ERASURE_FAULT", "confirm-pre"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(beta, std::time::Duration::from_secs(240))
                .status
                .code(),
            Some(137),
            "beta must die entering confirm, leaving a complete e6 generation"
        );
        // Torn coordination object on one site — unparseable, skipped.
        for dir in std::fs::read_dir(root4.join("s0")).unwrap().flatten() {
            let name = dir.file_name().to_string_lossy().into_owned();
            if name.starts_with("intent-") || name.starts_with("lease-holder") {
                let path = dir.path();
                let len = std::fs::metadata(&path).unwrap().len();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_len(len / 2)
                    .unwrap();
                break;
            }
        }
        // Let the dead writer's lease pass its TTL so prune reaches the
        // deletion phase (it freezes-proves the expired residue instead
        // of refusing outright).
        std::thread::sleep(std::time::Duration::from_secs(3));
        let prune_child = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root4,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_500"),
                ("AGENTFS_ERASURE_FAULT", "prune-mid"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(prune_child, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137),
            "prune must die mid-apply with partial deletions"
        );
        // A re-run prune finishes the job: residue gone, gather byte-
        // identical to before the interrupted prune.
        let output = root4.join("g1");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root4), &output).unwrap();
        let map1 = erasure_tree_map(&output);
        let report = super::erasure_prune_sites(&sites4, true, 1_500).unwrap();
        assert!(report["safe_to_prune"].as_bool().unwrap());
        let output = root4.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root4), &output).unwrap();
        assert_eq!(map1, erasure_tree_map(&output));
        assert_eq!(map1, erasure_tree_map(&other4));

        // ---- Repair concurrent with a resuming zombie incarnation.
        let root5 = temp.path().join("repair-zombie");
        std::fs::create_dir_all(&root5).unwrap();
        erasure_fault_fixture(&root5);
        let sites5 = erasure_fault_local_sites(&root5);
        erasure_seed_expired_lease(&root5, &sites5, 4);
        let alpha = erasure_spawn_child(
            "erasure_multi_fault_battery",
            &root5,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "6_000"),
            ],
        );
        assert!(erasure_wait_epoch_manifests(
            &root5,
            5,
            std::time::Duration::from_secs(120)
        ));
        // Repair: same input, different name — supersedes the suspended
        // zombie's lease and adopts its same-content manifests.
        let repair_root = root5.clone();
        let repair = std::thread::spawn(move || {
            let sites = erasure_fault_local_sites(&repair_root);
            super::erasure_spread_opts(
                &repair_root.join("tree"),
                &sites,
                3,
                2,
                &super::ErasureSpreadOptions {
                    writer: "w-repair".to_string(),
                    lease_ttl_ms: 2_000,
                    lease_wait_ms: 60_000,
                },
            )
        });
        let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        let rep = repair.join().unwrap();
        if let Err(err) = &rep {
            assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "repair must converge or be refused typed: {err:#}"
            );
        }
        if !out_a.status.success() {
            let stderr = String::from_utf8_lossy(&out_a.stderr);
            assert!(
                erasure_is_typed_refusal(&stderr),
                "zombie must be typed: {stderr}"
            );
        }
        let output = root5.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root5), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root5.join("tree"))
        );
    }

    /// Triple-fault composition battery: faults that interact through
    /// shared state (same lease lineage, same manifest generation,
    /// same site objects), not independent pairs. Invariants per case:
    /// <=1 Ok, losers typed, deterministic single-input gather.
    #[test]
    fn erasure_triple_fault_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let assert_loser_typed = |out: &std::process::Output, tag: &str| {
            // code()==None: killed by signal — the harness's wait bound
            // or a fault kill. A writer blocked past the bound (e.g. a
            // backwards clock making the wait deadline unreachable)
            // loses liveness, never safety.
            if !out.status.success() && out.status.code().is_some_and(|c| c != 137) {
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    erasure_is_typed_refusal(&stderr),
                    "{tag}: loser must be refused typed, got: {stderr}"
                );
            }
        };
        let gather_map = |root: &std::path::Path, tag: &str| {
            let output = root.join(tag);
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output)
                .map(|report| (report, erasure_tree_map(&output)))
        };

        // ---- (a) torn lease + lost manifest rename + live same-name
        // foreign-nonce contender racing resume.
        let root = temp.path().join("a-lease-manifest-contender");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let other_a = erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        let alpha = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_FAULT", "intent-settle-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "4_000"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s"),
                ("AGENTFS_ERASURE_LOST", "a.txt.e@s"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(800));
        let beta = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(a): same-name race must serialise");
        assert_loser_typed(&out_a, "(a)");
        assert_loser_typed(&out_b, "(a)");
        if out_b.status.success() {
            let (_, map) = gather_map(&root, "g").unwrap();
            assert_eq!(
                map,
                erasure_tree_map(&other_a),
                "(a): gather must be the winner"
            );
        }
        // Clean resume with the winner's input converges byte-identical;
        // a sealed divergent generation refuses a different input.
        let resume_input = if out_b.status.success() {
            other_a.clone()
        } else {
            root.join("tree")
        };
        super::erasure_spread_opts(&resume_input, &sites, 3, 2, &erasure_fault_opts("w-final"))
            .unwrap();
        let (_, map) = gather_map(&root, "g2").unwrap();
        assert_eq!(
            map,
            erasure_tree_map(&resume_input),
            "(a): resume must converge"
        );

        // ---- (b) SIGKILL inside prune + torn coordination object +
        // repair concurrent with a resuming zombie incarnation.
        let root = temp.path().join("b-prune-repair-zombie");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let other_b = erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        erasure_seed_expired_lease(&root, &sites, 4);
        // Zombie: commits e5 manifests, suspends mid-confirm.
        let alpha = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "9_000"),
            ],
        );
        assert!(erasure_wait_epoch_manifests(
            &root,
            5,
            std::time::Duration::from_secs(120)
        ));
        // Dead writer: fully committed e6 residue (killed at confirm).
        let beta = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha"),
                ("AGENTFS_ERASURE_FAULT", "confirm-pre"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(beta, std::time::Duration::from_secs(240))
                .status
                .code(),
            Some(137)
        );
        // Torn coordination object on one site.
        for dir in std::fs::read_dir(root.join("s1")).unwrap().flatten() {
            let name = dir.file_name().to_string_lossy().into_owned();
            if name.starts_with("intent-") || name.starts_with("lease-holder") {
                let path = dir.path();
                let len = std::fs::metadata(&path).unwrap().len();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_len(len / 2)
                    .unwrap();
                break;
            }
        }
        // Kill inside prune apply, while the zombie is still suspended.
        std::thread::sleep(std::time::Duration::from_secs(3));
        let prune_child = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_500"),
                ("AGENTFS_ERASURE_FAULT", "prune-mid"),
            ],
        );
        // Repair races the zombie's resume window: same input as the
        // zombie, different name.
        let repair_root = root.clone();
        let repair = std::thread::spawn(move || {
            let sites = erasure_fault_local_sites(&repair_root);
            super::erasure_spread_opts(
                &repair_root.join("tree"),
                &sites,
                3,
                2,
                &super::ErasureSpreadOptions {
                    writer: "w-repair".to_string(),
                    lease_ttl_ms: 2_000,
                    lease_wait_ms: 60_000,
                },
            )
        });
        let out_prune = erasure_wait_bounded(prune_child, std::time::Duration::from_secs(120));
        let rep = repair.join().unwrap();
        let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        // Prune child: killed mid-apply or refused on live evidence —
        // both lawful; it must never crash otherwise.
        assert!(
            out_prune.status.code() == Some(137)
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out_prune.stderr)),
            "(b): prune child must die at prune-mid or refuse typed: {}",
            String::from_utf8_lossy(&out_prune.stderr)
        );
        if let Err(err) = &rep {
            assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(b): repair must converge or be refused typed: {err:#}"
            );
        }
        assert_loser_typed(&out_a, "(b)");
        // Gather is deterministic and every file matches one input.
        let (r1, m1) = gather_map(&root, "g1").unwrap();
        let (_, m2) = gather_map(&root, "g2").unwrap();
        assert_eq!(m1, m2, "(b): gather must be deterministic");
        for (rel, bytes) in &m1 {
            let ok = [&root.join("tree"), &other_b]
                .iter()
                .filter_map(|dir| std::fs::read(dir.join(rel)).ok())
                .any(|c| c == *bytes);
            assert!(ok, "(b): gathered {rel} matches no committed input");
        }
        let _ = r1;
        // A clean resume afterwards converges byte-identical — with
        // whichever input produced the committed generation.
        let resume_input = if m1
            .get("a.txt")
            .zip(std::fs::read(root.join("tree/a.txt")).ok().as_ref())
            .is_some_and(|(g, t)| g == t)
        {
            root.join("tree")
        } else {
            other_b.clone()
        };
        super::erasure_spread_opts(&resume_input, &sites, 3, 2, &erasure_fault_opts("w-final"))
            .unwrap();
        let (_, m3) = gather_map(&root, "g3").unwrap();
        assert_eq!(
            m3,
            erasure_tree_map(&resume_input),
            "(b): resume must converge"
        );

        // ---- (c) backwards clock + torn lease on a site subset +
        // site-scoped hiding during claim.
        let root = temp.path().join("c-reverse-tear-hide");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let other_c = erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        let alpha = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "4/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s3,lease-w@s4"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-beta@s2"),
            ],
        );
        let beta = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        // Alpha's backwards clock makes its own wait bound unreachable:
        // if it blocks it waits forever (pure liveness loss). 45s is
        // enough for it to either commit or hit a refusal.
        let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(45));
        let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(
            oks <= 1,
            "(c): backwards clock + torn lease must not double-win"
        );
        assert_loser_typed(&out_a, "(c)");
        assert_loser_typed(&out_b, "(c)");
        if let Ok((_, map)) = gather_map(&root, "g") {
            let expect = if out_b.status.success() {
                erasure_tree_map(&other_c)
            } else {
                erasure_tree_map(&root.join("tree"))
            };
            assert_eq!(map, expect, "(c): gather must equal the winner");
        }
        let resume_input = if out_b.status.success() {
            other_c.clone()
        } else {
            root.join("tree")
        };
        super::erasure_spread_opts(&resume_input, &sites, 3, 2, &erasure_fault_opts("w-final"))
            .unwrap();
        let (_, map) = gather_map(&root, "g2").unwrap();
        assert_eq!(
            map,
            erasure_tree_map(&resume_input),
            "(c): resume must converge"
        );

        // ---- (d) post-reboot manifest tear between kill and resume
        // while an 8x-skewed contender holds a lease on the lineage.
        let root = temp.path().join("d-tear-skewed-contender");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let other_d = erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        let killed = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(killed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        // Reboot damage: the one committed manifest comes back torn.
        if let Some(entry) = std::fs::read_dir(root.join("s0/manifest"))
            .unwrap()
            .flatten()
            .find(|e| e.file_name().to_string_lossy().starts_with("a.txt.e"))
        {
            let path = entry.path();
            let len = std::fs::metadata(&path).unwrap().len();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(len / 2)
                .unwrap();
        }
        // 8x-skewed contender claims the lineage while the torn
        // manifest sits; then the honest resume must still converge.
        let skewed = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "4_000"),
                ("AGENTFS_CHILD_WAIT_MS", "20_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "8/1"),
            ],
        );
        let out_s = erasure_wait_bounded(skewed, std::time::Duration::from_secs(240));
        assert_loser_typed(&out_s, "(d)");
        let resume_input = if out_s.status.success() {
            other_d.clone()
        } else {
            root.join("tree")
        };
        super::erasure_spread_opts(&resume_input, &sites, 3, 2, &erasure_fault_opts("w-final"))
            .unwrap();
        let (_, map) = gather_map(&root, "g").unwrap();
        assert_eq!(
            map,
            erasure_tree_map(&resume_input),
            "(d): resume must converge"
        );

        // ---- (e) N1 containment re-check: first-contact all-sites
        // hiding, then the hidden peer's lease reappears torn mid-
        // commit — still degrades to typed refusal, no mixed gather.
        let root = temp.path().join("e-n1-recheck");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let _other_e = erasure_divergent_input(&root, "other");
        // Alpha is blind to beta on every site from the start; beta's
        // own lease writes come back torn so beta cannot complete.
        let alpha = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-beta"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(400));
        let beta = erasure_spawn_child(
            "erasure_triple_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s"),
            ],
        );
        let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
        assert!(
            out_a.status.success(),
            "(e): blind writer should commit vacuously: {out_a:?}"
        );
        assert!(
            !out_b.status.success()
                && erasure_is_typed_refusal(&String::from_utf8_lossy(&out_b.stderr)),
            "(e): torn-lease peer must be refused typed: {}",
            String::from_utf8_lossy(&out_b.stderr)
        );
        let (report, map) = gather_map(&root, "g").unwrap();
        assert_eq!(
            report["files_incomplete"].as_u64().unwrap(),
            0,
            "(e): no partial generation may be readable"
        );
        assert_eq!(
            map,
            erasure_tree_map(&root.join("tree")),
            "(e): gather = blind writer's gen"
        );
    }

    /// Step-clock battery: every coordination wait must terminate in
    /// bounded *elapsed real time* even when the wall clock steps
    /// backwards, oscillates, or jumps. Elapsed is measured on the
    /// parent's monotonic clock — a child that only "passes" because
    /// the harness timed it out fails the assert.
    #[test]
    fn erasure_step_clock_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        // Spawn a child with the given extra envs, wait, and return
        // (output, real elapsed).
        let spawn_wait = |envs: &[(&'static str, &'static str)],
                          root: &std::path::Path,
                          bound_s: u64|
         -> (std::process::Output, std::time::Duration) {
            let started = std::time::Instant::now();
            let child = erasure_spawn_child("erasure_step_clock_battery", root, envs);
            let out = erasure_wait_bounded(child, std::time::Duration::from_secs(bound_s));
            (out, started.elapsed())
        };
        let typed = |out: &std::process::Output| {
            out.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr))
                || out.status.code() == Some(137)
        };

        // ---- (a) backwards step mid-wait: a live contender blocks the
        // backwards-clock writer's claim — it must be refused in real
        // time, not hang on an unreachable wall-clock deadline.
        let root = temp.path().join("a-midwait");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let holder = erasure_spawn_child(
            "erasure_step_clock_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "intent-settle-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "15_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(800));
        let (out, elapsed) = spawn_wait(
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "1/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
            ],
            &root,
            120,
        );
        assert!(
            typed(&out),
            "(a) outcome must be typed or successful: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !out.status.success(),
            "(a) a contender must not win over a live lease"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "(a) backwards-clock wait must terminate in real time, took {elapsed:?}"
        );
        let _ = erasure_wait_bounded(holder, std::time::Duration::from_secs(240));

        // ---- (b) backwards step mid-commit: the step lands between
        // claim and manifest commit — the spread finishes or refuses,
        // always inside a real-time bound.
        let root = temp.path().join("b-midcommit");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let (out, elapsed) = spawn_wait(
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "4/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
            ],
            &root,
            120,
        );
        assert!(typed(&out), "(b) must complete or refuse typed");
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "(b) backwards-clock commit must terminate, took {elapsed:?}"
        );
        if out.status.success() {
            let output = root.join("g");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&root.join("tree"))
            );
        }
        // Resume with a clean clock converges whatever happened.
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        )
        .unwrap();
        let output = root.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- (c) oscillation: the clock steps forward then backwards
        // every 500ms across every phase — must terminate bounded.
        let root = temp.path().join("c-oscillate");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let (out, elapsed) = spawn_wait(
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "2/1"),
                ("AGENTFS_ERASURE_CLOCK_OSCILLATE_MS", "500"),
            ],
            &root,
            120,
        );
        assert!(typed(&out), "(c) must complete or refuse typed");
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "(c) oscillating clock must terminate, took {elapsed:?}"
        );
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        )
        .unwrap();
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- (d) backwards step during prune: a dead writer's residue
        // plus a backwards-clock pruner — bounded and lawful.
        let root = temp.path().join("d-prune");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let killed = erasure_spawn_child(
            "erasure_step_clock_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(killed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        std::thread::sleep(std::time::Duration::from_secs(3));
        let started = std::time::Instant::now();
        let prune = erasure_spawn_child(
            "erasure_step_clock_battery",
            &root,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_500"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "4/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
            ],
        );
        let out = erasure_wait_bounded(prune, std::time::Duration::from_secs(120));
        let elapsed = started.elapsed();
        assert!(
            out.status.success() || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
            "(d) prune must apply or refuse typed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "(d) prune under backwards clock must terminate, took {elapsed:?}"
        );
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        )
        .unwrap();
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- (e) single large step: a 2-hour backwards jump mid-run
        // (SKEW applied at start — every deadline written is hours in
        // the past by real time).
        let root = temp.path().join("e-bigstep");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let (out, elapsed) = spawn_wait(
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "-7_200_000"),
            ],
            &root,
            120,
        );
        assert!(typed(&out), "(e) must complete or refuse typed");
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "(e) 2h-stepped clock must terminate, took {elapsed:?}"
        );
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        )
        .unwrap();
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- (f) the original case-(c) composition: backwards clock +
        // torn lease + site-scoped hiding — now must terminate typed,
        // not hang.
        let root = temp.path().join("f-triple");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        let (out_a, elapsed_a) = spawn_wait(
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "4/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s3,lease-w@s4"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-beta@s2"),
            ],
            &root,
            120,
        );
        assert!(
            elapsed_a < std::time::Duration::from_secs(60),
            "(f) case-(c) writer must terminate in real time, took {elapsed_a:?}"
        );
        let (out_b, _) = spawn_wait(
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
            &root,
            240,
        );
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(f) must not double-win");
        for out in [&out_a, &out_b] {
            if !out.status.success() {
                assert!(
                    erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
                    "(f) loser must be typed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
        }
        let resume_input = if out_b.status.success() {
            root.join("other")
        } else {
            root.join("tree")
        };
        super::erasure_spread_opts(&resume_input, &sites, 3, 2, &erasure_fault_opts("w-final"))
            .unwrap();
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&resume_input));
    }

    /// Quad-fault spot checks: the two compositions most likely to
    /// break the monotonic wait bound — backwards clock interacting
    /// with power-cut damage, incarnation contention, kill points and
    /// zombie resume simultaneously.
    #[test]
    fn erasure_quad_fault_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let typed = |out: &std::process::Output| {
            out.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr))
                || out.status.code() == Some(137)
        };

        // ---- (a) backwards clock + torn lease + lost manifest +
        // same-name foreign-nonce contender: the backwards-clock
        // writer's coordination evidence is half-destroyed while a
        // zombie using its own name races it.
        let root = temp.path().join("qa");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        let a = erasure_spawn_child(
            "erasure_quad_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "2/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s3"),
                ("AGENTFS_ERASURE_LOST", "manifest@s4"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
        let z = erasure_spawn_child(
            "erasure_quad_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "other"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
            ],
        );
        let out_a = erasure_wait_bounded(a, std::time::Duration::from_secs(240));
        let out_z = erasure_wait_bounded(z, std::time::Duration::from_secs(240));
        let oks = [out_a.status.success(), out_z.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(a) never two winners");
        for out in [&out_a, &out_z] {
            assert!(typed(out), "(a) outcome must be typed or successful");
        }
        // A clean recovery writer converges; gather matches exactly one
        // committed input.
        let res = super::erasure_spread_opts(
            &root.join(if out_z.status.success() {
                "other"
            } else {
                "tree"
            }),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        );
        if res.is_ok() {
            let output = root.join("g");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
            let tree = erasure_tree_map(&output);
            assert!(
                tree == erasure_tree_map(&root.join("tree"))
                    || tree == erasure_tree_map(&root.join("other")),
                "(a) gather must equal exactly one committed input"
            );
        }

        // ---- (b) backwards clock + prune-mid kill + torn coordination
        // object + zombie resume racing the repair.
        let root = temp.path().join("qb");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        // Dead writer leaves a claimed-but-uncommitted generation.
        let killed = erasure_spawn_child(
            "erasure_quad_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(killed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        std::thread::sleep(std::time::Duration::from_secs(3));
        // Prune child with backwards clock dies mid-apply (or finishes —
        // the kill point may not be reached if it refuses first).
        let prune = erasure_spawn_child(
            "erasure_quad_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_500"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "4/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
                ("AGENTFS_ERASURE_FAULT", "prune-mid"),
                ("AGENTFS_CHILD_KILLPOINT", "1"),
            ],
        );
        let out_p = erasure_wait_bounded(prune, std::time::Duration::from_secs(120));
        assert!(typed(&out_p), "(b) prune outcome must be typed/killed");
        // Parent tears a coordination object while a zombie resumes —
        // same post-reboot damage shape the fuzz applies to manifests.
        for site_index in 0..5 {
            let site_dir = root.join(format!("s{site_index}"));
            for entry in std::fs::read_dir(&site_dir)
                .map(|d| d.flatten().collect::<Vec<_>>())
                .unwrap_or_default()
            {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with("lease-") {
                    if let Ok(len) = std::fs::metadata(entry.path()).map(|m| m.len()) {
                        let _ = std::fs::OpenOptions::new()
                            .write(true)
                            .open(entry.path())
                            .and_then(|f| f.set_len(len / 2));
                    }
                }
            }
        }
        let started = std::time::Instant::now();
        let zombie = erasure_spawn_child(
            "erasure_quad_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(200));
        let out_z = erasure_wait_bounded(zombie, std::time::Duration::from_secs(240));
        let elapsed = started.elapsed();
        assert!(
            typed(&out_z),
            "(b) zombie outcome must be typed or successful: {}",
            String::from_utf8_lossy(&out_z.stderr)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(120),
            "(b) zombie resume must terminate bounded, took {elapsed:?}"
        );
        // Re-run prune to completion — must converge.
        let prune2 = erasure_spawn_child(
            "erasure_quad_fault_battery",
            &root,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_500"),
            ],
        );
        let out_p2 = erasure_wait_bounded(prune2, std::time::Duration::from_secs(120));
        assert!(
            out_p2.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out_p2.stderr)),
            "(b) re-prune must finish or refuse typed: {}",
            String::from_utf8_lossy(&out_p2.stderr)
        );
        let output = root.join("g");
        if super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).is_ok() {
            let tree = erasure_tree_map(&output);
            assert!(
                tree == erasure_tree_map(&root.join("tree"))
                    || tree == erasure_tree_map(&root.join("other")),
                "(b) gather must equal exactly one committed input"
            );
        }
    }

    /// Forward-step battery: a clock stepped hours *ahead* writes
    /// deadlines peers can never out-wait — the lease looks immortal.
    /// Peers must refuse bounded-typed, never hang, never double-win.
    #[test]
    fn erasure_forward_step_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let typed = |out: &std::process::Output| {
            out.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr))
                || out.status.code() == Some(137)
        };

        // ---- (a) +2h-stepped holder vs honest contender: the holder's
        // deadlines sit two hours beyond real time; ratchet evidence
        // keeps ratcheting (live-looking) — the contender can neither
        // supersede nor wait it out, so it must refuse bounded-typed.
        let root = temp.path().join("a-holder");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let holder = erasure_spawn_child(
            "erasure_forward_step_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "60_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_FAULT", "intent-settle-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "20_000"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "7_200_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(800));
        let started = std::time::Instant::now();
        let contender = erasure_spawn_child(
            "erasure_forward_step_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
            ],
        );
        let out_b = erasure_wait_bounded(contender, std::time::Duration::from_secs(120));
        let elapsed = started.elapsed();
        assert!(
            typed(&out_b),
            "(a) contender outcome must be typed or successful: {}",
            String::from_utf8_lossy(&out_b.stderr)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "(a) forward-stepped holder must not hang a peer, took {elapsed:?}"
        );
        let out_a = erasure_wait_bounded(holder, std::time::Duration::from_secs(240));
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(a) never two winners");

        // ---- (b) +24h-stepped contender racing an honest holder: the
        // stepped writer's evidence is immortal-looking but otherwise
        // ordinary — outcome is still <=1 winner and typed losers.
        let root = temp.path().join("b-contender");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let honest = erasure_spawn_child(
            "erasure_forward_step_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "intent-settle-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "8_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(400));
        let started = std::time::Instant::now();
        let stepped = erasure_spawn_child(
            "erasure_forward_step_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "86_400_000"),
            ],
        );
        let out_s = erasure_wait_bounded(stepped, std::time::Duration::from_secs(180));
        let elapsed = started.elapsed();
        assert!(
            typed(&out_s),
            "(b) stepped contender outcome must be typed or successful: {}",
            String::from_utf8_lossy(&out_s.stderr)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(120),
            "(b) stepped contender must terminate bounded, took {elapsed:?}"
        );
        let out_h = erasure_wait_bounded(honest, std::time::Duration::from_secs(240));
        let oks = [out_h.status.success(), out_s.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(b) never two winners");
        for out in [&out_h, &out_s] {
            if !out.status.success() {
                assert!(
                    erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
                    "(b) loser must be typed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
        }

        // ---- (c) forward-stepped zombie: a dead stepped writer's
        // immortal-looking residue vs a resume — bounded outcome.
        let root = temp.path().join("c-zombie");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let killed = erasure_spawn_child(
            "erasure_forward_step_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "86_400_000"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(killed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        std::thread::sleep(std::time::Duration::from_secs(3));
        let started = std::time::Instant::now();
        let resumed = erasure_spawn_child(
            "erasure_forward_step_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        erasure_divergent_input(&root, "other");
        let out_r = erasure_wait_bounded(resumed, std::time::Duration::from_secs(240));
        let elapsed = started.elapsed();
        assert!(
            typed(&out_r),
            "(c) resume outcome must be typed or successful: {}",
            String::from_utf8_lossy(&out_r.stderr)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(120),
            "(c) stepped-zombie resume must terminate bounded, took {elapsed:?}"
        );
        // Whatever committed, gather is one complete input or absent.
        let output = root.join("g");
        if super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).is_ok() {
            let tree = erasure_tree_map(&output);
            assert!(
                tree == erasure_tree_map(&root.join("tree"))
                    || tree == erasure_tree_map(&root.join("other")),
                "(c) gather must equal exactly one committed input"
            );
        }
        let _ = sites;
    }

    /// Three-writer composition: three divergent writers with faults
    /// distributed across them — scan-hiding on one, power-cut on
    /// another, skew on the third. At most one non-vacuous winner,
    /// typed losers, deterministic gather.
    #[test]
    fn erasure_three_writer_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();

        // ---- (a) hiding + torn lease + slow clock, one per writer.
        let root = temp.path().join("a-spread");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        erasure_divergent_input(&root, "third");
        let a = erasure_spawn_child(
            "erasure_three_writer_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-beta"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
        let b = erasure_spawn_child(
            "erasure_three_writer_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s2,lease-w@s3"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
        let c = erasure_spawn_child(
            "erasure_three_writer_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-gamma"),
                ("AGENTFS_CHILD_INPUT", "c"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "1/4"),
            ],
        );
        let out_a = erasure_wait_bounded(a, std::time::Duration::from_secs(240));
        let out_b = erasure_wait_bounded(b, std::time::Duration::from_secs(240));
        let out_c = erasure_wait_bounded(c, std::time::Duration::from_secs(240));
        // alpha's vacuous Ok (it hid w-beta's evidence) proves nothing;
        // count only non-vacuous winners.
        let nonvac = [
            (out_a.status.success(), true), // scan hid a peer -> vacuous-eligible
            (out_b.status.success(), false),
            (out_c.status.success(), false),
        ]
        .iter()
        .filter(|(ok, vac)| *ok && !vac)
        .count();
        assert!(
            nonvac <= 1,
            "(a) at most one non-vacuous winner, a={:?} b={:?} c={:?}",
            out_a.status,
            out_b.status,
            out_c.status
        );
        for (name, out) in [("a", &out_a), ("b", &out_b), ("c", &out_c)] {
            if !out.status.success() {
                assert!(
                    erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
                    "(a) {name} must refuse typed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
        }
        // Gather: one committed input exactly, or absent.
        let output = root.join("g");
        if super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).is_ok() {
            let tree = erasure_tree_map(&output);
            assert!(
                tree == erasure_tree_map(&root.join("tree"))
                    || tree == erasure_tree_map(&root.join("other"))
                    || tree == erasure_tree_map(&root.join("third")),
                "(a) gather must equal exactly one committed input"
            );
        }
        // A clean recovery writer converges to one generation.
        let sites = erasure_fault_local_sites(&root);
        if super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        )
        .is_ok()
        {
            let output = root.join("g2");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&root.join("tree"))
            );
        }

        // ---- (b) three writers, two same-named + backwards clock on
        // the third: one lease lineage with a foreign nonce plus an
        // independent backwards-clock writer.
        let root = temp.path().join("b-incarn");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let a = erasure_spawn_child(
            "erasure_three_writer_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(250));
        let z = erasure_spawn_child(
            "erasure_three_writer_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(250));
        let r = erasure_spawn_child(
            "erasure_three_writer_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-gamma"),
                ("AGENTFS_CHILD_INPUT", "c"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "2/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
            ],
        );
        erasure_divergent_input(&root, "third");
        let out_a = erasure_wait_bounded(a, std::time::Duration::from_secs(240));
        let out_z = erasure_wait_bounded(z, std::time::Duration::from_secs(240));
        let out_r = erasure_wait_bounded(r, std::time::Duration::from_secs(240));
        // Same-name pair serialises to <=1 Ok between them.
        let name_oks = [out_a.status.success(), out_z.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(name_oks <= 1, "(b) same-name pair must serialise");
        for (name, out) in [("a", &out_a), ("z", &out_z), ("r", &out_r)] {
            if !out.status.success() {
                assert!(
                    erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr))
                        || out.status.code() == Some(137),
                    "(b) {name} must refuse typed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
        }
    }

    /// Mixed-transport variants of the newest compositions: the same
    /// faults over 2 local + 3 SSH sites, proving the bounds hold when
    /// coordination round trips cost real network time.
    #[test]
    fn erasure_mixed_step_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(true);
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        if erasure_fault_mixed_sites(root).is_none() {
            eprintln!("skipping: ssh localhost unavailable");
            return;
        }
        erasure_fault_fixture(root);
        erasure_divergent_input(root, "other");

        // ---- backwards-clock contender + parent-side manifest tear on
        // an SSH-managed dir + honest holder over mixed sites.
        let holder = erasure_spawn_child(
            "erasure_mixed_step_battery",
            root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "60_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_FAULT", "intent-settle-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "15_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(1_200));
        let started = std::time::Instant::now();
        let stepped = erasure_spawn_child(
            "erasure_mixed_step_battery",
            root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", "2/1"),
                ("AGENTFS_ERASURE_CLOCK_REVERSE", "1"),
            ],
        );
        let out_s = erasure_wait_bounded(stepped, std::time::Duration::from_secs(300));
        let elapsed = started.elapsed();
        assert!(
            out_s.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out_s.stderr))
                || out_s.status.code() == Some(137),
            "mixed backwards contender must be typed: {}",
            String::from_utf8_lossy(&out_s.stderr)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(180),
            "mixed backwards contender must terminate bounded, took {elapsed:?}"
        );
        // Parent-side damage on an SSH-dir while the holder finishes:
        // a manifest in r3 comes back torn.
        for dir in ["r2", "r3", "r4"] {
            let mdir = root.join(dir).join("manifest");
            if let Some(entry) = std::fs::read_dir(&mdir)
                .map(|d| d.flatten().collect::<Vec<_>>())
                .unwrap_or_default()
                .into_iter()
                .find(|e| e.file_name().to_string_lossy().contains(".e"))
            {
                let len = std::fs::metadata(entry.path())
                    .map(|m| m.len())
                    .unwrap_or(0);
                let _ = std::fs::OpenOptions::new()
                    .write(true)
                    .open(entry.path())
                    .and_then(|f| f.set_len(len / 2));
                break;
            }
        }
        let out_h = erasure_wait_bounded(holder, std::time::Duration::from_secs(300));
        let oks = [out_h.status.success(), out_s.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "mixed: never two winners");
        // Gather over the mixed map must yield one committed input at most.
        let mapped: Vec<Option<(usize, super::ErasureSite)>> = erasure_fault_mixed_sites(root)
            .unwrap()
            .into_iter()
            .enumerate()
            .map(|(i, s)| Some((i, s)))
            .collect();
        let output = root.join("g");
        if super::erasure_gather_sites(&mapped, &output).is_ok() {
            let tree = erasure_tree_map(&output);
            assert!(
                tree == erasure_tree_map(&root.join("tree"))
                    || tree == erasure_tree_map(&root.join("other")),
                "mixed: gather must equal exactly one committed input"
            );
        }
    }

    /// Concurrent-reader battery: gather and prune are observers — a
    /// reader racing a live commit must see at most one sealed
    /// generation per file (complete, incomplete, or absent), never a
    /// merge, never a torn file reported as good.
    #[test]
    fn erasure_concurrent_reader_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let assert_gather_lawful = |root: &std::path::Path, tag: &str| {
            let output = root.join(format!("g-{tag}"));
            match super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output) {
                Ok(report) => {
                    let map = erasure_tree_map(&output);
                    for (rel, bytes) in &map {
                        let allowed = ["tree", "other", "third"]
                            .iter()
                            .filter_map(|d| std::fs::read(root.join(d).join(rel)).ok())
                            .any(|candidate| candidate == *bytes);
                        assert!(
                            allowed,
                            "{tag}: gathered {rel} matches no committed input — mixed read"
                        );
                    }
                    report["files_incomplete"].as_u64().unwrap_or(0)
                }
                Err(_) => u64::MAX,
            }
        };

        // ---- (a)/(b) gather inside the publish window: writer
        // suspended at post-manifest then at confirm-mid — the reader
        // sees the generation complete, incomplete, or absent.
        for (tag, point) in [
            ("post-manifest", "post-manifest-slow"),
            ("confirm", "confirm-mid-slow"),
        ] {
            let root = temp.path().join(tag);
            std::fs::create_dir_all(&root).unwrap();
            erasure_fault_fixture(&root);
            let writer = erasure_spawn_child(
                "erasure_concurrent_reader_battery",
                &root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-alpha"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "60_000"),
                    ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                    ("AGENTFS_ERASURE_FAULT", point),
                    ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "6_000"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(2_500));
            let _ = assert_gather_lawful(&root, tag);
            let out = erasure_wait_bounded(writer, std::time::Duration::from_secs(240));
            assert!(
                out.status.success()
                    || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
                "{tag}: writer outcome must be Ok or typed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }

        // ---- (c) gather racing TWO live commits: whichever files it
        // assembles, each is byte-identical to one committed input.
        let root = temp.path().join("c-race");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let a = erasure_spawn_child(
            "erasure_concurrent_reader_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "60_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "8_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
        let b = erasure_spawn_child(
            "erasure_concurrent_reader_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "60_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
                ("AGENTFS_ERASURE_FAULT", "pre-commit-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "6_000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(2_000));
        let _ = assert_gather_lawful(&root, "c-race");
        let out_a = erasure_wait_bounded(a, std::time::Duration::from_secs(300));
        let out_b = erasure_wait_bounded(b, std::time::Duration::from_secs(300));
        let oks = [out_a.status.success(), out_b.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(c) never two winners");
        // Post-race gather still deterministic and lawful.
        let g1 = assert_gather_lawful(&root, "c-post1");
        let g2 = assert_gather_lawful(&root, "c-post2");
        if g1 != u64::MAX && g2 != u64::MAX {
            assert_eq!(
                erasure_tree_map(&root.join("g-c-post1")),
                erasure_tree_map(&root.join("g-c-post2")),
                "(c) post-race gather must be deterministic"
            );
        }

        // ---- (d) prune racing gather over dead-writer residue.
        let root = temp.path().join("d-prune");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let killed = erasure_spawn_child(
            "erasure_concurrent_reader_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(killed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        std::thread::sleep(std::time::Duration::from_secs(3));
        let sites = erasure_fault_local_sites(&root);
        let root_c = root.clone();
        let gather_thread = std::thread::spawn(move || {
            let output = root_c.join("g-d");
            let _ = super::erasure_gather_sites(&erasure_fault_mapped_sites(&root_c), &output);
        });
        // Prune concurrently — may apply or refuse typed, never corrupt.
        let prune_res = super::erasure_prune_sites(&sites, true, 1_500);
        gather_thread.join().unwrap();
        match &prune_res {
            Ok(_) => {}
            Err(err) => assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(d) concurrent prune must apply or refuse typed: {err:#}"
            ),
        }
        let _ = assert_gather_lawful(&root, "d-final");

        // ---- (e) two pruners racing the same residue.
        let root = temp.path().join("e-pruners");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let killed = erasure_spawn_child(
            "erasure_concurrent_reader_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(killed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        std::thread::sleep(std::time::Duration::from_secs(3));
        let p1 = erasure_spawn_child(
            "erasure_concurrent_reader_battery",
            &root,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_200"),
            ],
        );
        let p2 = erasure_spawn_child(
            "erasure_concurrent_reader_battery",
            &root,
            &[
                ("AGENTFS_CHILD_MODE", "prune"),
                ("AGENTFS_CHILD_TTL_MS", "1_800"),
            ],
        );
        for (name, p) in [("p1", p1), ("p2", p2)] {
            let out = erasure_wait_bounded(p, std::time::Duration::from_secs(120));
            assert!(
                out.status.success()
                    || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr))
                    || out.status.code() == Some(137),
                "(e) {name} must apply or refuse typed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let _ = assert_gather_lawful(&root, "e-final");
    }

    /// Quorum-boundary battery: every battery above fixes 3,2 over 5
    /// sites. Here: config-time refusals, smaller quorums, minimal
    /// quorums, and sites lost mid-phase (chmod-unreadable local
    /// dirs = unreachable transport).
    #[test]
    fn erasure_quorum_boundary_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();

        // ---- (a) config-time refusals: quorum too big for the set.
        let root = temp.path().join("a-config");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        for (data, parity) in [(4usize, 3usize), (3, 3), (6, 0)] {
            let err = super::erasure_spread_opts(
                &root.join("tree"),
                &sites,
                data,
                parity,
                &erasure_fault_opts("w-alpha"),
            )
            .unwrap_err();
            assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(a) {data}+{parity} over 5 sites must refuse typed, got {err:#}"
            );
        }

        // ---- (b) 2+2 over 5 sites: only the first 4 are placed;
        // commits and gathers behave identically.
        let root = temp.path().join("b-small");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            2,
            2,
            &erasure_fault_opts("w-alpha"),
        )
        .unwrap();
        // Gather with the same slice semantics: site set sliced to 4.
        let mapped: Vec<Option<(usize, super::ErasureSite)>> = (0..4)
            .map(|i| Some((i, super::ErasureSite::Local(root.join(format!("s{i}"))))))
            .collect();
        let output = root.join("g");
        super::erasure_gather_sites(&mapped, &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- (c) minimal quorum 2+1 over 3 sites with a divergent
        // concurrent writer: still <=1 winner, typed loser, lawful
        // gather.
        let root = temp.path().join("c-minimal");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let make_sites = |root: &std::path::Path| -> Vec<super::ErasureSite> {
            (0..3)
                .map(|i| super::ErasureSite::Local(root.join(format!("s{i}"))))
                .collect()
        };
        let root_a = root.clone();
        let a = std::thread::spawn(move || {
            super::erasure_spread_opts(
                &root_a.join("tree"),
                &make_sites(&root_a),
                2,
                1,
                &erasure_coord_opts("w-alpha"),
            )
        });
        let root_b = root.clone();
        std::thread::sleep(std::time::Duration::from_millis(50));
        let b = std::thread::spawn(move || {
            super::erasure_spread_opts(
                &root_b.join("other"),
                &make_sites(&root_b),
                2,
                1,
                &erasure_coord_opts("w-beta"),
            )
        });
        let res_a = a.join().unwrap();
        let res_b = b.join().unwrap();
        let oks = [res_a.is_ok(), res_b.is_ok()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert!(oks <= 1, "(c) never two winners: a={res_a:?} b={res_b:?}");
        for res in [&res_a, &res_b] {
            if let Err(err) = res {
                assert!(
                    erasure_is_typed_refusal(&format!("{err:#}")),
                    "(c) loser must refuse typed: {err:#}"
                );
            }
        }
        let mapped: Vec<Option<(usize, super::ErasureSite)>> = (0..3)
            .map(|i| Some((i, super::ErasureSite::Local(root.join(format!("s{i}"))))))
            .collect();
        let output = root.join("g");
        if super::erasure_gather_sites(&mapped, &output).is_ok() {
            let tree = erasure_tree_map(&output);
            assert!(
                tree == erasure_tree_map(&root.join("tree"))
                    || tree == erasure_tree_map(&root.join("other")),
                "(c) gather must equal exactly one committed input"
            );
        }

        // ---- (d) site lost mid-commit: s4 unreadable during a spread.
        // Placement needs every site — a lost site is a typed refusal
        // for the writer and a degraded (never mixed) read for gather.
        let root = temp.path().join("d-sitedown");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let root_w = root.clone();
        let spread = std::thread::spawn(move || {
            let sites = erasure_fault_local_sites(&root_w);
            super::erasure_spread_opts(
                &root_w.join("tree"),
                &sites,
                3,
                2,
                &erasure_coord_opts("w-alpha"),
            )
        });
        std::thread::sleep(std::time::Duration::from_millis(300));
        // Take s4 down mid-spread.
        use std::os::unix::fs::PermissionsExt;
        let s4 = root.join("s4");
        let _ = std::fs::set_permissions(&s4, std::fs::Permissions::from_mode(0o000));
        let res = spread.join().unwrap();
        let _ = std::fs::set_permissions(&s4, std::fs::Permissions::from_mode(0o755));
        match &res {
            Ok(_) => {}
            Err(err) => assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(d) spread over a lost site must refuse typed, got {err:#}"
            ),
        }
        // Gather must stay lawful with s4 back: sealed bytes or absent.
        let output = root.join("g");
        if super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).is_ok() {
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&root.join("tree"))
            );
        }
        // Clean spread after the loss converges byte-identically.
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-final"),
        )
        .unwrap();
        let output = root.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- (e) quorum exhausted mid-commit: two sites down at 3,2.
        let root = temp.path().join("e-quorum");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        // Seal a good generation first.
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        )
        .unwrap();
        // Down two sites, then a divergent spread: it cannot place
        // 5 shards on 3 live sites.
        for idx in [3, 4] {
            let _ = std::fs::set_permissions(
                root.join(format!("s{idx}")),
                std::fs::Permissions::from_mode(0o000),
            );
        }
        erasure_divergent_input(&root, "other");
        let res = super::erasure_spread_opts(
            &root.join("other"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-beta"),
        );
        assert!(
            res.is_err() && erasure_is_typed_refusal(&format!("{:#}", res.unwrap_err())),
            "(e) spread under exhausted quorum must refuse typed"
        );
        for idx in [3, 4] {
            let _ = std::fs::set_permissions(
                root.join(format!("s{idx}")),
                std::fs::Permissions::from_mode(0o755),
            );
        }
        // The sealed generation survives untouched.
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );
    }

    /// Forgery battery: objects that parse fine but lie — adversarial
    /// epochs, wrong digests, fabricated nonces. Every reader and
    /// claimant must treat them as bounded evidence or skip them,
    /// never panic, never wrap, never serve bytes they did not
    /// honestly describe.
    #[test]
    fn erasure_forge_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let write_site_file = |root: &std::path::Path, site: usize, name: &str, bytes: &[u8]| {
            let dir = root.join(format!("s{site}"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(name), bytes).unwrap();
        };

        // ---- (a) forged holder at u64::MAX: the epoch floor is
        // exhausted — every claimant must refuse typed, never panic
        // on floor+1 and never wrap to epoch 0.
        let root = temp.path().join("a-maxepoch");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        for i in 0..5 {
            write_site_file(&root, i, "lease-holder-e18446744073709551615.json", b"{}");
        }
        let res = super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        );
        match res {
            Err(err) => assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(a) exhausted epoch space must refuse typed, got {err:#}"
            ),
            Ok(_) => panic!("(a) spread committed over u64::MAX evidence"),
        }

        // ---- (b) forged holder at u64::MAX-1 on a quorum of sites:
        // the claim can still land at exactly MAX — checked_add must
        // succeed for the boundary value, not just refuse blindly.
        // (Sub-quorum, the lone plant would not even ratchet the floor —
        // corroboration keeps it from certifying history.)
        let root = temp.path().join("b-maxminus");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        for i in 0..3 {
            write_site_file(&root, i, "lease-holder-e18446744073709551614.json", b"{}");
        }
        let res = super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        );
        // Ok or typed refusal — what matters is no panic and no
        // epoch-0 objects anywhere.
        if let Err(err) = &res {
            assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(b) boundary claim must be Ok or typed, got {err:#}"
            );
        }
        for i in 0..5 {
            for entry in std::fs::read_dir(root.join(format!("s{i}")))
                .map(|d| d.flatten().collect::<Vec<_>>())
                .unwrap_or_default()
            {
                let name = entry.file_name().to_string_lossy().to_string();
                assert!(
                    !name.contains(".e0.") && !name.ends_with("e0.json"),
                    "(b) epoch-0 object written — epoch wrapped: {name}"
                );
            }
        }

        // ---- (c) forged manifest: valid JSON at a senior epoch but
        // with shard digests that do not match the honest generation's
        // shards — gather must never serve bytes it cannot verify.
        let root = temp.path().join("c-digestforge");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        )
        .unwrap();
        // Find a committed manifest and forge a senior copy with bad
        // digests.
        let mdir = root.join("s1").join("manifest");
        let real = std::fs::read_dir(&mdir)
            .unwrap()
            .flatten()
            .find(|e| e.file_name().to_string_lossy().contains(".e"))
            .unwrap();
        let mut forged: serde_json::Value =
            serde_json::from_slice(&std::fs::read(real.path()).unwrap()).unwrap();
        forged["shard_digests"] = serde_json::json!(["00".repeat(32)]);
        forged["epoch"] = serde_json::json!(99u64);
        for i in 0..5 {
            write_site_file(
                &root,
                i,
                "manifest/a.txt.e99.w-forge.json",
                &serde_json::to_vec(&forged).unwrap(),
            );
        }
        // Gather: the forged senior manifest cannot verify its shards —
        // the honest generation must still be served, or nothing, but
        // never corrupt bytes tagged as this file.
        let output = root.join("g");
        if super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).is_ok() {
            let map = erasure_tree_map(&output);
            if let Some(bytes) = map.get("a.txt") {
                assert_eq!(
                    *bytes,
                    std::fs::read(root.join("tree").join("a.txt")).unwrap(),
                    "(c) gather served bytes the forged manifest described"
                );
            }
        }

        // ---- (d) silent shard bit-flip: same length, wrong bytes —
        // digest verification must catch it and rebuild from parity.
        let root = temp.path().join("d-bitflip");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        )
        .unwrap();
        // Flip bytes in a data shard on one site (keep length!).
        let ddir = root.join("s1").join("data");
        let mut shard = std::fs::read_dir(&ddir)
            .unwrap()
            .flatten()
            .next()
            .unwrap()
            .path();
        while shard.is_dir() {
            shard = std::fs::read_dir(&shard)
                .unwrap()
                .flatten()
                .next()
                .unwrap()
                .path();
        }
        assert!(shard.is_file(), "shard pick must be a file: {shard:?}");
        let mut bytes = std::fs::read(&shard).unwrap();
        for b in bytes.iter_mut().take(64) {
            *b ^= 0xFF;
        }
        std::fs::write(&shard, &bytes).unwrap();
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree")),
            "(d) corrupt shard must be digest-rejected, not served"
        );

        // ---- (e) forged same-name lease, fabricated nonce: a lease
        // that was never written by any real process — tracked as a
        // live contender, bounded typed outcome for the real writer.
        let root = temp.path().join("e-fakelease");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let forged_lease = serde_json::json!({
            "writer": "w-alpha",
            "epoch": 5u64,
            "deadline_unix_ms": 9_999_999_999_999u64,
            "nonce": 0xDEADBEEFu64,
        });
        for i in 0..5 {
            write_site_file(
                &root,
                i,
                "lease-w-alpha.json",
                &serde_json::to_vec(&forged_lease).unwrap(),
            );
        }
        // A fabricated lease cannot fake liveness: its deadline never
        // ratchets, so after one TTL the tracker proves it dead and the
        // same-name lineage is superseded — an Ok is then legal. What
        // must NOT happen is an *instant* win: the claim has to wait
        // out the freeze proof first.
        let started = std::time::Instant::now();
        let res = super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        );
        let elapsed = started.elapsed();
        match res {
            Ok(_) => assert!(
                elapsed >= std::time::Duration::from_millis(1_500),
                "(e) instant supersede of a fabricated lease — no freeze proof, took {elapsed:?}"
            ),
            Err(err) => assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(e) forged-name lease must be refused typed: {err:#}"
            ),
        }
        assert!(
            elapsed < std::time::Duration::from_secs(120),
            "(e) forged lease must be bounded, took {elapsed:?}"
        );

        // ---- (f) forged intent at a huge-but-valid epoch: floor
        // ratchets off intent names, claim must land above it or
        // refuse — never panic, never regress.
        let root = temp.path().join("f-intentforge");
        std::fs::create_dir_all(&root).unwrap();
        erasure_fault_fixture(&root);
        let sites = erasure_fault_local_sites(&root);
        let forged_intent = serde_json::json!({
            "writer": "w-ghost",
            "epoch": 9_000_000u64,
            "deadline_unix_ms": 1u64,
            "nonce": 1u64,
            "files": {},
        });
        for i in 0..5 {
            write_site_file(
                &root,
                i,
                "intent-e9000000-w-ghost.json",
                &serde_json::to_vec(&forged_intent).unwrap(),
            );
        }
        let res = super::erasure_spread_opts(
            &root.join("tree"),
            &sites,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        );
        match res {
            Ok(_) => {
                let output = root.join("g");
                super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
                assert_eq!(
                    erasure_tree_map(&output),
                    erasure_tree_map(&root.join("tree"))
                );
            }
            Err(err) => assert!(
                erasure_is_typed_refusal(&format!("{err:#}")),
                "(f) forged intent claim must be Ok or typed, got {err:#}"
            ),
        }
    }

    /// Corroborated-epoch admission: coordination objects planted on a
    /// single site ratchet nothing — the floor, seniority, and the
    /// fencing sequence all demand the same quorum a committed
    /// generation needs. A lone planted `intent-e<u64::MAX>` used to
    /// permanently exhaust the fence (typed `Fenced` on every spread
    /// until manual deletion); now it is inert residue.
    #[test]
    fn erasure_corroborated_epoch_floor_ignores_lone_plants() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let input = erasure_fault_fixture(root);
        let sites = erasure_fault_local_sites(root);
        let site_dir = |i: usize| root.join(format!("s{i}"));

        // Seed a real e1 generation.
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real")).unwrap();

        // Lone-site forgery barrage on s2: a holder name, an intent
        // name, and a senior forged manifest for a rel the tree does
        // not contain — every name-only ratchet surface at once, all
        // at epoch 9999. (A forged manifest for a *written* rel is a
        // different story: the per-site write-once seal refuses to
        // shadow possibly-real evidence regardless of corroboration,
        // which is the designed Divergent contract.)
        let s2 = site_dir(2);
        std::fs::write(s2.join("lease-holder-e9999.json"), b"{}").unwrap();
        std::fs::write(s2.join("intent-e9999.w-evil.json"), b"{}").unwrap();
        std::fs::create_dir_all(s2.join("manifest")).unwrap();
        let forged = serde_json::json!({
            "version":1,"data":3,"parity":2,"original_len":4,
            "blake3":"ff".repeat(32),"shard_len":2,"shard_digests":[],
            "path":"ghost.txt","writer":"w-evil","epoch":9999,
        });
        std::fs::write(
            s2.join("manifest/ghost.txt.e9999.w-evil.json"),
            serde_json::to_vec(&forged).unwrap(),
        )
        .unwrap();

        // The spread commits normally at the NEXT honest epoch — the
        // lone plants did not ratchet the floor to 9999. (Identical
        // content means the e1 manifests are adopted, so the claimed
        // epoch — not manifest names — is the observable.)
        let report =
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-next"))
                .expect("lone-site forged coordination objects must not block the claim");
        assert_eq!(
            report["epoch"], 2,
            "claim must land at e2 — a lone planted epoch cannot skip the fencing sequence"
        );

        // Gather still serves the sealed bytes — the sub-quorum forged
        // manifest never certified history.
        let output = root.join("gathered");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&input));

        // Escalate the same plant to a quorum of sites: corroborated
        // evidence is admitted — the floor honestly ratchets to 9999
        // and the next claim lands at 10000 (quorum-write already owns
        // manifest arbitration, so this grants no new power).
        for i in [0, 1, 3] {
            std::fs::write(site_dir(i).join("lease-holder-e9999.json"), b"{}").unwrap();
        }
        let report =
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-third"))
                .expect("corroborated epochs ratchet the floor legitimately");
        assert_eq!(
            report["epoch"], 10000,
            "corroborated holder evidence must ratchet the floor"
        );

        // The u64::MAX exhaustion shape now needs a quorum too: a lone
        // max-epoch intent is residue, not a permanent fence.
        std::fs::write(
            site_dir(4).join("intent-e18446744073709551615.w-evil.json"),
            b"{}",
        )
        .unwrap();
        let report =
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-fourth"))
                .expect("a lone u64::MAX intent must not exhaust the fence");
        assert_eq!(
            report["epoch"], 10001,
            "claim must land at e10001 — lone max-epoch plants cannot exhaust the sequence"
        );
    }

    /// Divergent bodies under ONE manifest name: prune's
    /// reconstructability proof must measure content agreement exactly
    /// like gather's content-key quorum does. A winning (epoch, writer)
    /// name whose per-site bodies disagree is NOT a committed
    /// generation — counting name presence instead of key replication
    /// would let three divergent copies arbitrate the deletion of a
    /// real sealed generation that gather could then never elect.
    #[test]
    fn erasure_prune_divergent_same_name_bodies_do_not_count_replicated() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let input = erasure_fault_fixture(root);
        let sites = erasure_fault_local_sites(root);
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real")).unwrap();

        // Forge the senior manifest name `a.txt.e9.w-x` on three sites
        // with DIVERGENT bodies: s0 holds a byte-copy of the real e1
        // manifest (the real content key, rep 1), s1/s2 hold a forged
        // body (the forged key, rep 2). Name-level replication is 3 —
        // content-level is 1+2, and no key reaches the floor.
        let real_manifest = std::fs::read(root.join("s0/manifest/a.txt.e1.w-real.json")).unwrap();
        let forged = serde_json::json!({
            "version":1,"data":3,"parity":2,"original_len":4,
            "blake3":"ff".repeat(32),"shard_len":2,
            "shard_digests":vec![blake3::hash(b"junk").to_hex().to_string();5],
            "path":"a.txt","writer":"w-x","epoch":9,
        });
        for i in 0..3 {
            let body = if i == 0 {
                real_manifest.clone()
            } else {
                serde_json::to_vec(&forged).unwrap()
            };
            std::fs::write(root.join(format!("s{i}/manifest/a.txt.e9.w-x.json")), body).unwrap();
        }

        // No content key under the winning name reaches quorum, so the
        // prune MUST keep the e1 generation — and gather must still
        // serve the sealed bytes.
        let prune = super::erasure_prune_sites(&sites, true, 1_500).unwrap();
        let output = root.join("restored");
        let report =
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&input),
            "sealed generation must survive a divergent-name prune: {prune} then {report}"
        );
    }

    /// The generation seam: erasure paths are write-once — a sealed
    /// generation can never be silently superseded, only pruned. This
    /// battery proves the seam: different content over a sealed
    /// generation refuses typed, identical content adopts, the
    /// prune-then-respread lifecycle recommits cleanly, a straggler
    /// site holding sealed evidence still fences a new spread, gathers
    /// spanning a prune boundary serve whole files or nothing, and
    /// stale sub-floor residue never blocks the lifecycle.
    #[test]
    fn erasure_multigen_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            if std::env::var("AGENTFS_CHILD_MODE").ok().as_deref() == Some("prune") {
                let root = std::path::PathBuf::from(std::env::var("AGENTFS_FAULT_ROOT").unwrap());
                let sites = erasure_fault_local_sites(&root);
                match super::erasure_prune_sites(&sites, true, 1_500) {
                    Ok(_) => std::process::exit(0),
                    Err(error) => {
                        eprintln!("{error:#}");
                        std::process::exit(2);
                    }
                }
            }
            erasure_coord_child(false);
        }
        let manifest_epochs = |site_dir: &std::path::Path, relative: &str| -> Vec<u64> {
            let manifest_dir = site_dir
                .join("manifest")
                .join(std::path::Path::new(relative).parent().unwrap());
            let mut epochs: Vec<u64> = std::fs::read_dir(&manifest_dir)
                .map(|d| {
                    d.flatten()
                        .filter_map(|e| {
                            let name = e.file_name().to_string_lossy().into_owned();
                            match super::erasure_parse_manifest_name(&name) {
                                Some((rel, epoch, _)) if rel == relative => Some(epoch),
                                _ => None,
                            }
                        })
                        .collect()
                })
                .unwrap_or_default();
            epochs.sort_unstable();
            epochs
        };

        // (a) Write-once: a sealed generation refuses any different
        // content — same writer or new writer, the path is fenced until
        // pruned, and the sealed bytes survive untouched.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            std::fs::write(input.join("a.txt"), b"superseding-content".repeat(300)).unwrap();
            for writer in ["w-gen1", "w-usurper"] {
                let err =
                    super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts(writer))
                        .unwrap_err();
                assert!(
                    format!("{err:#}").contains("(Divergent)"),
                    "(a) sealed generation must fence {writer}'s new content: {err:#}"
                );
            }
            assert_eq!(
                manifest_epochs(&root.join("s0"), "a.txt"),
                vec![1],
                "(a) refused spreads must not leave manifest residue"
            );
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(std::fs::read(output.join("a.txt")).unwrap(), gen1_a);
        }

        // (b) Adoption: an identical re-commit is a no-op success, never
        // a divergence — manifest key is semantic, epochs/writers differ.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            for writer in ["w-gen1", "w-recommit"] {
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts(writer))
                    .unwrap_or_else(|err| panic!("(b) identical respread must adopt: {err:#}"));
            }
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(b) adopted generations gather the committed tree"
            );
        }

        // (c) Per-file generations compose: the next spread may add new
        // files and adopt unchanged ones — sealed files stay at their
        // own epoch, new files commit at the new floor, and gather
        // serves the union of the top generation per file.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let gen1_b = std::fs::read(input.join("sub/b.bin")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            // v2: a.txt removed (sealed gen-1 stays), b.bin adopted,
            // c.txt commits new at epoch 2.
            std::fs::remove_file(input.join("a.txt")).unwrap();
            std::fs::write(input.join("c.txt"), b"added-generation".repeat(250)).unwrap();
            let gen2_c = std::fs::read(input.join("c.txt")).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap_or_else(|err| panic!("(c) add-file respread must commit: {err:#}"));
            assert_eq!(
                manifest_epochs(&root.join("s0"), "a.txt"),
                vec![1],
                "(c) a removed file's sealed generation is untouched"
            );
            let c_epochs = manifest_epochs(&root.join("s0"), "c.txt");
            assert!(
                c_epochs.last().copied().unwrap_or(0) >= 2,
                "(c) the added file commits at the new epoch: {c_epochs:?}"
            );
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                std::fs::read(output.join("a.txt")).unwrap(),
                gen1_a,
                "(c) gather serves the sealed generation for removed files"
            );
            assert_eq!(std::fs::read(output.join("sub/b.bin")).unwrap(), gen1_b);
            assert_eq!(std::fs::read(output.join("c.txt")).unwrap(), gen2_c);
        }

        // (d) Straggler: a site unreachable during prune retains sealed
        // evidence — identical content still converges over it, while
        // divergent content keeps refusing typed.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let straggler = root.join("s4");
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&straggler).unwrap().permissions();
            let saved = perms.mode();
            perms.set_mode(0o000);
            std::fs::set_permissions(&straggler, perms.clone()).unwrap();
            let prune = super::erasure_prune_sites(&sites, true, 1_500);
            let mut perms = std::fs::metadata(&straggler).unwrap().permissions();
            perms.set_mode(saved);
            std::fs::set_permissions(&straggler, perms).unwrap();
            if let Ok(report) = prune {
                assert!(
                    !manifest_epochs(&root.join("s4"), "a.txt").is_empty(),
                    "(d) unreachable site keeps its sealed generation: {report}"
                );
            }
            // Identical content converges regardless — adoption is
            // content-keyed, not generation-keyed.
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap_or_else(|err| {
                    panic!("(d) identical respread must adopt over straggler evidence: {err:#}")
                });
            // Divergent content still meets the sealed manifest.
            std::fs::write(input.join("a.txt"), b"post-straggler".repeat(300)).unwrap();
            let err =
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen3"))
                    .unwrap_err();
            assert!(
                format!("{err:#}").contains("(Divergent)"),
                "(d) divergent content must meet the straggler's sealed generation: {err:#}"
            );
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(std::fs::read(output.join("a.txt")).unwrap(), gen1_a);
        }

        // (e) Gather spanning a prune boundary: a prune suspended
        // mid-deletion never lets a reader assemble a torn generation —
        // every published file is whole, or absent.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let gen1_b = std::fs::read(input.join("sub/b.bin")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            // Shadowed loser residue gives the pruner a deletion window.
            sites[0]
                .write_object_atomic(
                    "w-loser",
                    "manifest/junk.e1.w-loser.json",
                    b"{\"version\":1,\"data\":3,\"parity\":2,\"original_len\":1,\"blake3\":\"x\",\"shard_len\":1,\"shard_digests\":[]}",
                )
                .unwrap();
            let mut child = erasure_spawn_child(
                "erasure_multigen_battery",
                root,
                &[
                    ("AGENTFS_CHILD_MODE", "prune"),
                    ("AGENTFS_ERASURE_FAULT", "prune-mid-slow"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(400));
            let mid = root.join("restored-mid");
            if super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &mid).is_ok() {
                for (relative, want) in [("a.txt", &gen1_a), ("sub/b.bin", &gen1_b)] {
                    let path = mid.join(relative);
                    if path.exists() {
                        assert_eq!(
                            std::fs::read(&path).unwrap(),
                            *want,
                            "(e) mid-prune gather must serve whole files or nothing"
                        );
                    }
                }
            }
            let _ = child.wait();
        }

        // (f) Stale sub-floor residue never blocks the lifecycle:
        // expired ghost intent+lease beneath a sealed generation is
        // prunable, the sealed manifest survives, and a new file still
        // commits at the next epoch.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let past = super::erasure_now_unix_ms().saturating_sub(60_000);
            let ghost_lease = super::ErasureLease {
                writer: "w-ghost".to_string(),
                epoch: 1,
                deadline_unix_ms: past,
                nonce: 11,
            };
            let ghost_intent = super::ErasureIntent {
                writer: "w-ghost".to_string(),
                epoch: 1,
                deadline_unix_ms: past,
                nonce: 11,
                files: std::collections::BTreeMap::new(),
            };
            for site in &sites {
                site.write_object_atomic(
                    "w-ghost",
                    "intent-e1.w-ghost.json",
                    &serde_json::to_vec(&ghost_intent).unwrap(),
                )
                .unwrap();
                site.write_object_atomic(
                    "w-ghost",
                    "lease-w-ghost.json",
                    &serde_json::to_vec(&ghost_lease).unwrap(),
                )
                .unwrap();
            }
            let report = super::erasure_prune_sites(&sites, true, 1_500).unwrap();
            assert!(
                report["safe_to_prune"].as_bool().unwrap(),
                "(f) expired ghost residue must not block prune: {report}"
            );
            assert_eq!(
                manifest_epochs(&root.join("s0"), "a.txt"),
                vec![1],
                "(f) prune removes residue, never the sealed generation"
            );
            std::fs::write(input.join("c.txt"), b"post-ghost".repeat(200)).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap_or_else(|err| {
                    panic!("(f) new-file spread over ghost residue must commit: {err:#}")
                });
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(std::fs::read(output.join("a.txt")).unwrap(), gen1_a);
            assert_eq!(
                std::fs::read(output.join("c.txt")).unwrap(),
                b"post-ghost".repeat(200)
            );
        }
    }

    fn erasure_test_snapshot_dir(src: &std::path::Path, dst: &std::path::Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap().flatten() {
            let path = entry.path();
            let target = dst.join(entry.file_name());
            if path.is_dir() {
                erasure_test_snapshot_dir(&path, &target);
            } else {
                std::fs::copy(&path, &target).unwrap();
            }
        }
    }

    fn erasure_test_restore_dir(snap: &std::path::Path, dst: &std::path::Path) {
        std::fs::remove_dir_all(dst).unwrap();
        erasure_test_snapshot_dir(snap, dst);
    }

    /// Rollback/replay: a site that resurrects an older object state
    /// mid-protocol. Sealed generations survive a rolled-back replica
    /// (the remaining sites still quorum-serve them), a rollback during
    /// a live commit never produces a mixed or false outcome, a
    /// reappearing dead lease is re-proven dead — never treated as live
    /// — and a prune replayed over restored residue is idempotent.
    #[test]
    fn erasure_rollback_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let snapshot_dir = erasure_test_snapshot_dir;

        // (a) Post-settle rollback: s0 restored to its gen-1-only state
        // after the add-file gen-2 commit. The rolled-back site simply
        // lacks gen-2 objects — gather still serves the union from the
        // surviving quorum, and the next spread commits over it.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let snap = root.join("s0-snapshot");
            snapshot_dir(&root.join("s0"), &snap);
            std::fs::write(input.join("c.txt"), b"second-wave".repeat(300)).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            // Roll s0 back to the gen-1 snapshot: its e2 objects vanish.
            erasure_test_restore_dir(&snap, &root.join("s0"));
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(a) a rolled-back replica must not shrink the committed union"
            );
            std::fs::write(input.join("d.txt"), b"third-wave".repeat(200)).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen3"))
                .unwrap_or_else(|err| {
                    panic!("(a) spread over a rolled-back site must still commit: {err:#}")
                });
            let output = root.join("restored-3");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(a) post-rollback spread gathers the full union"
            );
        }

        // (b) Mid-flight rollback: the gen-2 child's manifest on s0 is
        // rewound inside its commit window. The child must still exit
        // bounded and lawful — converged or typed-refused — and gather
        // must never serve a mix.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let snap = root.join("s0-snapshot");
            snapshot_dir(&root.join("s0"), &snap);
            let other = root.join("other");
            std::fs::create_dir_all(&other).unwrap();
            std::fs::write(other.join("a.txt"), b"rolled-race".repeat(300)).unwrap();
            // The divergent gen-2 on the same path must fence... unless
            // it is a new file — use a new file so the commit can land.
            std::fs::remove_file(other.join("a.txt")).unwrap();
            std::fs::write(other.join("c.txt"), b"rolled-race".repeat(300)).unwrap();
            let gen2_c = std::fs::read(other.join("c.txt")).unwrap();
            let child = erasure_spawn_child(
                "erasure_rollback_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-next"),
                    ("AGENTFS_CHILD_INPUT", "b"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                ],
            );
            // Wait for the child's c.txt manifest on s0, then rewind s0
            // — its just-committed object vanishes mid-commit.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            let mut rewound = false;
            while std::time::Instant::now() < deadline {
                let landed = std::fs::read_dir(root.join("s0/manifest"))
                    .map(|d| {
                        d.flatten()
                            .any(|e| e.file_name().to_string_lossy().starts_with("c.txt.e"))
                    })
                    .unwrap_or(false);
                if landed {
                    erasure_test_restore_dir(&snap, &root.join("s0"));
                    rewound = true;
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            assert!(rewound, "(b) child window must be observable");
            let output = child.wait_with_output().unwrap();
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    stderr.contains("(Divergent)")
                        || stderr.contains("(Fenced)")
                        || stderr.contains("(LeaseContended)")
                        || stderr.contains("(Visibility)")
                        || stderr.contains("(Transport)"),
                    "(b) rolled child must fail typed: {stderr}"
                );
            }
            let out = root.join("restored");
            let gathered = super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &out);
            if gathered.is_ok() {
                assert_eq!(
                    std::fs::read(out.join("a.txt")).unwrap(),
                    gen1_a,
                    "(b) gen-1 content is immutable under rollback"
                );
                let c = out.join("c.txt");
                if c.exists() {
                    assert_eq!(
                        std::fs::read(&c).unwrap(),
                        gen2_c,
                        "(b) a served c.txt is whole, never torn"
                    );
                }
            }
        }

        // (c) Resurrected dead lease: an expired ghost lease is planted,
        // superseded, then replayed back by a site rollback. A fresh
        // claim must re-prove it dead — never treat it as live — and
        // still terminate bounded.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            let past = super::erasure_now_unix_ms().saturating_sub(60_000);
            let ghost = super::ErasureLease {
                writer: "w-ghost".to_string(),
                epoch: 1,
                deadline_unix_ms: past,
                nonce: 7,
            };
            sites[0]
                .write_object_atomic(
                    "w-ghost",
                    "lease-w-ghost.json",
                    &serde_json::to_vec(&ghost).unwrap(),
                )
                .unwrap();
            let snap = root.join("s0-snapshot");
            snapshot_dir(&root.join("s0"), &snap);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            // Replay the dead lease: s0 goes back to pre-commit state.
            erasure_test_restore_dir(&snap, &root.join("s0"));
            std::fs::write(input.join("c.txt"), b"post-ghost".repeat(200)).unwrap();
            let started = std::time::Instant::now();
            let res =
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"));
            match res {
                Ok(_) => {}
                Err(err) => assert!(
                    erasure_is_typed_refusal(&format!("{err:#}")),
                    "(c) resurrected dead lease must produce a typed outcome: {err:#}"
                ),
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(60),
                "(c) resurrected dead lease must resolve bounded"
            );
        }

        // (d) Prune replay: residue pruned, then a site rollback brings
        // the residue back — a second prune is idempotent and gather is
        // unchanged throughout.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            // Same-path, same-epoch, losing-writer residue: "w-aaa" <
            // the sealed "w-gen1" and is therefore shadowed + prunable.
            sites[1]
                .write_object_atomic(
                    "w-aaa",
                    "manifest/a.txt.e1.w-aaa.json",
                    b"{\"version\":1,\"data\":3,\"parity\":2,\"original_len\":1,\"blake3\":\"x\",\"shard_len\":1,\"shard_digests\":[],\"path\":\"a.txt\"}",
                )
                .unwrap();
            let snap = root.join("s1-snapshot");
            snapshot_dir(&root.join("s1"), &snap);
            let report = super::erasure_prune_sites(&sites, true, 1_500).unwrap();
            assert!(report["safe_to_prune"].as_bool().unwrap());
            assert!(
                std::fs::read(root.join("s1/manifest/a.txt.e1.w-aaa.json")).is_err(),
                "(d) first prune must clear the orphan: {report}"
            );
            // Replay: the orphan reappears via rollback.
            erasure_test_restore_dir(&snap, &root.join("s1"));
            assert!(root.join("s1/manifest/a.txt.e1.w-aaa.json").exists());
            let report = super::erasure_prune_sites(&sites, true, 1_500).unwrap();
            assert!(
                report["safe_to_prune"].as_bool().unwrap(),
                "(d) replayed residue must re-prune cleanly: {report}"
            );
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(d) gather is unchanged across prune replays"
            );
        }
    }

    /// Quorum-scale replay: rolling back a quorum-relevant fraction of
    /// sites at once. A majority rewind leaves the second generation
    /// under-replicated — gather serves the surviving generation
    /// exactly and never synthesizes the lost one; the under-replicated
    /// winner's manifests are never pruned away as residue; a minority
    /// rewind still quorum-serves both generations; a total replay is a
    /// clean slate — the epoch is honestly reusable because no evidence
    /// of the lost generation survives anywhere; and exactly k intact
    /// survivors still serve every committed file.
    #[test]
    fn erasure_replay_quorum_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let manifest_epochs = |site_dir: &std::path::Path, relative: &str| -> Vec<u64> {
            let manifest_dir = site_dir
                .join("manifest")
                .join(std::path::Path::new(relative).parent().unwrap());
            let mut epochs: Vec<u64> = std::fs::read_dir(&manifest_dir)
                .map(|d| {
                    d.flatten()
                        .filter_map(|e| {
                            let name = e.file_name().to_string_lossy().into_owned();
                            match super::erasure_parse_manifest_name(&name) {
                                Some((rel, epoch, _)) if rel == relative => Some(epoch),
                                _ => None,
                            }
                        })
                        .collect()
                })
                .unwrap_or_default();
            epochs.sort_unstable();
            epochs
        };

        // (a) Majority rewind: s0,s1,s2 replayed to gen-1 state after
        // the add-file gen-2 — c.txt's winner survives on only 2 sites.
        // Gather must not fabricate it; prune must not destroy it.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let gen1_b = std::fs::read(input.join("sub/b.bin")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let mut snaps = Vec::new();
            for i in 0..3 {
                let snap = root.join(format!("s{i}-snapshot"));
                erasure_test_snapshot_dir(&root.join(format!("s{i}")), &snap);
                snaps.push(snap);
            }
            std::fs::write(input.join("c.txt"), b"second-wave".repeat(300)).unwrap();
            let gen2_c = std::fs::read(input.join("c.txt")).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            for (i, snap) in snaps.iter().enumerate() {
                erasure_test_restore_dir(snap, &root.join(format!("s{i}")));
            }
            let output = root.join("restored");
            let report =
                super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(std::fs::read(output.join("a.txt")).unwrap(), gen1_a);
            assert_eq!(std::fs::read(output.join("sub/b.bin")).unwrap(), gen1_b);
            assert!(
                !output.join("c.txt").exists(),
                "(a) an under-quorum generation must never be fabricated: {report}"
            );
            // The surviving e2 evidence is a live committed generation,
            // not residue — prune applies but must not destroy it.
            let prune = super::erasure_prune_sites(&sites, true, 1_500).unwrap();
            assert!(prune["safe_to_prune"].as_bool().unwrap());
            assert!(
                !manifest_epochs(&root.join("s3"), "c.txt").is_empty(),
                "(a) under-replicated winner manifests must be kept: {prune}"
            );
            // A fresh spread re-replicates c.txt over the rewound sites.
            let res =
                super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen3"));
            assert!(
                res.is_ok(),
                "(a) re-replication over rewound sites must converge: {res:?}"
            );
            let output = root.join("restored-2");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(std::fs::read(output.join("c.txt")).unwrap(), gen2_c);
        }

        // (b) Minority rewind: s0,s1 replayed — 3 manifest sites for
        // c.txt still meet the data quorum; the union is fully served.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            for i in 0..2 {
                let snap = root.join(format!("s{i}-snapshot"));
                erasure_test_snapshot_dir(&root.join(format!("s{i}")), &snap);
            }
            std::fs::write(input.join("c.txt"), b"second-wave".repeat(300)).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            for i in 0..2 {
                erasure_test_restore_dir(
                    &root.join(format!("s{i}-snapshot")),
                    &root.join(format!("s{i}")),
                );
            }
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(b) a minority rewind still quorum-serves the union"
            );
        }

        // (c) Total replay: every site back to pre-gen-2 — the lost
        // generation left no evidence anywhere, so the epoch is
        // honestly reusable: the next spread reclaims epoch 2.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let mut snaps = Vec::new();
            for i in 0..5 {
                let snap = root.join(format!("s{i}-snapshot"));
                erasure_test_snapshot_dir(&root.join(format!("s{i}")), &snap);
                snaps.push(snap);
            }
            std::fs::write(input.join("c.txt"), b"second-wave".repeat(300)).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            for (i, snap) in snaps.iter().enumerate() {
                erasure_test_restore_dir(snap, &root.join(format!("s{i}")));
            }
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen3"))
                .unwrap_or_else(|err| panic!("(c) clean-slate respread must commit: {err:#}"));
            assert_eq!(
                manifest_epochs(&root.join("s0"), "c.txt"),
                vec![2],
                "(c) a fully replayed generation leaves the epoch honestly reusable"
            );
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(c) clean-slate recommit gathers byte-identical"
            );
        }

        // (d) Exactly k survivors: s0,s1 replayed to a *pre-gen-1*
        // state (empty), leaving s2-s4 — the minimum quorum — holding
        // both sealed generations. Every committed file is served.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let gen1_a = std::fs::read(input.join("a.txt")).unwrap();
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            std::fs::write(input.join("c.txt"), b"second-wave".repeat(300)).unwrap();
            let gen2_c = std::fs::read(input.join("c.txt")).unwrap();
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            // s0,s1 lose everything — s2-s4 remain the minimum quorum.
            for i in 0..2 {
                std::fs::remove_dir_all(root.join(format!("s{i}"))).unwrap();
            }
            let output = root.join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(std::fs::read(output.join("a.txt")).unwrap(), gen1_a);
            assert_eq!(
                std::fs::read(output.join("c.txt")).unwrap(),
                gen2_c,
                "(d) exactly-k survivors still serve every committed generation"
            );
        }
    }

    /// Lease-renewal pressure: a commit must keep ratcheting its lease
    /// for as long as it runs — a spread outliving its TTL many times
    /// over only converges because renewals fire through every phase.
    /// A live lease mid-commit shows a *recent* deadline, not the
    /// claim-time one; a foreign same-name lease planted mid-flight
    /// still proves dead; a renewal killed mid-commit leaves a
    /// takeable lease; a renewal write to a lost site refuses typed;
    /// and renewals slowed inside the ttl/3 gap still converge.
    #[test]
    fn erasure_lease_pressure_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            if std::env::var("AGENTFS_CHILD_WRITER").is_ok() {
                erasure_coord_child(false);
            }
            erasure_fault_spread_child(false);
        }
        let read_lease =
            |site_dir: &std::path::Path, writer: &str| -> Option<super::ErasureLease> {
                std::fs::read(site_dir.join(format!("lease-{writer}.json")))
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<super::ErasureLease>(&bytes).ok())
            };

        // (a) TTL pressure: a 2s-TTL commit slowed past ~15s — the
        // deadline must ratchet forward across the flight; a TTL too
        // short to survive a claim pass self-fences typed instead.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            erasure_fault_fixture(root);
            let child = erasure_spawn_child(
                "erasure_lease_pressure_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                ],
            );
            // Across the flight: the lease deadline must ratchet —
            // renewals fire on loop cadence, so sampled deadlines are
            // monotone nondecreasing under one incarnation and must
            // strictly advance over a multi-TTL window.
            let mut samples: Vec<super::ErasureLease> = Vec::new();
            for _ in 0..6 {
                std::thread::sleep(std::time::Duration::from_millis(1_500));
                if let Some(lease) = read_lease(&root.join("s0"), "w-live") {
                    samples.push(lease);
                }
            }
            let output = child.wait_with_output().unwrap();
            if output.status.success() {
                assert!(
                    samples.len() >= 3,
                    "(a) need multiple mid-commit samples, got {}",
                    samples.len()
                );
                for pair in samples.windows(2) {
                    assert!(
                        pair[1].deadline_unix_ms >= pair[0].deadline_unix_ms,
                        "(a) deadline must never regress: {} -> {}",
                        pair[0].deadline_unix_ms,
                        pair[1].deadline_unix_ms
                    );
                    assert_eq!(
                        pair[0].nonce, pair[1].nonce,
                        "(a) renewal must preserve the incarnation nonce"
                    );
                }
                assert!(
                    samples.last().unwrap().deadline_unix_ms
                        > samples.first().unwrap().deadline_unix_ms,
                    "(a) deadline must ratchet forward over the flight: {} -> {}",
                    samples.first().unwrap().deadline_unix_ms,
                    samples.last().unwrap().deadline_unix_ms
                );
            } else {
                // Starvation is legal too: when a claim pass outlasts
                // the TTL the writer self-fences its own lapsed lease —
                // typed refusal, never a hang, never dead-evidence run.
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    stderr.contains("(Fenced)")
                        || stderr.contains("(LeaseContended)")
                        || stderr.contains("(Transport)")
                        || stderr.contains("(Visibility)"),
                    "(a) TTL starvation must refuse typed: {stderr}"
                );
            }
        }

        // (a2) Starvation bound: an impossibly short TTL must terminate
        // typed — a writer can never run on a lapsed lease.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            erasure_fault_fixture(root);
            let child = erasure_spawn_child(
                "erasure_lease_pressure_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "400"),
                    ("AGENTFS_CHILD_WAIT_MS", "20_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                ],
            );
            let started = std::time::Instant::now();
            let output = child.wait_with_output().unwrap();
            assert!(
                started.elapsed() < std::time::Duration::from_secs(60),
                "(a2) TTL starvation must terminate bounded"
            );
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    stderr.contains("(Fenced)")
                        || stderr.contains("(LeaseContended)")
                        || stderr.contains("(Transport)")
                        || stderr.contains("(Visibility)"),
                    "(a2) TTL starvation must refuse typed: {stderr}"
                );
            }
        }

        // (b) Foreign same-name lease mid-flight: planted under renewal
        // pressure it still cannot fake liveness — the incumbent's
        // ratchet keeps it a contender only until the freeze proof.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            erasure_fault_fixture(root);
            let child = erasure_spawn_child(
                "erasure_lease_pressure_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(1_000));
            // A foreign lease under the same writer name with a
            // far-future deadline — the ratchet sees through it.
            let forged = super::ErasureLease {
                writer: "w-live".to_string(),
                epoch: 1,
                deadline_unix_ms: 9_999_999_999_999,
                nonce: 0xDEAD_BEEF,
            };
            for i in 0..5 {
                std::fs::create_dir_all(root.join(format!("s{i}"))).unwrap();
                std::fs::write(
                    root.join(format!("s{i}/lease-w-live-ghost.json")),
                    serde_json::to_vec(&forged).unwrap(),
                )
                .unwrap();
            }
            let output = child.wait_with_output().unwrap();
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    stderr.contains("(LeaseContended)")
                        || stderr.contains("(Fenced)")
                        || stderr.contains("(Divergent)"),
                    "(b) foreign same-name lease must produce a bounded typed outcome: {stderr}"
                );
            }
        }

        // (c) kill -9 at lease-renewal: the one uncovered phase point —
        // the dead writer's lease expires and a takeover converges.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            erasure_fault_fixture(root);
            let status =
                erasure_run_faulted_child("erasure_lease_pressure_battery", root, "lease-renewal");
            assert_eq!(status.code(), Some(137), "lease-renewal kill point");
            erasure_fault_assert_converged(root);
        }

        // (d) Renewal transport failure: a site lost mid-commit makes
        // the next renewal write fail — the writer must refuse typed,
        // never silently run on a half-renewed lease.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            erasure_fault_fixture(root);
            let child = erasure_spawn_child(
                "erasure_lease_pressure_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(1_000));
            // Lose s3 — the next renewal's write there must fail.
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(root.join("s3")).unwrap().permissions();
            perms.set_mode(0o000);
            std::fs::set_permissions(root.join("s3"), perms).unwrap();
            let output = child.wait_with_output().unwrap();
            let mut perms = std::fs::metadata(root.join("s3")).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(root.join("s3"), perms).unwrap();
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    stderr.contains("(Transport)")
                        || stderr.contains("(Fenced)")
                        || stderr.contains("(Divergent)")
                        || stderr.contains("(Visibility)")
                        || stderr.contains("(LeaseContended)")
                        || stderr.contains("ermission"),
                    "(d) renewal loss must refuse typed: {stderr}"
                );
            }
        }

        // (e) Slowed renewals: each renewal itself paused inside the
        // ttl/3 cadence — the lease still ratchets often enough to
        // hold the name and converge.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            erasure_fault_fixture(root);
            let child = erasure_spawn_child(
                "erasure_lease_pressure_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_ERASURE_FAULT", "lease-renewal-slow"),
                    ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "300"),
                ],
            );
            let status = child.wait_with_output().unwrap();
            assert!(
                status.status.success(),
                "(e) slowed renewals inside the cadence must still converge: {status:?}"
            );
        }
    }

    /// Prune racing live writers: `prune --apply` refuses outright on
    /// any live coordination object, and its deletion set is fixed at
    /// scan time — objects a racing commit writes after the scan can
    /// never enter it. A prune during a ratcheting lease must refuse
    /// typed; a prune racing a fresh claim still cannot touch the new
    /// writer's objects; a gather inside the half-deleted window sees
    /// whole files only; and a prune landing after convergence is
    /// lawful over genuine residue.
    #[test]
    fn erasure_prune_race_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }

        // (a) Prune against a ratcheting live lease: the commit is
        // slowed mid-flight with its lease provably live — prune must
        // refuse typed (live evidence outright, or the freeze-proof
        // rescan catching the ratchet); exiting 0 is legal only if it
        // landed after the withdraw and removed nothing.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let commit = erasure_spawn_child(
                "erasure_prune_race_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                    ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "1_500"),
                ],
            );
            let mut lease_visible = false;
            for _ in 0..60 {
                if root.join("s0/lease-w-live.json").exists() {
                    lease_visible = true;
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
            assert!(lease_visible, "(a) live lease never appeared on s0");
            let prune = erasure_spawn_child(
                "erasure_prune_race_battery",
                root,
                &[
                    ("AGENTFS_CHILD_MODE", "prune"),
                    ("AGENTFS_CHILD_TTL_MS", "1_200"),
                ],
            );
            let prune_out = erasure_wait_bounded(prune, std::time::Duration::from_secs(60));
            let commit_out = erasure_wait_bounded(commit, std::time::Duration::from_secs(120));
            assert!(
                commit_out.status.success(),
                "(a) slowed commit must converge: {}",
                String::from_utf8_lossy(&commit_out.stderr)
            );
            let prune_stderr = String::from_utf8_lossy(&prune_out.stderr);
            if prune_out.status.success() {
                // The only lawful success: landed in the withdraw tail
                // with nothing classified removable.
                eprintln!("(a) prune landed post-withdraw (legal): {prune_stderr}");
            } else {
                assert!(
                    erasure_is_typed_refusal(&prune_stderr),
                    "(a) prune against a live lease must refuse typed: {prune_stderr}"
                );
            }
            let output = root.join("gathered");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(a) gather must serve the committed generation intact"
            );
        }

        // (b) Scan-time deletion set: sealed gen-1, planted shadowed
        // residue, and expired coordination from a dead writer — then a
        // fresh writer's commit and a prune start together. Whatever
        // order they interleave, prune can only remove what it
        // classified while the new writer was still invisible; the
        // converged commit's objects were never in the set.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            for index in [0usize, 1] {
                sites[index]
                    .write_object_atomic(
                        "w-aaa",
                        "manifest/a.txt.e1.w-aaa.json",
                        b"{\"version\":1,\"data\":3,\"parity\":2,\"original_len\":1,\"blake3\":\"x\",\"shard_len\":1,\"shard_digests\":[],\"path\":\"a.txt\"}",
                    )
                    .unwrap();
            }
            let dead = erasure_spawn_child(
                "erasure_prune_race_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-dead"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "1_000"),
                    ("AGENTFS_ERASURE_FAULT", "pre-intent"),
                ],
            );
            let dead_out = erasure_wait_bounded(dead, std::time::Duration::from_secs(60));
            assert_eq!(
                dead_out.status.code(),
                Some(137),
                "(b) dead writer must die at pre-intent: {}",
                String::from_utf8_lossy(&dead_out.stderr)
            );
            // A new file for the racing commit so its flight is real.
            std::fs::write(input.join("c.txt"), b"third-wave".repeat(400)).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(2_500));
            let commit = erasure_spawn_child(
                "erasure_prune_race_battery",
                root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-live"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest-slow"),
                    ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "800"),
                ],
            );
            let prune = erasure_spawn_child(
                "erasure_prune_race_battery",
                root,
                &[
                    ("AGENTFS_CHILD_MODE", "prune"),
                    ("AGENTFS_CHILD_TTL_MS", "1_200"),
                ],
            );
            let prune_out = erasure_wait_bounded(prune, std::time::Duration::from_secs(90));
            let commit_out = erasure_wait_bounded(commit, std::time::Duration::from_secs(120));
            assert!(
                commit_out.status.success(),
                "(b) racing commit must converge: {}",
                String::from_utf8_lossy(&commit_out.stderr)
            );
            let prune_stderr = String::from_utf8_lossy(&prune_out.stderr);
            assert!(
                prune_out.status.success() || erasure_is_typed_refusal(&prune_stderr),
                "(b) prune must apply or refuse typed: {prune_stderr}"
            );
            let output = root.join("gathered");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(b) gather must serve gen-1 + the racing commit's file intact"
            );
            // Withdraw-tail prune on the converged state: lawful —
            // applies over remaining residue or refuses typed.
            match super::erasure_prune_sites(&sites, true, 800) {
                Ok(report) => {
                    eprintln!("(b) tail prune removed {}", report["objects_removed"]);
                }
                Err(error) => assert!(
                    erasure_is_typed_refusal(&format!("{error:#}")),
                    "(b) tail prune must refuse typed: {error:#}"
                ),
            }
            let output = root.join("gathered2");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(b) gather must survive the tail prune"
            );
        }

        // (c) Gather inside the half-deleted window: prune-mid-slow
        // parks the deletion loop between shadowed manifests — the
        // reader sees whole files or nothing, never a torn mix.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = erasure_fault_local_sites(root);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            for index in [0usize, 1] {
                sites[index]
                    .write_object_atomic(
                        "w-aaa",
                        "manifest/a.txt.e1.w-aaa.json",
                        b"{\"version\":1,\"data\":3,\"parity\":2,\"original_len\":1,\"blake3\":\"x\",\"shard_len\":1,\"shard_digests\":[],\"path\":\"a.txt\"}",
                    )
                    .unwrap();
            }
            let prune = erasure_spawn_child(
                "erasure_prune_race_battery",
                root,
                &[
                    ("AGENTFS_CHILD_MODE", "prune"),
                    ("AGENTFS_CHILD_TTL_MS", "1_200"),
                    ("AGENTFS_ERASURE_FAULT", "prune-mid-slow"),
                    ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "2_500"),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(1_000));
            let mid = root.join("g-mid");
            match super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &mid) {
                Ok(_) => assert_eq!(
                    erasure_tree_map(&mid),
                    erasure_tree_map(&input),
                    "(c) mid-prune gather must serve whole committed files"
                ),
                Err(error) => assert!(
                    erasure_is_typed_refusal(&format!("{error:#}")),
                    "(c) mid-prune gather must be lawful or typed: {error:#}"
                ),
            }
            let prune_out = erasure_wait_bounded(prune, std::time::Duration::from_secs(60));
            assert!(
                prune_out.status.success()
                    || erasure_is_typed_refusal(&String::from_utf8_lossy(&prune_out.stderr)),
                "(c) slowed prune must finish or refuse typed: {}",
                String::from_utf8_lossy(&prune_out.stderr)
            );
            let output = root.join("gathered");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(root), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(c) post-prune gather must serve the committed generation"
            );
        }
    }

    /// Site-set membership rotation: evidence written by one quorum
    /// universe then read or contested by a different one. A rotated
    /// set sharing enough sites still serves every sealed generation;
    /// a lease parked on a retired site is out-of-set and invisible;
    /// two fully-disjoint sets are a lawful split-brain — the union
    /// gather resolves deterministically by writer id, never mixed;
    /// and a commit made on a rotated set is reconstructable from the
    /// original set through the shared sites. Guards the marker-stomp
    /// fix: rotated commits must not orphan sealed shards.
    #[test]
    fn erasure_site_rotation_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let site_set = |root: &std::path::Path, indices: &[usize]| -> Vec<super::ErasureSite> {
            indices
                .iter()
                .map(|index| super::ErasureSite::Local(root.join(format!("s{index}"))))
                .collect()
        };
        // Gather resolves shards by vec position: the mapped set must
        // be index-padded so position i is the site holding shard i.
        let mapped = |root: &std::path::Path, indices: &[usize]| {
            let width = indices.iter().max().unwrap() + 1;
            let mut slots = vec![None; width];
            for index in indices {
                slots[*index] = Some((
                    *index,
                    super::ErasureSite::Local(root.join(format!("s{index}"))),
                ));
            }
            slots
        };

        // (a) Partial rotation preserves the union: gen-1 sealed on
        // s0-s4, then s0+s1 retired and s5+s6 joined — a gen-2 commit on
        // {s2..s6} adds a file while the shared trio keeps gen-1
        // quorate. Gather over the rotated set serves both; gather
        // over the ORIGINAL set reconstructs gen-2 too, because the
        // shared s2-s4 are quorum inside it as well.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let original = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &original, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            std::fs::write(input.join("c.txt"), b"rotated-wave".repeat(300)).unwrap();
            let rotated = site_set(root, &[2, 3, 4, 5, 6]);
            super::erasure_spread_opts(&input, &rotated, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            let out_rot = root.join("g-rotated");
            super::erasure_gather_sites(&mapped(root, &[2, 3, 4, 5, 6]), &out_rot).unwrap();
            assert_eq!(
                erasure_tree_map(&out_rot),
                erasure_tree_map(&input),
                "(a) rotated set must serve gen-1 + gen-2 union"
            );
            let out_orig = root.join("g-original");
            super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &out_orig).unwrap();
            assert_eq!(
                erasure_tree_map(&out_orig),
                erasure_tree_map(&input),
                "(a) original set must also reconstruct the rotated commit via shared sites"
            );
        }

        // (b) Retired-site evidence is out-of-set: a live ghost lease
        // on s0 cannot block a commit whose set excludes s0 — and a
        // manifest visible only on retired sites never reaches the
        // rotated gather.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let ghost = super::ErasureLease {
                writer: "w-ghost".to_string(),
                epoch: 1,
                deadline_unix_ms: u64::MAX / 2,
                nonce: 0xdead,
            };
            super::ErasureSite::Local(root.join("s0"))
                .write_object_atomic(
                    "w-ghost",
                    &super::erasure_lease_rel("w-ghost"),
                    &serde_json::to_vec(&ghost).unwrap(),
                )
                .unwrap();
            let rotated = site_set(root, &[2, 3, 4, 5, 6]);
            super::erasure_spread_opts(&input, &rotated, 3, 2, &erasure_fault_opts("w-live"))
                .unwrap_or_else(|error| {
                    panic!("(b) retired-site lease must not block the rotated set: {error:#}")
                });
            let output = root.join("gathered");
            super::erasure_gather_sites(&mapped(root, &[2, 3, 4, 5, 6]), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(b) rotated gather must serve the commit"
            );
        }

        // (c) Fully disjoint sets are a lawful split-brain: no shared
        // sites means no quorum intersection — both universes commit
        // divergent content at epoch 1. The union gather resolves to a
        // single deterministic winner (greatest writer id) serving
        // whole-file content, identical on repeat, never a mix.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input_a = erasure_fault_fixture(root);
            let input_b = erasure_divergent_input(root, "other");
            let set_a = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input_a, &set_a, 3, 2, &erasure_fault_opts("w-alpha"))
                .unwrap();
            let set_b = site_set(root, &[5, 6, 7, 8, 9]);
            super::erasure_spread_opts(&input_b, &set_b, 3, 2, &erasure_fault_opts("w-beta"))
                .unwrap();
            let union: Vec<Option<(usize, super::ErasureSite)>> = (0..10)
                .map(|index| {
                    Some((
                        index,
                        super::ErasureSite::Local(root.join(format!("s{index}"))),
                    ))
                })
                .collect();
            let expected = if "w-beta" > "w-alpha" {
                &input_b
            } else {
                &input_a
            };
            for round in 0..2 {
                let output = root.join(format!("g-union-{round}"));
                super::erasure_gather_sites(&union, &output).unwrap();
                assert_eq!(
                    erasure_tree_map(&output),
                    erasure_tree_map(expected),
                    "(c) union gather round {round} must serve the deterministic winner whole"
                );
            }
        }

        // (d) The write-once fence follows the evidence, not the set:
        // a rotated set sharing a single site with sealed gen-1 still
        // fences a divergent write, while identical content converges.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let original = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &original, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            let almost_disjoint = site_set(root, &[4, 5, 6, 7, 8]);
            let divergent = erasure_divergent_input(root, "other");
            let refusal = super::erasure_spread_opts(
                &divergent,
                &almost_disjoint,
                3,
                2,
                &erasure_fault_opts("w-div"),
            );
            assert!(
                erasure_is_typed_refusal(&format!("{:#}", refusal.unwrap_err())),
                "(d) divergent write over shared-site evidence must refuse typed"
            );
            // On the almost-disjoint set gen-1 is single-site residue —
            // under-replicated and skipped; the ORIGINAL set still
            // serves the sealed generation whole after the refused
            // write.
            let output = root.join("gathered");
            super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(d) sealed gen-1 content survives the refused write"
            );
        }

        // (e) The marker-stomp regression, banked: gen-1 on s0-s4,
        // then a same-content respread plus a new file on rotated
        // s2-s6 restamps `.site-index` on the shared sites. The CLI
        // path (`gather_arg_sites`) must keep every reachable site
        // despite colliding markers — pre-fix this dropped s2/s3 from
        // the original-set probe vec and could strand sealed data.
        // Both sets must serve the union byte-exact, and a forged
        // out-of-range marker must degrade to position, not evict or
        // inflate.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let original = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &original, 3, 2, &erasure_fault_opts("w-gen1"))
                .unwrap();
            std::fs::write(input.join("c.txt"), b"rotated-wave".repeat(300)).unwrap();
            let rotated = site_set(root, &[2, 3, 4, 5, 6]);
            super::erasure_spread_opts(&input, &rotated, 3, 2, &erasure_fault_opts("w-gen2"))
                .unwrap();
            let stomped = std::fs::read_to_string(root.join("s2/.site-index")).unwrap();
            assert_eq!(
                stomped.trim(),
                "0",
                "(e) setup: the rotated commit must have restamped the shared-site marker"
            );
            let specs = |indices: &[usize]| -> Vec<String> {
                indices
                    .iter()
                    .map(|index| root.join(format!("s{index}")).display().to_string())
                    .collect()
            };
            for (name, indices) in [
                ("rotated", &[2usize, 3, 4, 5, 6][..]),
                ("original", &[0usize, 1, 2, 3, 4][..]),
            ] {
                let resolved = super::gather_arg_sites(&specs(indices), None, None).unwrap();
                assert_eq!(
                    resolved.iter().flatten().count(),
                    5,
                    "({name}) colliding markers must not evict a reachable site"
                );
                let output = root.join(format!("g-{name}"));
                super::erasure_gather_sites(&resolved, &output).unwrap();
                assert_eq!(
                    erasure_tree_map(&output),
                    erasure_tree_map(&input),
                    "({name}) stomped-marker gather must serve the union byte-exact"
                );
            }
            // Literal duplicate --site args still dedup to the same site.
            let mut dup = specs(&[0, 1, 2, 3, 4]);
            dup.push(dup[0].clone());
            let resolved = super::gather_arg_sites(&dup, None, None).unwrap();
            assert_eq!(
                resolved.iter().flatten().count(),
                5,
                "(e) a repeated --site arg must resolve to one site"
            );
            // A forged garbage marker falls back to argument position:
            // no eviction, no unbounded padding, gather still exact.
            std::fs::write(root.join("s4/.site-index"), (u64::MAX - 1).to_string()).unwrap();
            let resolved = super::gather_arg_sites(&specs(&[0, 1, 2, 3, 4]), None, None).unwrap();
            assert_eq!(
                resolved.iter().flatten().count(),
                5,
                "(e) forged marker must not evict its site"
            );
            assert!(
                resolved.len() < 64,
                "(e) forged marker must not inflate the probe vec"
            );
            let output = root.join("g-forged");
            super::erasure_gather_sites(&resolved, &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(e) gather over a forged marker still serves the union byte-exact"
            );
            // A marker inside the old 256..=4095 band is equally forged:
            // no encoder layout exceeds 255 total shards, so index 254
            // is the largest legitimate marker. It must degrade to
            // position rather than pad the probe vec to its claim.
            std::fs::write(root.join("s4/.site-index"), "300").unwrap();
            let resolved = super::gather_arg_sites(&specs(&[0, 1, 2, 3, 4]), None, None).unwrap();
            assert_eq!(
                resolved.iter().flatten().count(),
                5,
                "(e) band-edge forged marker must not evict its site"
            );
            assert!(
                resolved.len() < 64,
                "(e) marker=300 must not inflate the probe vec to its claim"
            );
        }
    }

    /// Forged-manifest metadata: the publish quorum and prune keep-rule
    /// must derive their strength from replicated evidence, never from a
    /// manifest's self-declared `data`. A lone forged object must not
    /// publish forged content, order real manifests to deletion, or
    //  crash the reader with impossible arithmetic.
    #[test]
    fn erasure_forged_metadata_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let site_set = |root: &std::path::Path, indices: &[usize]| -> Vec<super::ErasureSite> {
            indices
                .iter()
                .map(|index| super::ErasureSite::Local(root.join(format!("s{index}"))))
                .collect()
        };
        let mapped = |root: &std::path::Path, indices: &[usize]| {
            let width = indices.iter().max().unwrap() + 1;
            let mut slots = vec![None; width];
            for index in indices {
                slots[*index] = Some((
                    *index,
                    super::ErasureSite::Local(root.join(format!("s{index}"))),
                ));
            }
            slots
        };

        // (a) A forged `data:1` manifest + matching shard on one site
        // wins (epoch, writer) resolution but must NOT publish: the
        // sealed generation's replicated claim (data=3 on 5 sites)
        // sets the floor, and the real content still gathers.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            let payload = b"FORGED-CONTENT".to_vec();
            let digest = blake3::hash(&payload).to_hex().to_string();
            let forged = serde_json::json!({
                "version": 1, "data": 1, "parity": 0,
                "original_len": payload.len(), "blake3": digest,
                "shard_len": payload.len(), "shard_digests": [digest],
                "path": "a.txt", "writer": "w-evil", "epoch": 9999,
            });
            sites[0]
                .write_object_atomic(
                    "w-evil",
                    &super::erasure_site_manifest_rel("a.txt", 9999, "w-evil"),
                    &serde_json::to_vec(&forged).unwrap(),
                )
                .unwrap();
            sites[0]
                .write_object_atomic(
                    "w-evil",
                    &super::erasure_site_shard_rel("a.txt", 0, &digest),
                    &payload,
                )
                .unwrap();
            let output = root.join("gathered");
            super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(a) a lone forged low-data manifest must not displace the sealed generation"
            );
        }

        // (b) The same forged winner must not arm prune: with the old
        // self-declared `data` quorum the forged manifest's single site
        // counted "reconstructable", classifying every real manifest
        // shadowed — deletion of the sealed generation, then its shards
        // as orphans. With the floor nothing is removed.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            let payload = b"FORGED-CONTENT".to_vec();
            let digest = blake3::hash(&payload).to_hex().to_string();
            let forged = serde_json::json!({
                "version": 1, "data": 1, "parity": 0,
                "original_len": payload.len(), "blake3": digest,
                "shard_len": payload.len(), "shard_digests": [digest],
                "path": "a.txt", "writer": "w-evil", "epoch": 9999,
            });
            sites[0]
                .write_object_atomic(
                    "w-evil",
                    &super::erasure_site_manifest_rel("a.txt", 9999, "w-evil"),
                    &serde_json::to_vec(&forged).unwrap(),
                )
                .unwrap();
            let report = super::erasure_prune_sites(&sites, true, 1).unwrap();
            assert_eq!(
                report["objects_removed"].as_u64().unwrap_or(u64::MAX),
                0,
                "(b) a forged winner must not order real manifests to deletion: {report}"
            );
            let output = root.join("gathered");
            super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(b) sealed content must survive a prune over forged evidence"
            );
        }

        // (c) Impossible arithmetic: a forged manifest with
        // parity=u64::MAX replicated on enough sites to satisfy its own
        // `data` claim must never overflow `data + parity` or size an
        // allocation from it — the rel is skipped as corrupt while the
        // real files still gather; `erasure-decode` on a crafted
        // manifest errors typed instead of panicking.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            let forged = serde_json::json!({
                "version": 1, "data": 3, "parity": u64::MAX,
                "original_len": 4, "blake3": "ab".repeat(32),
                "shard_len": 2, "shard_digests": [],
                "path": "b.txt", "writer": "w-evil", "epoch": 9999,
            });
            for index in [0usize, 1, 2] {
                sites[index]
                    .write_object_atomic(
                        "w-evil",
                        &super::erasure_site_manifest_rel("b.txt", 9999, "w-evil"),
                        &serde_json::to_vec(&forged).unwrap(),
                    )
                    .unwrap();
            }
            let forged_decode = serde_json::json!({
                "version": 1, "data": u64::MAX, "parity": 1,
                "original_len": 4, "blake3": "ab".repeat(32),
                "shard_len": 2, "shard_digests": [],
            });
            let output = root.join("gathered");
            let report =
                super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(c) forged impossible counts must be skipped, never crash the gather"
            );
            assert_eq!(report["files_incomplete"].as_u64().unwrap_or(0), 1);
            let dir = root.join("crafted");
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join("manifest.json"),
                serde_json::to_vec(&forged_decode).unwrap(),
            )
            .unwrap();
            let error = super::erasure_decode_file(&dir, &dir.join("out.bin")).unwrap_err();
            assert!(
                format!("{error:#}").contains("impossible shard counts"),
                "(c) erasure-decode must refuse impossible counts typed: {error:#}"
            );
        }

        // (d) Oversized objects never slurp: a 20 MiB "manifest" is
        // beyond the coordination bound and reads as absent — it can
        // neither win resolution nor exhaust memory; and an oversized
        // shard is rejected by the size pre-check without being read.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            sites[0]
                .write_object_atomic(
                    "w-evil",
                    &super::erasure_site_manifest_rel("b.txt", 9999, "w-evil"),
                    &vec![b'{'; 20 << 20],
                )
                .unwrap();
            // A shard far larger than any real one under a known rel —
            // the size pre-check must skip it without reading.
            sites[1]
                .write_object_atomic(
                    "w-evil",
                    "data/c.txt/shard-000-0000000000000000.bin",
                    &vec![0u8; 20 << 20],
                )
                .unwrap();
            let output = root.join("gathered");
            super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(d) oversized forged objects must be skipped without slurping"
            );
        }

        // (e) A forged manifest that DOES clear the floor (data=3,
        // matching replicas on 3 sites, but wrong blake3 vs. the real
        // shard bytes it claims) reaches decode and fails the whole-file
        // BLAKE3 — the publish refusal is per-file: the poisoned rel is
        // reported blocked and every other file still gathers. One
        // poisoned rel must not zero the whole gather's output.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            // Claim the real shard digests but a different file digest.
            let real_manifest_bytes = sites[0]
                .read_object_bounded(
                    "manifest/a.txt.e1.w-real.json",
                    super::MAX_COORD_OBJECT_BYTES,
                )
                .unwrap()
                .unwrap();
            let mut forged: serde_json::Value =
                serde_json::from_slice(&real_manifest_bytes).unwrap();
            forged["blake3"] = serde_json::json!("ff".repeat(32));
            forged["writer"] = serde_json::json!("w-evil");
            forged["epoch"] = serde_json::json!(9999);
            for index in [0usize, 1, 2] {
                sites[index]
                    .write_object_atomic(
                        "w-evil",
                        &super::erasure_site_manifest_rel("a.txt", 9999, "w-evil"),
                        &serde_json::to_vec(&forged).unwrap(),
                    )
                    .unwrap();
            }
            let output = root.join("gathered");
            let report = super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output)
                .expect("(e) one poisoned rel must not abort the gather");
            assert!(
                !output.join("a.txt").exists(),
                "(e) no partial publish under a forged winner"
            );
            assert_eq!(
                std::fs::read(output.join("sub/b.bin")).unwrap(),
                std::fs::read(input.join("sub/b.bin")).unwrap(),
                "(e) unpoisoned files still gather under a forged winner"
            );
            assert_eq!(report["files_incomplete"].as_u64().unwrap_or(0), 1);
            assert_eq!(
                report["files_blocked"],
                serde_json::json!(["a.txt"]),
                "(e) the blocked rel is named for operator cleanup"
            );
        }

        // (f) Floor poisoning: an arithmetic-impossible manifest
        // (data=u64::MAX) replicated on MORE sites than the real quorum
        // must not raise the floor past the real generation's reach —
        // an undecodable claim is not a replicated claim. Sealed e1 on
        // five sites stays servable against a six-site impossible
        // manifest.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            let forged = serde_json::json!({
                "version": 1, "data": u64::MAX, "parity": 1,
                "original_len": 11u64, "blake3": "00".repeat(32),
                "shard_len": 11u64, "shard_digests": [],
                "path": "a.txt", "writer": "w-evil", "epoch": 9999,
            });
            for index in 0usize..6 {
                site_set(root, &[index])[0]
                    .write_object_atomic(
                        "w-evil",
                        &super::erasure_site_manifest_rel("a.txt", 9999, "w-evil"),
                        &serde_json::to_vec(&forged).unwrap(),
                    )
                    .unwrap();
            }
            let output = root.join("gathered");
            let report =
                super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4, 5]), &output).unwrap();
            assert_eq!(
                report["files_incomplete"].as_u64().unwrap_or(9),
                0,
                "(f) an impossible manifest must not poison the floor"
            );
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(f) sealed content must survive an over-replicated impossible claim"
            );
        }

        // (g) The 255<total<=4096 gap: the encoder's GF(256) bound is
        // 255 total shards, so a manifest at total=256 can never be a
        // legitimate generation — yet it passed arithmetic validity and
        // could win prune's deletion arbitration: a three-site forged
        // winner ordered the real quorum deleted, then failed decode
        // itself. Candidacy and floors must exclude it everywhere:
        // prune deletes the forged debris instead, and gather still
        // serves the sealed content.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            let forged = serde_json::json!({
                "version": 1, "data": 3, "parity": 253,
                "original_len": 11u64, "blake3": "00".repeat(32),
                "shard_len": 11u64, "shard_digests": [],
                "path": "a.txt", "writer": "w-evil", "epoch": 9999,
            });
            for index in [0usize, 1, 2] {
                sites[index]
                    .write_object_atomic(
                        "w-evil",
                        &super::erasure_site_manifest_rel("a.txt", 9999, "w-evil"),
                        &serde_json::to_vec(&forged).unwrap(),
                    )
                    .unwrap();
            }
            let prune = super::erasure_prune_sites(&sites, true, 1).unwrap();
            let real_left: usize = (0..5)
                .map(|index| {
                    std::fs::read_dir(root.join(format!("s{index}/manifest")))
                        .map(|entries| {
                            entries
                                .flatten()
                                .filter(|entry| {
                                    entry.file_name().to_string_lossy().starts_with("a.txt.e1.")
                                })
                                .count()
                        })
                        .unwrap_or(0)
                })
                .sum();
            assert_eq!(
                real_left, 5,
                "(g) prune must not delete the real quorum over an undecodable winner: {prune}"
            );
            let output = root.join("gathered");
            let report =
                super::erasure_gather_sites(&mapped(root, &[0, 1, 2, 3, 4]), &output).unwrap();
            assert_eq!(report["files_incomplete"].as_u64().unwrap_or(9), 0);
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&input),
                "(g) sealed content must survive a forged 256-total winner"
            );
            // The data=0 edge of the same bound: `data + parity <= 255`
            // but no encoder layout has zero data shards — undecodable
            // by construction, so it is debris like the 256-total forge,
            // never a deletion-arbitration winner.
            let forged_zero = serde_json::json!({
                "version": 1, "data": 0, "parity": 3,
                "original_len": 11u64, "blake3": "00".repeat(32),
                "shard_len": 11u64, "shard_digests": [],
                "path": "a.txt", "writer": "w-evil", "epoch": 10000,
            });
            for index in [0usize, 1, 2] {
                sites[index]
                    .write_object_atomic(
                        "w-evil",
                        &super::erasure_site_manifest_rel("a.txt", 10000, "w-evil"),
                        &serde_json::to_vec(&forged_zero).unwrap(),
                    )
                    .unwrap();
            }
            let prune = super::erasure_prune_sites(&sites, true, 1).unwrap();
            let real_left: usize = (0..5)
                .map(|index| {
                    std::fs::read_dir(root.join(format!("s{index}/manifest")))
                        .map(|entries| {
                            entries
                                .flatten()
                                .filter(|entry| {
                                    entry.file_name().to_string_lossy().starts_with("a.txt.e1.")
                                })
                                .count()
                        })
                        .unwrap_or(0)
                })
                .sum();
            assert_eq!(
                real_left, 5,
                "(g) prune must not delete the real quorum over a data=0 winner: {prune}"
            );
        }

        // (h) Site-spec aliasing: `s0`, `./s0`, `s0/../s0`, and a symlink
        // all resolve to ONE physical site. Dedup must run on the
        // canonical identity — otherwise one forged manifest earns
        // one vote per alias and self-certifies a quorum. Here e1 is
        // sealed on five sites; the gather spec lists s0 three ways
        // plus s1 and s2, so the real quorum is three physical sites —
        // exactly its data bound — and a lone forged manifest on s0
        // must count one site of evidence, not three.
        {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sites = site_set(root, &[0, 1, 2, 3, 4]);
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();
            let payload = b"FORGED-BY-ALIAS".to_vec();
            let digest = blake3::hash(&payload).to_hex().to_string();
            let forged = serde_json::json!({
                "version": 1, "data": 1, "parity": 0,
                "original_len": payload.len(), "blake3": digest,
                "shard_len": payload.len(), "shard_digests": [digest],
                "path": "a.txt", "writer": "w-evil", "epoch": 9999,
            });
            sites[0]
                .write_object_atomic(
                    "w-evil",
                    &super::erasure_site_manifest_rel("a.txt", 9999, "w-evil"),
                    &serde_json::to_vec(&forged).unwrap(),
                )
                .unwrap();
            sites[0]
                .write_object_atomic(
                    "w-evil",
                    &super::erasure_site_shard_rel("a.txt", 0, &digest),
                    &payload,
                )
                .unwrap();
            // One physical site, spelled four ways.
            #[cfg(unix)]
            std::os::unix::fs::symlink(root.join("s0"), root.join("s0-link")).unwrap();
            let specs: Vec<String> = ["s0", "./s0", "s0/../s0", "s0-link", "s1", "s2"]
                .iter()
                .map(|spec| format!("{}/{spec}", root.display()))
                .collect();
            let mapped = super::gather_arg_sites(&specs, None, None).unwrap();
            let distinct = mapped.iter().flatten().count();
            let output = root.join("gathered");
            super::erasure_gather_sites(&mapped, &output).unwrap();
            assert_eq!(
                std::fs::read(output.join("a.txt")).unwrap(),
                erasure_tree_map(&input)["a.txt"],
                "(h) sealed content must win over a one-site forged manifest \
                 (specs deduplicated to {distinct} sites)"
            );
            assert_eq!(
                distinct, 3,
                "(h) five aliases of three sites must dedup to three slots"
            );
            // The same aliases on the prune path — which builds its
            // site vec straight from `--site` specs with no resolution
            // layer: without identity dedup inside `erasure_prune_sites`
            // the one-site forged winner reads as replicated on four
            // positions and arbitrates deletion of the real manifests.
            let aliased: Vec<super::ErasureSite> = specs
                .iter()
                .map(|spec| super::ErasureSite::parse(spec, None, None).unwrap())
                .collect();
            let pruned = super::erasure_prune_sites(&aliased, true, 0).unwrap();
            assert_eq!(
                pruned["objects_removed"].as_u64().unwrap(),
                0,
                "(h) prune over aliased specs must not delete the real \
                 manifests over a one-site forged winner: {pruned}"
            );
            let regather = root.join("regathered");
            super::erasure_gather_sites(&mapped, &regather).unwrap();
            assert_eq!(
                std::fs::read(regather.join("a.txt")).unwrap(),
                erasure_tree_map(&input)["a.txt"],
                "(h) post-prune gather must still serve sealed content"
            );
        }
    }

    /// A bind mount is the local alias canonicalize cannot see: two
    /// distinct paths into one inode. `dedup_identity` keys local sites
    /// by (dev, ino), so the bind counts as ONE site — under the old
    /// canonical-path key each spelling still collapsed, but a bind
    /// would have slipped through as a second vote. The bind mount
    /// needs CAP_SYS_ADMIN, so the probe re-execs this test inside
    /// `unshare -rm` (user+mount namespace); skipped when namespaces
    /// are unavailable.
    #[test]
    fn erasure_dedup_bind_mount_alias_counts_one_site() {
        if std::env::var("AGENTFS_BINDMOUNT_CHILD").is_ok() {
            let root = std::path::PathBuf::from(std::env::var("AGENTFS_BINDMOUNT_ROOT").unwrap());
            let status = std::process::Command::new("mount")
                .args([
                    "--bind",
                    root.join("s0").to_str().unwrap(),
                    root.join("b0").to_str().unwrap(),
                ])
                .status()
                .unwrap();
            assert!(status.success(), "bind mount inside userns failed");
            let specs: Vec<String> = ["s0", "b0"]
                .iter()
                .map(|spec| root.join(spec).display().to_string())
                .collect();
            let resolved = super::gather_arg_sites(&specs, None, None).unwrap();
            let distinct = resolved.iter().flatten().count();
            assert_eq!(
                distinct, 1,
                "bind-mounted alias of one site must count as one site (got {distinct})"
            );
            std::process::exit(0);
        }
        let probe = std::process::Command::new("unshare")
            .args(["-rm", "true"])
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !probe {
            eprintln!("skipping: user+mount namespaces unavailable");
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir_all(root.join("s0")).unwrap();
        std::fs::create_dir_all(root.join("b0")).unwrap();
        let self_exe = std::env::current_exe().unwrap();
        let status = std::process::Command::new("unshare")
            .args(["-rm"])
            .arg(self_exe)
            .args([
                "tests::erasure_dedup_bind_mount_alias_counts_one_site",
                "--exact",
                "--nocapture",
            ])
            .env("AGENTFS_BINDMOUNT_CHILD", "1")
            .env("AGENTFS_BINDMOUNT_ROOT", root)
            .status()
            .unwrap();
        assert!(status.success(), "bind-mount dedup child failed: {status}");
    }

    /// The remote alias class: `host:/dir` and `host:/link-to-dir`
    /// (plus `/dir/../dir` spellings) are one physical site. Remote
    /// `dedup_identity` resolves machine-id + dev:ino over ssh, so all
    /// spellings merge — before the inode key they stayed distinct and
    /// each voted. Skipped when `ssh localhost` is unavailable, like
    /// the other remote-transport tests.
    #[test]
    fn erasure_dedup_remote_alias_counts_one_site() {
        let available = std::process::Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "localhost",
                "true",
            ])
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !available {
            eprintln!("skipping: ssh localhost unavailable");
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let remote = root.join("rsite");
        let link = root.join("rsite-link");
        let run = |args: &[&str]| {
            let status = std::process::Command::new("ssh")
                .args(["-o", "BatchMode=yes", "localhost"])
                .args(args)
                .status()
                .unwrap();
            assert!(status.success(), "remote setup command failed: {args:?}");
        };
        run(&["mkdir", "-p", &format!("{}/sub", remote.display())]);
        run(&[
            "ln",
            "-sfn",
            &remote.display().to_string(),
            &link.display().to_string(),
        ]);
        let specs: Vec<String> = [
            format!("localhost:{}", remote.display()),
            format!("localhost:{}", link.display()),
            format!("localhost:{}/sub/..", remote.display()),
        ]
        .to_vec();
        let resolved = super::gather_arg_sites(&specs, None, None).unwrap();
        let distinct = resolved.iter().flatten().count();
        assert_eq!(
            distinct, 1,
            "remote aliases of one site must count as one site (got {distinct})"
        );
    }

    /// A planted fifo or device node in a site reports `len() == 0` to
    /// every stat pre-check yet blocks (fifo with no writer) or streams
    /// without end (device) on read — an unprivileged `mkfifo` in a
    /// site's `manifest/` used to hang every gather, prune, and lease
    /// scan that touched the object. Site reads open O_NONBLOCK and
    /// fstat the descriptor, so only regular files are ever read.
    #[test]
    fn erasure_planted_nonregular_object_is_absent_not_a_hang() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let site = super::ErasureSite::Local(root.join("s0"));
        std::fs::create_dir_all(root.join("s0/manifest")).unwrap();
        let fifo = root.join("s0/manifest/evil.e9999.w-x.json");
        let name = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        assert_eq!(
            site.read_object_bounded(
                "manifest/evil.e9999.w-x.json",
                super::MAX_COORD_OBJECT_BYTES
            )
            .unwrap(),
            None,
            "a planted fifo manifest must read as absent, not block"
        );
        assert_eq!(
            site.read_object_stream("manifest/evil.e9999.w-x.json", u64::MAX)
                .unwrap(),
            None,
            "even the uncapped read must refuse a fifo"
        );
        // A character device is the same shape — len 0, infinite
        // stream. /dev/zero stands in for a plantable device node.
        let dev = super::ErasureSite::Local(std::path::PathBuf::from("/dev"));
        assert_eq!(
            dev.read_object_stream("zero", super::MAX_COORD_OBJECT_BYTES)
                .unwrap(),
            None,
            "a device node must read as absent, not stream forever"
        );
        // The byte cap itself: a regular file longer than the bound
        // reads as absent; the stream read returns exactly the cap.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("obj"), b"0123456789").unwrap();
        let file_site = super::ErasureSite::Local(dir.path().to_path_buf());
        assert_eq!(
            file_site.read_object_bounded("obj", 4).unwrap(),
            None,
            "oversized regular object must read as absent"
        );
        assert_eq!(
            file_site.read_object_stream("obj", 4).unwrap(),
            Some(b"0123".to_vec()),
            "stream read must truncate to exactly the cap"
        );
    }

    /// A remote exchange that moves no bytes must die at the stall
    /// bound, not hang: `sleep` is the exact shape of a remote `cat`
    /// blocking on a planted fifo — no output, no exit, forever. The
    /// progress watchdog kills it and the caller sees `timed_out` —
    /// never an unbounded `child.wait()`.
    #[test]
    fn remote_stalled_exchange_is_killed_not_a_hang() {
        let mut child = std::process::Command::new("sleep")
            .arg("8")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let progress = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let started = std::time::Instant::now();
        let (status, timed_out) = super::wait_on_progress(
            &mut child,
            &progress,
            std::time::Duration::from_secs(1),
            None,
            "stalled test child",
        )
        .unwrap();
        assert!(timed_out, "a silent child must hit the stall bound");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "the stall bound must kill promptly, took {:?}",
            started.elapsed()
        );
        assert!(!status.success(), "a killed child cannot report success");
        assert!(
            child.try_wait().unwrap().is_some(),
            "a timed-out child must be reaped, not leaked"
        );
    }

    /// The watchdog's other edge: a child that keeps producing bytes is
    /// live traffic and must never be killed — liveness is measured by
    /// progress, not by a fixed deadline, so long-moving exchanges
    /// survive while silent stalls die.
    #[test]
    fn remote_progressing_exchange_is_not_killed() {
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg("i=0; while [ $i -lt 6 ]; do echo tick; i=$((i+1)); sleep 0.4; done")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let progress = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let drain = super::drain_pipe_bounded(
            child.stdout.take().expect("stdout piped"),
            4096,
            progress.clone(),
        );
        // Runs ~2.4s total with output every 0.4s — never idle for the
        // 1s stall bound.
        let (status, timed_out) = super::wait_on_progress(
            &mut child,
            &progress,
            std::time::Duration::from_secs(1),
            None,
            "progressing test child",
        )
        .unwrap();
        let (bytes, _) = drain.join().unwrap_or_default();
        assert!(!timed_out, "moving traffic must never trip the stall bound");
        assert!(status.success());
        assert!(!bytes.is_empty(), "progress bytes must be collected");
    }

    /// Forged/corrupt coordination metadata under rotation and respread
    /// churn: the quorum floor, bounded `data + parity` totals, and
    /// bounded coordination-object reads must hold no matter when the
    /// forged objects land relative to site-set rotations, re-spreads,
    /// gathers, and prunes. `AGENTFS_FUZZ_SEEDS` scales it into a soak;
    /// every seed asserts invariants (never just absence of crashes):
    /// a sub-quorum forged winner never displaces a committed
    /// generation, prune never deletes real objects over forged
    /// evidence, and nothing panics, overflows, or slurps past bounds.
    /// A forged spread replicated on enough sites to clear the floor is
    /// a lawful outcome (quorum-level forgery is indistinguishable from
    /// an unauthorized-but-valid spread) — those wins are tallied, and
    /// removing the forged objects must restore the sealed bytes.
    #[test]
    fn erasure_forged_metadata_seeded_fuzz() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        fn next(state: &mut u64) -> u64 {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        }
        let seeds: u64 = std::env::var("AGENTFS_FUZZ_SEEDS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(2);
        let mut cover = std::collections::BTreeMap::<String, u64>::new();
        let payload_of = |state: &mut u64| -> Vec<u8> {
            let n = next(state);
            format!("FORGED-{:016x}", n).into_bytes()
        };
        for seed in 1..=seeds {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(0x51) | 1;
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let input = erasure_fault_fixture(root);
            let sealed = erasure_tree_map(&input);
            let site_at = |index: usize| super::ErasureSite::Local(root.join(format!("s{index}")));
            let all_sites: Vec<_> = (0..7).map(site_at).collect();
            let base_set: Vec<_> = (0..5).map(site_at).collect();
            // Gen-1 sealed: data=3 parity=2 across the base five sites.
            super::erasure_spread_opts(&input, &base_set, 3, 2, &erasure_fault_opts("w-real"))
                .unwrap();

            // Churn dim: rotate the live set and respread the same
            // sealed bytes under a second writer — gen-2 same-key
            // manifests land on the rotated set, so forged objects now
            // compete against two committed generations at once.
            let rotate = next(&mut state) % 3;
            let rotated_set: Vec<usize> = match rotate {
                0 => vec![0, 1, 2, 3, 4],
                1 => vec![1, 2, 3, 4, 5],
                _ => vec![2, 3, 4, 5, 6],
            };
            if rotate > 0 {
                let rotated: Vec<_> = rotated_set.iter().map(|i| site_at(*i)).collect();
                super::erasure_spread_opts(&input, &rotated, 3, 2, &erasure_fault_opts("w-real2"))
                    .unwrap();
            }

            // Forgery injection: 1-3 shapes per seed, drawn
            // deterministically. Every injection is recorded so the
            // per-rel winner floor and lawful outcomes derive exactly.
            #[derive(Debug)]
            struct Forge {
                rel: &'static str,
                // The manifest NAME's seniority — divergent bodies can
                // share one name, so candidacy orders by (epoch, writer)
                // and dedups by content key.
                epoch: u64,
                writer: String,
                // The manifest object's own relative name — used to
                // resolve same-name overwrites.
                name_rel: String,
                // Content-key identity: bodies with equal manifest-
                // relevant fields share a key; `0` is reserved for the
                // sealed generation's real body.
                key: u64,
                // Sites where THIS body exists under THIS name. Total
                // key replication is the union over entries sharing
                // `key`; name-local replication (what survives a prune)
                // is the union over entries sharing `key` AND name.
                sites: std::collections::BTreeSet<usize>,
                data: usize,
                // Manifest entries exist by name; `parsed=false` marks
                // oversized objects the bounded read never parses.
                parsed: bool,
                // `erasure_layout_total` returns `Some` — an encoder-
                // plausible layout (`data >= 1`, total <= 255).
                arithmetic_ok: bool,
                // Reaches the codec then fails typed — whole-gather Err
                // evidence for the candidate-2 contract.
                decode_invalid: bool,
                // Bytes a consistent forged spread publishes if it wins.
                serves: Option<Vec<u8>>,
            }
            let mut planted: Vec<(usize, String)> = Vec::new();
            // Last writer of each (manifest name, site) — same-name
            // draws can overwrite one another's entries.
            let mut manifest_owner: std::collections::HashMap<(String, usize), usize> =
                std::collections::HashMap::new();
            let mut forges: Vec<Forge> = Vec::new();
            // Content-key ids for forged bodies start at 1; 0 names the
            // sealed generation's real body.
            let mut next_key: u64 = 1;
            let rels = ["a.txt", "c.txt", "sub/b.bin", "evil.txt"];
            let injections = 1 + (next(&mut state) % 3) as usize;
            for _shot in 0..injections {
                let rel = rels[(next(&mut state) % rels.len() as u64) as usize];
                let rep = 1 + (next(&mut state) % 5) as usize;
                // Forged epochs strictly out-seniority the real
                // generations (max real epoch is 2).
                let epoch = match next(&mut state) % 3 {
                    0 => 3 + (next(&mut state) % 6),
                    1 => u64::MAX >> 1,
                    _ => u64::MAX,
                };
                let writer = format!("w-evil-{}", next(&mut state) % 9);
                let shape = next(&mut state) % 8;
                let payload = payload_of(&mut state);
                // Rep sites are drawn across all seven site dirs so
                // injections land on sealed-only, shared, and
                // rotation-only sites alike.
                let mut picks: Vec<usize> = (0..7).collect();
                for i in (1..picks.len()).rev() {
                    let j = (next(&mut state) % (i as u64 + 1)) as usize;
                    picks.swap(i, j);
                }
                let rep_sites: Vec<usize> = picks.into_iter().take(rep).collect();
                let writer_ref = writer.as_str();
                match shape {
                    // Consistent forged spread: shards minted by
                    // erasure_encode — indistinguishable from an
                    // unauthorized-but-valid spread at the object layer.
                    0 | 1 => {
                        let data = match next(&mut state) % 4 {
                            0 => 1usize,
                            1 => 2,
                            _ => 3,
                        };
                        let parity = (next(&mut state) % 3) as usize;
                        let coded = agentfs::erasure_encode(&payload, data, parity).unwrap();
                        let digests: Vec<String> = coded
                            .shards
                            .iter()
                            .map(|shard| blake3::hash(shard).to_hex().to_string())
                            .collect();
                        let manifest = serde_json::json!({
                            "version": 1, "data": data, "parity": parity,
                            "original_len": coded.original_len,
                            "blake3": blake3::hash(&payload).to_hex().to_string(),
                            "shard_len": coded.shards.first().map(Vec::len).unwrap_or(0),
                            "shard_digests": digests,
                            "path": rel, "writer": writer_ref, "epoch": epoch,
                        });
                        let manifest_rel = super::erasure_site_manifest_rel(rel, epoch, writer_ref);
                        let key = next_key;
                        next_key += 1;
                        for &index in &rep_sites {
                            all_sites[index]
                                .write_object_atomic(
                                    writer_ref,
                                    &manifest_rel,
                                    &serde_json::to_vec(&manifest).unwrap(),
                                )
                                .unwrap();
                            planted.push((index, manifest_rel.clone()));
                            manifest_owner.insert((manifest_rel.clone(), index), forges.len());
                            for (shard_index, (shard, digest)) in
                                coded.shards.iter().zip(digests.iter()).enumerate()
                            {
                                let shard_rel =
                                    super::erasure_site_shard_rel(rel, shard_index, digest);
                                all_sites[index]
                                    .write_object_atomic(writer_ref, &shard_rel, shard)
                                    .unwrap();
                                planted.push((index, shard_rel));
                            }
                        }
                        forges.push(Forge {
                            rel,
                            epoch,
                            writer: writer.clone(),
                            name_rel: manifest_rel.clone(),
                            key,
                            sites: rep_sites.iter().copied().collect(),
                            data,
                            parsed: true,
                            arithmetic_ok: true,
                            decode_invalid: false,
                            serves: Some(payload),
                        });
                        *cover
                            .entry(format!("consistent_data{data}_rep{rep}"))
                            .or_insert(0) += 1;
                    }
                    // Impossible layouts: outside what the encoder can
                    // emit — `data + parity` beyond GF(256), overflowing,
                    // or `data = 0`. Candidacy-excluded, so a quorum of
                    // them must not even shadow a sealed generation. The
                    // 256..=4096 band is the tightened bound — totals the
                    // encoder can never emit must behave exactly like
                    // overflowing ones.
                    2 => {
                        let (data, parity) = match next(&mut state) % 6 {
                            0 => (3usize, u64::MAX as usize),
                            1 => (u64::MAX as usize, 1usize),
                            2 => (3usize, 253usize),
                            3 => (3usize, 300usize),
                            4 => (0usize, 3usize),
                            _ => (2usize, 5000usize),
                        };
                        let manifest = serde_json::json!({
                            "version": 1, "data": data, "parity": parity,
                            "original_len": payload.len() as u64,
                            "blake3": blake3::hash(&payload).to_hex().to_string(),
                            "shard_len": payload.len() as u64,
                            "shard_digests": [],
                            "path": rel, "writer": writer_ref, "epoch": epoch,
                        });
                        let manifest_rel = super::erasure_site_manifest_rel(rel, epoch, writer_ref);
                        for &index in &rep_sites {
                            all_sites[index]
                                .write_object_atomic(
                                    writer_ref,
                                    &manifest_rel,
                                    &serde_json::to_vec(&manifest).unwrap(),
                                )
                                .unwrap();
                            planted.push((index, manifest_rel.clone()));
                            manifest_owner.insert((manifest_rel.clone(), index), forges.len());
                        }
                        forges.push(Forge {
                            rel,
                            epoch,
                            writer: writer.clone(),
                            name_rel: manifest_rel.clone(),
                            key: next_key,
                            sites: rep_sites.iter().copied().collect(),
                            data,
                            parsed: true,
                            arithmetic_ok: false,
                            decode_invalid: false,
                            serves: None,
                        });
                        next_key += 1;
                        *cover.entry("impossible_total".into()).or_insert(0) += 1;
                    }
                    // Oversized forged objects: a padded-but-valid JSON
                    // manifest beyond the 16 MiB coordination bound, or
                    // an oversized shard under a known rel.
                    3 => {
                        if next(&mut state) % 2 == 0 {
                            let manifest = serde_json::json!({
                                "version": 1, "data": 1, "parity": 0,
                                "original_len": payload.len() as u64,
                                "blake3": blake3::hash(&payload).to_hex().to_string(),
                                "shard_len": payload.len() as u64,
                                "shard_digests": [blake3::hash(&payload).to_hex().to_string()],
                                "path": rel, "writer": writer_ref, "epoch": epoch,
                                "pad": "A".repeat(20 << 20),
                            });
                            let manifest_rel =
                                super::erasure_site_manifest_rel(rel, epoch, writer_ref);
                            let bytes = serde_json::to_vec(&manifest).unwrap();
                            for &index in &rep_sites {
                                all_sites[index]
                                    .write_object_atomic(writer_ref, &manifest_rel, &bytes)
                                    .unwrap();
                                planted.push((index, manifest_rel.clone()));
                                manifest_owner.insert((manifest_rel.clone(), index), forges.len());
                            }
                            forges.push(Forge {
                                rel,
                                epoch,
                                writer: writer.clone(),
                                name_rel: manifest_rel.clone(),
                                key: next_key,
                                sites: rep_sites.iter().copied().collect(),
                                data: 1,
                                parsed: false,
                                arithmetic_ok: true,
                                decode_invalid: false,
                                serves: None,
                            });
                            next_key += 1;
                            *cover.entry("oversized_manifest".into()).or_insert(0) += 1;
                        } else {
                            // Oversized shard under a real rel: the size
                            // pre-check must skip it without reading.
                            let shard_rel = super::erasure_site_shard_rel(rel, 0, &"0".repeat(16));
                            for &index in &rep_sites {
                                all_sites[index]
                                    .write_object_atomic(
                                        writer_ref,
                                        &shard_rel,
                                        &vec![0u8; 20 << 20],
                                    )
                                    .unwrap();
                                planted.push((index, shard_rel.clone()));
                            }
                            *cover.entry("oversized_shard".into()).or_insert(0) += 1;
                        }
                    }
                    // Quorum-but-unverifiable: a well-formed manifest
                    // with real shards and digests but a wrong whole-
                    // file BLAKE3 — the winner reaches decode and
                    // fails the final verification; documents the
                    // candidate-2 contract with exact behaviour.
                    4 => {
                        let coded = agentfs::erasure_encode(&payload, 3, 0).unwrap();
                        let digests: Vec<String> = coded
                            .shards
                            .iter()
                            .map(|shard| blake3::hash(shard).to_hex().to_string())
                            .collect();
                        let manifest = serde_json::json!({
                            "version": 1, "data": 3, "parity": 0,
                            "original_len": coded.original_len,
                            "blake3": "ff".repeat(32),
                            "shard_len": coded.shards.first().map(Vec::len).unwrap_or(0),
                            "shard_digests": digests,
                            "path": rel, "writer": writer_ref, "epoch": epoch,
                        });
                        let manifest_rel = super::erasure_site_manifest_rel(rel, epoch, writer_ref);
                        for &index in &rep_sites {
                            all_sites[index]
                                .write_object_atomic(
                                    writer_ref,
                                    &manifest_rel,
                                    &serde_json::to_vec(&manifest).unwrap(),
                                )
                                .unwrap();
                            planted.push((index, manifest_rel.clone()));
                            manifest_owner.insert((manifest_rel.clone(), index), forges.len());
                            for (shard_index, (shard, digest)) in
                                coded.shards.iter().zip(digests.iter()).enumerate()
                            {
                                let shard_rel =
                                    super::erasure_site_shard_rel(rel, shard_index, digest);
                                all_sites[index]
                                    .write_object_atomic(writer_ref, &shard_rel, shard)
                                    .unwrap();
                                planted.push((index, shard_rel));
                            }
                        }
                        forges.push(Forge {
                            rel,
                            epoch,
                            writer: writer.clone(),
                            name_rel: manifest_rel.clone(),
                            key: next_key,
                            sites: rep_sites.iter().copied().collect(),
                            data: 3,
                            parsed: true,
                            arithmetic_ok: true,
                            decode_invalid: true,
                            serves: None,
                        });
                        next_key += 1;
                        *cover.entry("decode_invalid".into()).or_insert(0) += 1;
                    }
                    // Divergent bodies under ONE manifest name — the
                    // class that found the prune name-vs-key hole: one
                    // <rel>.e<E>.<W>.json object carries several
                    // distinct bodies on disjoint site slices, so name-
                    // level replication is the union while content-key
                    // replication is per-slice. Bodies are drawn from
                    // the lawful families: consistent encodes, quorum-
                    // but-unverifiable BLAKE3, and — on sealed rels —
                    // a byte-copy of the real manifest (the real
                    // content key under a forged name).
                    5 | 6 => {
                        let manifest_rel = super::erasure_site_manifest_rel(rel, epoch, writer_ref);
                        // On sealed rels force the biting shape: the
                        // name is replicated to quorum (union >= the
                        // publish floor) while every slice sits below
                        // it — under name-presence counting prune
                        // would evict the real generation; under
                        // content-key counting it cannot. rep 3 or 4
                        // split across 2+ slices caps each at 2 sites.
                        let rep_sites: Vec<usize> = if sealed.contains_key(rel) {
                            let mut picks: Vec<usize> = (0..7).collect();
                            for i in (1..picks.len()).rev() {
                                let j = (next(&mut state) % (i as u64 + 1)) as usize;
                                picks.swap(i, j);
                            }
                            picks
                                .into_iter()
                                .take(3 + (next(&mut state) % 2) as usize)
                                .collect()
                        } else {
                            rep_sites.clone()
                        };
                        let slices = (2 + next(&mut state) % 2) as usize;
                        let mut slice_sites: Vec<Vec<usize>> = vec![Vec::new(); slices];
                        for (pos, &index) in rep_sites.iter().enumerate() {
                            slice_sites[pos % slices].push(index);
                        }
                        for slice in &slice_sites {
                            if slice.is_empty() {
                                continue;
                            }
                            let variant = next(&mut state) % 3;
                            let (body, key, data, decode_invalid, serves) = if variant == 0
                                && sealed.contains_key(rel)
                            {
                                // Adoption mirage: the real
                                // generation's manifest body under
                                // the forged name — shares the
                                // real content key.
                                let real_rel = super::erasure_site_manifest_rel(rel, 1, "w-real");
                                let body =
                                    std::fs::read(root.join(format!("s0/{real_rel}"))).unwrap();
                                (body, 0u64, 3usize, false, sealed.get(rel).cloned())
                            } else if variant <= 1 {
                                // Consistent encode of a fresh
                                // forged payload — the slice's own
                                // key.
                                let slice_payload = payload_of(&mut state);
                                let data = match next(&mut state) % 4 {
                                    0 => 1usize,
                                    1 => 2,
                                    _ => 3,
                                };
                                let parity = (next(&mut state) % 3) as usize;
                                let coded =
                                    agentfs::erasure_encode(&slice_payload, data, parity).unwrap();
                                let digests: Vec<String> = coded
                                    .shards
                                    .iter()
                                    .map(|shard| blake3::hash(shard).to_hex().to_string())
                                    .collect();
                                let manifest = serde_json::json!({
                                    "version": 1, "data": data, "parity": parity,
                                    "original_len": coded.original_len,
                                    "blake3": blake3::hash(&slice_payload).to_hex().to_string(),
                                    "shard_len": coded.shards.first().map(Vec::len).unwrap_or(0),
                                    "shard_digests": digests,
                                    "path": rel, "writer": writer_ref, "epoch": epoch,
                                });
                                for &index in slice {
                                    for (shard_index, (shard, digest)) in
                                        coded.shards.iter().zip(digests.iter()).enumerate()
                                    {
                                        let shard_rel =
                                            super::erasure_site_shard_rel(rel, shard_index, digest);
                                        all_sites[index]
                                            .write_object_atomic(writer_ref, &shard_rel, shard)
                                            .unwrap();
                                        planted.push((index, shard_rel));
                                    }
                                }
                                (
                                    serde_json::to_vec(&manifest).unwrap(),
                                    next_key,
                                    data,
                                    false,
                                    Some(slice_payload),
                                )
                            } else {
                                // Quorum-but-unverifiable slice:
                                // real shards, wrong file BLAKE3.
                                let slice_payload = payload_of(&mut state);
                                let coded = agentfs::erasure_encode(&slice_payload, 3, 0).unwrap();
                                let digests: Vec<String> = coded
                                    .shards
                                    .iter()
                                    .map(|shard| blake3::hash(shard).to_hex().to_string())
                                    .collect();
                                let manifest = serde_json::json!({
                                    "version": 1, "data": 3, "parity": 0,
                                    "original_len": coded.original_len,
                                    "blake3": "ff".repeat(32),
                                    "shard_len": coded.shards.first().map(Vec::len).unwrap_or(0),
                                    "shard_digests": digests,
                                    "path": rel, "writer": writer_ref, "epoch": epoch,
                                });
                                for &index in slice {
                                    for (shard_index, (shard, digest)) in
                                        coded.shards.iter().zip(digests.iter()).enumerate()
                                    {
                                        let shard_rel =
                                            super::erasure_site_shard_rel(rel, shard_index, digest);
                                        all_sites[index]
                                            .write_object_atomic(writer_ref, &shard_rel, shard)
                                            .unwrap();
                                        planted.push((index, shard_rel));
                                    }
                                }
                                (
                                    serde_json::to_vec(&manifest).unwrap(),
                                    next_key,
                                    3usize,
                                    true,
                                    None,
                                )
                            };
                            if key != 0 {
                                next_key += 1;
                            }
                            for &index in slice {
                                all_sites[index]
                                    .write_object_atomic(writer_ref, &manifest_rel, &body)
                                    .unwrap();
                                planted.push((index, manifest_rel.clone()));
                                manifest_owner.insert((manifest_rel.clone(), index), forges.len());
                            }
                            forges.push(Forge {
                                rel,
                                epoch,
                                writer: writer.clone(),
                                name_rel: manifest_rel.clone(),
                                key,
                                sites: slice.iter().copied().collect(),
                                data,
                                parsed: true,
                                arithmetic_ok: true,
                                decode_invalid,
                                serves,
                            });
                        }
                        *cover.entry("divergent_same_name".into()).or_insert(0) += 1;
                    }
                    // Oversized coordination objects beyond manifests:
                    // leases and intents above the bound read as absent.
                    _ => {
                        let rel_name = if next(&mut state) % 2 == 0 {
                            super::erasure_lease_rel(writer_ref)
                        } else {
                            super::erasure_intent_rel(epoch, writer_ref)
                        };
                        let body = vec![b'{'; 20 << 20];
                        for &index in &rep_sites {
                            all_sites[index]
                                .write_object_atomic(writer_ref, &rel_name, &body)
                                .unwrap();
                            planted.push((index, rel_name.clone()));
                        }
                        *cover.entry("oversized_coord".into()).or_insert(0) += 1;
                    }
                }
            }

            // Resolve same-name overwrites: the LAST write to a
            // (name, site) pair survives — earlier bodies under the
            // same name keep only the sites they still hold.
            for (fi, f) in forges.iter_mut().enumerate() {
                let name_rel = f.name_rel.clone();
                f.sites
                    .retain(|index| manifest_owner.get(&(name_rel.clone(), *index)) == Some(&fi));
            }

            // Derive per-rel outcomes exactly. Replication is per
            // *content key*: gather counts a body's sites across ALL
            // names (union over forges sharing `key`); prune counts it
            // among the surviving name's own entries only. The real
            // generations are key 0 — their body exists at the real
            // manifest names on the sealed sites (e1.w-real on the
            // base five; plus e2.w-real2 on the rotated set when the
            // dim rotated).
            let real_sites: std::collections::BTreeSet<usize> = if rotate > 0 {
                (0..5).chain(rotated_set.iter().copied()).collect()
            } else {
                (0..5).collect()
            };
            let real_epoch: u64 = if rotate > 0 { 2 } else { 1 };
            let real_writer: &'static str = if rotate > 0 { "w-real2" } else { "w-real" };
            let mut may_win: std::collections::BTreeMap<&'static str, bool> =
                std::collections::BTreeMap::new();
            let mut serving: std::collections::BTreeMap<&'static str, Vec<Vec<u8>>> =
                std::collections::BTreeMap::new();
            // Per-file refusal contract: a quorum-replicated but
            // unverifiable winner blocks only its own rel — the rel is
            // reported in files_incomplete/files_blocked, never serves,
            // and never aborts the gather. The elected candidate is
            // modeled exactly, so a decode-invalid winner is
            // deterministically blocked.
            let mut det_blocked: std::collections::BTreeSet<&'static str> =
                std::collections::BTreeSet::new();
            // Prune's reconstructability: only lawful when the winning
            // (epoch, writer) NAME carries a content key whose
            // name-local replication reaches max(its data, floor) —
            // divergent bodies under that name count separately.
            let mut prune_evicts: std::collections::BTreeMap<&'static str, bool> =
                std::collections::BTreeMap::new();
            // Post-prune outcomes per rel: sealed bytes must come back,
            // a forged payload may lawfully be served, or the rel is
            // deterministically blocked.
            let mut post_must_sealed: std::collections::BTreeSet<&'static str> =
                std::collections::BTreeSet::new();
            let mut post_det_blocked: std::collections::BTreeSet<&'static str> =
                std::collections::BTreeSet::new();
            let mut post_serving: std::collections::BTreeMap<&'static str, Vec<Vec<u8>>> =
                std::collections::BTreeMap::new();
            let mut expected_incomplete = 0u64;
            let ambiguous_incomplete = 0u64;
            for rel in rels {
                // Oversized/unparseable manifest objects are skipped at
                // LISTING time — they are invisible to both gather's
                // election and prune's name seniority, so "visible"
                // means a parseable body.
                let group: Vec<&Forge> =
                    forges.iter().filter(|f| f.rel == rel && f.parsed).collect();
                let any_manifest_object = !group.is_empty();
                // Total per-key replication across all names, plus the
                // sealed sites for the real key.
                let rep_of = |f: &&Forge| -> usize {
                    let mut union = f.sites.clone();
                    for other in &group {
                        if other.key == f.key {
                            union.extend(other.sites.iter().copied());
                        }
                    }
                    if f.key == 0 {
                        union.extend(real_sites.iter().copied());
                    }
                    union.len()
                };
                let floor_rel = (if sealed.contains_key(rel) { 3 } else { 0 }).max(
                    group
                        .iter()
                        .filter(|f| f.arithmetic_ok)
                        .map(|f| f.data.min(rep_of(f)))
                        .max()
                        .unwrap_or(0),
                );
                // Gather's election: candidates in (epoch, writer)
                // descending order — within one name, first-occurrence
                // site order — each content key tried once; the first
                // reaching max(its data, floor) is elected. The real
                // generation stands as the lowest-seniority candidate
                // on sealed rels.
                let real_forge = Forge {
                    rel,
                    epoch: real_epoch,
                    writer: real_writer.to_string(),
                    name_rel: super::erasure_site_manifest_rel(rel, real_epoch, real_writer),
                    key: 0,
                    sites: real_sites.clone(),
                    data: 3,
                    parsed: true,
                    arithmetic_ok: true,
                    decode_invalid: false,
                    serves: sealed.get(rel).cloned(),
                };
                let mut ordered: Vec<(u64, &str, usize, &Forge)> = group
                    .iter()
                    .map(|f| {
                        (
                            f.epoch,
                            f.writer.as_str(),
                            *f.sites.iter().min().unwrap_or(&usize::MAX),
                            *f,
                        )
                    })
                    .collect();
                if sealed.contains_key(rel) {
                    ordered.push((real_epoch, real_writer, 0, &real_forge));
                }
                ordered.sort_by(|a, b| (b.0, b.1).cmp(&(a.0, a.1)).then(a.2.cmp(&b.2)));
                let mut seen_keys = std::collections::BTreeSet::new();
                let mut elected: Option<&Forge> = None;
                for (_, _, _, f) in &ordered {
                    if !f.arithmetic_ok {
                        continue;
                    }
                    if !seen_keys.insert(f.key) {
                        continue;
                    }
                    if rep_of(f) >= f.data.max(floor_rel) {
                        elected = Some(*f);
                        break;
                    }
                }
                // `may_win` means "a forged body can displace the sealed
                // bytes" — an elected real key serves sealed bytes
                // under any name.
                may_win.insert(rel, elected.map(|f| f.key != 0).unwrap_or(false));
                if let Some(winner) = elected {
                    if winner.decode_invalid {
                        det_blocked.insert(rel);
                        expected_incomplete += 1;
                    } else if let Some(payload) = &winner.serves {
                        serving.entry(rel).or_default().push(payload.clone());
                    }
                }
                // A forged-only rel (no sealed generation) reports
                // incomplete whenever a manifest object exists for it
                // — parseable or not — but no candidate can lawfully
                // win.
                if !sealed.contains_key(rel) && elected.is_none() && any_manifest_object {
                    expected_incomplete += 1;
                }
                // Prune's winner name: the most senior (epoch, writer)
                // among name-eligible entries (unparseable bodies and
                // arithmetic-ok ones count; arithmetically impossible
                // bodies do not). Real names compete too — a rel with
                // no name-eligible forgery is won by the real
                // generation and nothing real is deleted.
                let mut name_pool: Vec<(u64, &str)> = forges
                    .iter()
                    .filter(|f| f.rel == rel)
                    .filter(|f| f.parsed && f.arithmetic_ok)
                    .map(|f| (f.epoch, f.writer.as_str()))
                    .collect();
                if sealed.contains_key(rel) {
                    name_pool.push((1, "w-real"));
                    if rotate > 0 {
                        name_pool.push((2, "w-real2"));
                    }
                }
                let winner_name = name_pool.into_iter().max();
                let evicts = match winner_name {
                    Some((we, ww)) => forges
                        .iter()
                        .filter(|f| f.rel == rel && f.epoch == we && f.writer == ww)
                        .filter(|f| f.parsed && f.arithmetic_ok)
                        .any(|f| {
                            let local: std::collections::BTreeSet<usize> = forges
                                .iter()
                                .filter(|g| {
                                    g.rel == rel
                                        && g.epoch == we
                                        && g.writer == ww
                                        && g.key == f.key
                                })
                                .flat_map(|g| g.sites.iter().copied())
                                .collect();
                            local.len() >= f.data.max(floor_rel)
                        }),
                    None => false,
                };
                prune_evicts.insert(rel, evicts);
                // Post-prune election for this rel: when the winning
                // name lawfully reconstructs, juniors (including the
                // real generations) are deleted — surviving candidates
                // are that name's own bodies and replication collapses
                // to name-local counts, with the floor recomputed over
                // what survives. When nothing is evicted the pre-prune
                // election stands.
                let post_elected: Option<&Forge> = if evicts {
                    let (we, ww) = winner_name.unwrap();
                    let mut survivors: Vec<&Forge> = forges
                        .iter()
                        .filter(|f| f.rel == rel && f.parsed && f.epoch == we && f.writer == ww)
                        .collect();
                    let local_rep = |f: &&Forge| -> usize {
                        forges
                            .iter()
                            .filter(|g| {
                                g.rel == rel
                                    && g.parsed
                                    && g.key == f.key
                                    && g.epoch == we
                                    && g.writer == ww
                            })
                            .flat_map(|g| g.sites.iter().copied())
                            .collect::<std::collections::BTreeSet<_>>()
                            .len()
                    };
                    let floor_post = survivors
                        .iter()
                        .filter(|f| f.arithmetic_ok)
                        .map(|f| f.data.min(local_rep(f)))
                        .max()
                        .unwrap_or(0);
                    survivors.sort_by(|a, b| {
                        a.sites
                            .iter()
                            .min()
                            .unwrap_or(&usize::MAX)
                            .cmp(b.sites.iter().min().unwrap_or(&usize::MAX))
                    });
                    let mut seen = std::collections::BTreeSet::new();
                    let mut w = None;
                    for f in &survivors {
                        if !f.arithmetic_ok || !seen.insert(f.key) {
                            continue;
                        }
                        if local_rep(f) >= f.data.max(floor_post) {
                            w = Some(*f);
                            break;
                        }
                    }
                    w
                } else {
                    elected
                };
                match post_elected {
                    Some(w) if w.decode_invalid => {
                        post_det_blocked.insert(rel);
                    }
                    Some(w) if w.key == 0 => {
                        post_must_sealed.insert(rel);
                    }
                    Some(w) => {
                        if let Some(payload) = &w.serves {
                            post_serving.entry(rel).or_default().push(payload.clone());
                        }
                    }
                    None => {
                        // Only reported blocked when the rel actually
                        // has manifest objects for gather to inspect —
                        // an unsealed rel with none is simply absent.
                        if !sealed.contains_key(rel) && any_manifest_object {
                            post_det_blocked.insert(rel);
                        }
                    }
                }
            }

            // Gather over the union of all sites: every injected object
            // is visible to this gather.
            let mapped: Vec<Option<(usize, super::ErasureSite)>> =
                (0..7).map(|index| Some((index, site_at(index)))).collect();
            let output = root.join("gathered");
            let gather = super::erasure_gather_sites(&mapped, &output);
            let check_tree = |dir: &std::path::Path,
                              label: &str,
                              serving: &std::collections::BTreeMap<&'static str, Vec<Vec<u8>>>|
             -> (std::collections::BTreeMap<String, Vec<u8>>, usize) {
                let gathered = erasure_tree_map(dir);
                let mut lawful_forged = 0usize;
                for (rel, bytes) in &gathered {
                    if let Some(sealed_bytes) = sealed.get(rel) {
                        let lawful = serving
                            .get(rel.as_str())
                            .map(|choices| choices.iter().any(|p| p == bytes))
                            .unwrap_or(false);
                        assert!(
                            bytes == sealed_bytes || lawful,
                            "seed {seed} {label}: {rel} served unaccountable bytes"
                        );
                        if bytes != sealed_bytes {
                            lawful_forged += 1;
                        }
                    } else {
                        let choices = serving
                            .get(rel.as_str())
                            .unwrap_or_else(|| panic!("seed {seed}: unaccounted rel {rel}"));
                        assert!(
                            choices.iter().any(|p| p == bytes),
                            "seed {seed} {label}: forged-only {rel} published \
                             without reaching the floor"
                        );
                    }
                }
                (gathered, lawful_forged)
            };
            match &gather {
                Ok(report) => {
                    let (gathered, lawful_forged) = check_tree(&output, "gather", &serving);
                    *cover.entry("forged_won_lawful".into()).or_insert(0) += lawful_forged as u64;
                    for rel in sealed.keys() {
                        let present = gathered.get(rel.as_str());
                        if det_blocked.contains(rel.as_str()) {
                            assert!(
                                present.is_none(),
                                "seed {seed}: {rel} served under an unverifiable winner"
                            );
                            continue;
                        }
                        assert!(
                            present.is_some(),
                            "seed {seed}: sealed {rel} missing from gather output"
                        );
                        if !may_win[rel.as_str()] {
                            assert_eq!(
                                present.unwrap(),
                                &sealed[rel],
                                "seed {seed}: sub-quorum forged winner displaced sealed {rel}"
                            );
                        }
                    }
                    let incomplete = report["files_incomplete"].as_u64().unwrap_or(u64::MAX);
                    assert!(
                        (expected_incomplete..=expected_incomplete + ambiguous_incomplete)
                            .contains(&incomplete),
                        "seed {seed}: files_incomplete accounting drifted: {report} gathered={:?} forges={forges:?}",
                        gathered.keys().collect::<Vec<_>>()
                    );
                    // files_blocked names every incomplete rel, 1:1, so
                    // an operator can delete exactly the poisoned
                    // manifests.
                    let blocked = report["files_blocked"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    assert_eq!(
                        blocked.len() as u64,
                        incomplete,
                        "seed {seed}: files_blocked must name every incomplete rel: {report}"
                    );
                    for rel in &det_blocked {
                        assert!(
                            blocked.iter().any(|v| v.as_str() == Some(*rel)),
                            "seed {seed}: deterministically blocked {rel} missing from files_blocked: {report}"
                        );
                    }
                    if !det_blocked.is_empty() {
                        *cover.entry("gather_blocked".into()).or_insert(0) += 1;
                    }
                }
                Err(error) => {
                    // Per-file refusals report through files_blocked; a
                    // whole-gather Err remains lawful for structural
                    // failures (site listings, manifest-tree, output IO)
                    // — it must stay typed, and still must not leave
                    // forged bytes at rels a forgery could not win.
                    let text = format!("{error:#}");
                    assert!(
                        text.contains("reconstruct")
                            || text.contains("shard")
                            || text.contains("manifest")
                            || text.contains("decod")
                            || text.contains("site"),
                        "seed {seed}: gather refused untyped: {text}"
                    );
                    *cover.entry("gather_err_abort".into()).or_insert(0) += 1;
                    for rel in sealed.keys() {
                        if !may_win[rel.as_str()] && output.join(rel).exists() {
                            assert_eq!(
                                std::fs::read(output.join(rel)).unwrap(),
                                sealed[rel],
                                "seed {seed}: aborted gather left forged bytes at {rel}"
                            );
                        }
                    }
                }
            }

            // Prune --apply over the forged evidence. On rels no forgery
            // could win, real manifests must survive on disk and the
            // post-prune gather must serve sealed bytes; a forgery that
            // lawfully cleared the floor may evict the older generation
            // — that is the declared quorum-forgery residual. A live
            // lease from the rotated respread (2s TTL) can lawfully
            // refuse a fast-running seed — retry past the TTL.
            let mut prune = None;
            for _attempt in 0..4 {
                match super::erasure_prune_sites(&all_sites, true, 1) {
                    Ok(report) => {
                        prune = Some(report);
                        break;
                    }
                    Err(_) => std::thread::sleep(std::time::Duration::from_secs(3)),
                }
            }
            let prune = prune.expect("seed: prune refused past the real lease TTL");
            let pre_listed: Vec<String> = (0..7)
                .flat_map(|index| {
                    let mut names = Vec::new();
                    let mut stack = vec![root.join(format!("s{index}/manifest"))];
                    while let Some(dir) = stack.pop() {
                        if let Ok(entries) = std::fs::read_dir(&dir) {
                            for entry in entries.flatten() {
                                let path = entry.path();
                                if path.is_dir() {
                                    stack.push(path);
                                } else {
                                    names.push(format!(
                                        "s{index}/{}",
                                        entry.file_name().to_string_lossy()
                                    ));
                                }
                            }
                        }
                    }
                    names
                })
                .collect();
            for rel in sealed.keys() {
                if prune_evicts[rel.as_str()] {
                    continue;
                }
                let basename = rel.rsplit('/').next().unwrap();
                let surviving: usize = (0..7)
                    .map(|index| {
                        let mut count = 0usize;
                        let mut stack = vec![root.join(format!("s{index}/manifest"))];
                        while let Some(dir) = stack.pop() {
                            if let Ok(entries) = std::fs::read_dir(&dir) {
                                for entry in entries.flatten() {
                                    let path = entry.path();
                                    if path.is_dir() {
                                        stack.push(path);
                                        continue;
                                    }
                                    let name = entry.file_name().to_string_lossy().to_string();
                                    if name.starts_with(&format!("{basename}.e"))
                                        && !name.contains("w-evil")
                                    {
                                        count += 1;
                                    }
                                }
                            }
                        }
                        count
                    })
                    .sum();
                assert!(
                    surviving >= 5,
                    "seed {seed}: prune deleted real {rel} manifests over                      forged evidence ({surviving} left): {prune}"
                );
            }
            let post_output = root.join("post-prune");
            let post = super::erasure_gather_sites(&mapped, &post_output);
            match &post {
                Ok(report) => {
                    let (gathered, lawful_forged) =
                        check_tree(&post_output, "post-prune", &post_serving);
                    *cover.entry("forged_won_lawful".into()).or_insert(0) += lawful_forged as u64;
                    for rel in sealed.keys() {
                        let present = gathered.get(rel.as_str());
                        if post_must_sealed.contains(rel.as_str()) {
                            assert_eq!(
                                present,
                                Some(&sealed[rel]),
                                "seed {seed}: post-prune gather lost sealed {rel}"
                            );
                        } else if post_det_blocked.contains(rel.as_str()) {
                            assert!(
                                present.is_none(),
                                "seed {seed}: post-prune gather served blocked {rel}"
                            );
                        } else {
                            assert!(
                                present.is_some(),
                                "seed {seed}: post-prune gather lost {rel} entirely"
                            );
                        }
                    }
                    for rel in &post_det_blocked {
                        assert!(
                            !gathered.contains_key(*rel),
                            "seed {seed}: post-prune gather served blocked {rel}"
                        );
                        let listed: Vec<String> = (0..7)
                            .flat_map(|index| {
                                let mut names = Vec::new();
                                let mut stack = vec![root.join(format!("s{index}/manifest"))];
                                while let Some(dir) = stack.pop() {
                                    if let Ok(entries) = std::fs::read_dir(&dir) {
                                        for entry in entries.flatten() {
                                            let path = entry.path();
                                            if path.is_dir() {
                                                stack.push(path);
                                            } else {
                                                names.push(format!(
                                                    "s{index}/{}",
                                                    entry.file_name().to_string_lossy()
                                                ));
                                            }
                                        }
                                    }
                                }
                                names
                            })
                            .collect();
                        assert!(
                            report["files_blocked"]
                                .as_array()
                                .is_some_and(|b| b.iter().any(|v| v.as_str() == Some(*rel))),
                            "seed {seed}: post-prune gather did not report blocked {rel}: {report} \
                             forges={forges:?} manifests={listed:?} pre={pre_listed:?} prune={prune}"
                        );
                    }
                }
                Err(error) => {
                    // Whole-gather Err is lawful only for structural
                    // failures; blocked rels report through
                    // files_blocked now.
                    let text = format!("{error:#}");
                    assert!(
                        text.contains("reconstruct")
                            || text.contains("shard")
                            || text.contains("manifest")
                            || text.contains("decod")
                            || text.contains("site"),
                        "seed {seed}: post-prune gather refused untyped: {text}"
                    );
                    *cover.entry("post_prune_err_abort".into()).or_insert(0) += 1;
                }
            }

            // A spread attempt while the forged objects still sit on
            // the sites: lawful outcomes are a converged commit or a
            // typed refusal — a forged name ratcheting the epoch floor
            // to u64::MAX exhausts the fencing sequence, which must
            // refuse typed (never panic, never wrap to epoch 0).
            let spread_during =
                super::erasure_spread_opts(&input, &base_set, 3, 2, &erasure_fault_opts("w-live"));
            if let Err(error) = &spread_during {
                let text = format!("{error:#}");
                let reason = if text.contains("epoch") {
                    "spread_refused_epoch_floor"
                } else if text.contains("Fenced") {
                    "spread_refused_fenced"
                } else if text.contains("Divergent") {
                    "spread_refused_divergent"
                } else if text.contains("contention") || text.contains("manifest") {
                    "spread_refused_contention"
                } else {
                    panic!("seed {seed}: spread under forged objects refused untyped: {text}")
                };
                *cover.entry(reason.to_string()).or_insert(0) += 1;
            } else {
                *cover.entry("spread_under_forged_ok".into()).or_insert(0) += 1;
            }

            // Cleanup: remove every forged object, then a lawful
            // respread must converge — forged residue never bricks the
            // site set. (If a lawful forgery evicted a real generation,
            // the respread re-commits it.)
            for (index, rel) in planted.drain(..) {
                let _ = all_sites[index].remove_object(&rel);
            }
            super::erasure_spread_opts(&input, &base_set, 3, 2, &erasure_fault_opts("w-clean"))
                .unwrap();
            let clean_output = root.join("clean");
            super::erasure_gather_sites(&mapped, &clean_output).unwrap();
            for rel in sealed.keys() {
                assert_eq!(
                    std::fs::read(clean_output.join(rel)).unwrap(),
                    sealed[rel],
                    "seed {seed}: post-cleanup sealed {rel} diverged"
                );
            }
            *cover.entry(format!("rotate{rotate}")).or_insert(0) += 1;
            eprintln!(
                "forged-metadata fuzz seed {seed}: rotate={rotate} injections={injections}                  forges={forges:?} det_blocked={det_blocked:?}                  gather_err={} objects_removed={}",
                gather.is_err(),
                prune["objects_removed"]
            );
        }
        eprintln!("forged-metadata fuzz coverage: {cover:?}");
    }

    /// Prune's keep-rule must count only what survives the deletion:
    /// the winning (epoch, writer) pair's own manifests. Counting
    /// same-key evidence from shadowed generations lets a rotated
    /// adoption generation — whose manifests land on newcomers only —
    /// order the sealed copies to deletion and drop the surviving
    /// manifest quorum below `data`.
    #[test]
    fn erasure_prune_rotated_adoption_keeps_serving_manifests() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let input = erasure_fault_fixture(root);
        let site_at = |index: usize| super::ErasureSite::Local(root.join(format!("s{index}")));
        let base_set: Vec<_> = (0..5).map(site_at).collect();
        let rotated_set: Vec<_> = (1..6).map(site_at).collect();
        super::erasure_spread_opts(&input, &base_set, 3, 2, &erasure_fault_opts("w-real")).unwrap();
        // Same-content respread on the rotated set: the sealed content
        // adopts on shared sites and commits e2 manifests only on the
        // newcomer s5 — the e1 manifests on s0-s4 are the only serving
        // evidence the original set has.
        super::erasure_spread_opts(&input, &rotated_set, 3, 2, &erasure_fault_opts("w-real2"))
            .unwrap();
        let all_sites: Vec<_> = (0..6).map(site_at).collect();
        let report = super::erasure_prune_sites(&all_sites, true, 1).unwrap();
        assert_eq!(
            report["objects_removed"].as_u64().unwrap_or(u64::MAX),
            0,
            "prune must not order the serving e1 manifests to deletion \
             over a thin e2 winner: {report}"
        );
        // The original set still serves every file byte-identically.
        let mapped: Vec<Option<(usize, super::ErasureSite)>> =
            (0..5).map(|index| Some((index, site_at(index)))).collect();
        let output = root.join("gathered");
        let gather = super::erasure_gather_sites(&mapped, &output).unwrap();
        assert_eq!(gather["files_incomplete"].as_u64().unwrap_or(1), 0);
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&input));
    }

    /// N2 re-measure with the monotonic wait bound: slow clocks at
    /// 1/4, 1/8, 1/16 against 1x/8x/16x fast peers. Every loser must
    /// refuse typed inside a real-time bound — liveness degrades,
    /// termination never does.
    #[test]
    fn erasure_clock_slow_bound_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        for (rate_slow, rate_fast) in [
            ("1/4", "1/1"),
            ("1/8", "1/1"),
            ("1/16", "1/1"),
            ("1/8", "8/1"),
            ("1/16", "16/1"),
        ] {
            let root = temp.path().join(format!(
                "slow{}_fast{}",
                rate_slow.replace('/', "_"),
                rate_fast.replace('/', "_")
            ));
            std::fs::create_dir_all(&root).unwrap();
            erasure_fault_fixture(&root);
            erasure_divergent_input(&root, "other");
            erasure_seed_expired_lease(&root, &erasure_fault_local_sites(&root), 4);
            let started = std::time::Instant::now();
            let slow = erasure_spawn_child(
                "erasure_clock_slow_bound_battery",
                &root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-slow"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "4_000"),
                    ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                    ("AGENTFS_ERASURE_CLOCK_RATE", rate_slow),
                ],
            );
            std::thread::sleep(std::time::Duration::from_millis(300));
            let fast = erasure_spawn_child(
                "erasure_clock_slow_bound_battery",
                &root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-fast"),
                    ("AGENTFS_CHILD_INPUT", "b"),
                    ("AGENTFS_CHILD_TTL_MS", "4_000"),
                    ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                    ("AGENTFS_ERASURE_CLOCK_RATE", rate_fast),
                ],
            );
            let out_slow = erasure_wait_bounded(slow, std::time::Duration::from_secs(240));
            let out_fast = erasure_wait_bounded(fast, std::time::Duration::from_secs(240));
            let elapsed = started.elapsed();
            let tag = format!("{rate_slow} vs {rate_fast}");
            let oks = [out_slow.status.success(), out_fast.status.success()]
                .iter()
                .filter(|ok| **ok)
                .count();
            assert!(oks <= 1, "{tag}: never two winners");
            for (name, out) in [("slow", &out_slow), ("fast", &out_fast)] {
                if !out.status.success() {
                    assert!(
                        erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
                        "{tag}: {name} must refuse typed: {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
            }
            assert!(
                elapsed < std::time::Duration::from_secs(120),
                "{tag}: must terminate inside a real-time bound, took {elapsed:?}"
            );
        }
    }

    /// N2 attack battery: clock rates far beyond the ~3x ratchet bound
    /// in both directions, plus a clock that runs backwards across
    /// lease renewals. The failure must stay liveness-only: <=1 winner,
    /// every loser refused typed, gather deterministic.
    #[test]
    fn erasure_clock_skew_extreme_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        // (rate_a, rate_b, reverse_a) — the backwards case runs a normal
        // rate in reverse so its deadlines regress across renewals.
        for (rate_a, rate_b, reverse_a) in [
            ("8/1", "1/8", false),
            ("1/8", "8/1", false),
            ("16/1", "1/1", false),
            ("1/1", "1/1", true),
            ("16/1", "1/1", true),
        ] {
            let root = temp.path().join(format!(
                "skew-{}-{}-{}",
                rate_a.replace('/', "_"),
                rate_b.replace('/', "_"),
                reverse_a
            ));
            std::fs::create_dir_all(&root).unwrap();
            erasure_fault_fixture(&root);
            let other = erasure_divergent_input(&root, "other");
            erasure_seed_expired_lease(&root, &erasure_fault_local_sites(&root), 4);
            let mut envs_a = vec![
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "4_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_CLOCK_RATE", rate_a),
            ];
            if reverse_a {
                envs_a.push(("AGENTFS_ERASURE_CLOCK_REVERSE", "1"));
            }
            let alpha = erasure_spawn_child("erasure_clock_skew_extreme_battery", &root, &envs_a);
            std::thread::sleep(std::time::Duration::from_millis(400));
            let beta = erasure_spawn_child(
                "erasure_clock_skew_extreme_battery",
                &root,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-beta"),
                    ("AGENTFS_CHILD_INPUT", "b"),
                    ("AGENTFS_CHILD_TTL_MS", "4_000"),
                    ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                    ("AGENTFS_ERASURE_CLOCK_RATE", rate_b),
                ],
            );
            let out_a = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
            let out_b = erasure_wait_bounded(beta, std::time::Duration::from_secs(240));
            let tag = format!("{rate_a}x{reverse_a} vs {rate_b}");
            let oks = [out_a.status.success(), out_b.status.success()]
                .iter()
                .filter(|ok| **ok)
                .count();
            assert!(
                oks <= 1,
                "{tag}: extreme skew must never produce two winners, a={:?} b={:?}",
                out_a.status,
                out_b.status
            );
            for (name, out) in [("a", &out_a), ("b", &out_b)] {
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    assert!(
                        erasure_is_typed_refusal(&stderr),
                        "{tag}: loser {name} must be refused typed, got: {stderr}"
                    );
                }
            }
            // Gather must be deterministic and byte-identical to the
            // winner's input — or absent when nobody committed.
            let output = root.join("g");
            let output2 = root.join("g2");
            match (
                super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output),
                super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output2),
            ) {
                (Ok(_), Ok(_)) => {
                    let map = erasure_tree_map(&output);
                    assert_eq!(
                        map,
                        erasure_tree_map(&output2),
                        "{tag}: gather must be deterministic"
                    );
                    let winner_input = if out_b.status.success() {
                        &other
                    } else {
                        &root.join("tree")
                    };
                    assert_eq!(
                        map,
                        erasure_tree_map(winner_input),
                        "{tag}: gather must equal the winner"
                    );
                }
                (Err(_), Err(_)) => assert!(
                    !out_a.status.success() && !out_b.status.success(),
                    "{tag}: no committed generation but a writer reported Ok"
                ),
                (a, b) => panic!("{tag}: gather flapped: {a:?} vs {b:?}"),
            }
        }
    }

    /// Writer-incarnation battery (N5): a writer name is owned by the
    /// incarnation (nonce) holding its lease. A second process reusing a
    /// live name gets a typed refusal or a bounded wait — never a silent
    /// alias; a dead name is superseded after proof; a superseded zombie
    /// is refused; a legitimate restart converges.
    #[test]
    fn erasure_writer_incarnation_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }

        // ---- Live-name collision: beta reuses w-alpha while alpha's
        // lease is live → beta must be refused typed at the bound.
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        erasure_fault_fixture(&root);
        erasure_divergent_input(&root, "other");
        let sites = erasure_fault_local_sites(&root);
        erasure_seed_expired_lease(&root, &sites, 4);
        let alpha = erasure_spawn_child(
            "erasure_writer_incarnation_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "12_000"),
            ],
        );
        assert!(erasure_wait_epoch_manifests(
            &root,
            5,
            std::time::Duration::from_secs(120)
        ));
        let beta = erasure_spawn_child(
            "erasure_writer_incarnation_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "5_000"),
            ],
        );
        let out_beta = erasure_wait_bounded(beta, std::time::Duration::from_secs(120));
        assert!(
            !out_beta.status.success(),
            "live-name collision must not produce a second winner"
        );
        let stderr = String::from_utf8_lossy(&out_beta.stderr);
        assert!(
            erasure_is_typed_refusal(&stderr),
            "duplicate live writer name must be refused typed, got: {stderr}"
        );
        let out_alpha = erasure_wait_bounded(alpha, std::time::Duration::from_secs(240));
        assert!(out_alpha.status.success());
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree"))
        );

        // ---- Dead-name supersede + zombie incarnation resuming:
        // alpha is suspended mid-confirm; beta (same name) proves the
        // lease dead, supersedes it, and commits; alpha then resumes to
        // a name it no longer owns and is refused typed.
        let root2 = temp.path().join("supersede");
        std::fs::create_dir_all(&root2).unwrap();
        erasure_fault_fixture(&root2);
        let other2 = erasure_divergent_input(&root2, "other");
        let sites2 = erasure_fault_local_sites(&root2);
        erasure_seed_expired_lease(&root2, &sites2, 4);
        let alpha2 = erasure_spawn_child(
            "erasure_writer_incarnation_battery",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "12_000"),
            ],
        );
        assert!(erasure_wait_epoch_manifests(
            &root2,
            5,
            std::time::Duration::from_secs(120)
        ));
        let beta2 = erasure_spawn_child(
            "erasure_writer_incarnation_battery",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "60_000"),
            ],
        );
        let out_alpha2 = erasure_wait_bounded(alpha2, std::time::Duration::from_secs(240));
        let out_beta2 = erasure_wait_bounded(beta2, std::time::Duration::from_secs(240));
        let oks = [out_alpha2.status.success(), out_beta2.status.success()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert_eq!(
            oks, 1,
            "supersede: exactly one winner, zombie={:?} survivor={:?}",
            out_alpha2.status, out_beta2.status
        );
        for out in [&out_alpha2, &out_beta2] {
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    erasure_is_typed_refusal(&stderr),
                    "supersede loser must be refused typed, got: {stderr}"
                );
            }
        }
        let winner = if out_beta2.status.success() {
            &other2
        } else {
            &root2.join("tree")
        };
        let output = root2.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root2), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(winner));

        // ---- Legitimate restart: the crashed writer's name is reused
        // for its own input — it supersedes the dead lease and
        // converges to the same bytes.
        let root3 = temp.path().join("restart");
        std::fs::create_dir_all(&root3).unwrap();
        erasure_fault_fixture(&root3);
        let sites3 = erasure_fault_local_sites(&root3);
        erasure_seed_expired_lease(&root3, &sites3, 4);
        let crashed = erasure_spawn_child(
            "erasure_writer_incarnation_battery",
            &root3,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_FAULT", "post-manifest"),
            ],
        );
        assert_eq!(
            erasure_wait_bounded(crashed, std::time::Duration::from_secs(120))
                .status
                .code(),
            Some(137)
        );
        super::erasure_spread_opts(
            &root3.join("tree"),
            &sites3,
            3,
            2,
            &erasure_fault_opts("w-alpha"),
        )
        .unwrap();
        let output = root3.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root3.join("tree"))
        );
    }

    /// Power-cut recovery battery (N4, simulated): torn writes, lost
    /// renames, and a post-reboot stale listing at every erasure write
    /// boundary. On recovery: gather is the old or new sealed
    /// generation — never a mix; an interrupted writer never gets a
    /// second non-vacuous Ok; prune/takeover stay typed over
    /// unverifiable state.
    #[test]
    fn erasure_powercut_recovery_battery() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();

        // ---- Torn shard on one site: gather digests it as lost and
        // reconstructs from the surviving shards.
        let root = temp.path().to_path_buf();
        erasure_fault_fixture(&root);
        let torn_shard = erasure_spawn_child(
            "erasure_powercut_recovery_battery",
            &root,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_TEAR", "data@s4"),
            ],
        );
        let out = erasure_wait_bounded(torn_shard, std::time::Duration::from_secs(240));
        assert!(
            out.status.success() || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
            "torn-shard spread must succeed or fail typed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let output = root.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root.join("tree")),
            "a torn shard is digest-verified lost and reconstructed"
        );

        // ---- Torn manifest on one site: unparseable on that site,
        // quorum intact → gather still publishes the generation.
        let root2 = temp.path().join("tear-manifest");
        std::fs::create_dir_all(&root2).unwrap();
        erasure_fault_fixture(&root2);
        let torn_manifest = erasure_spawn_child(
            "erasure_powercut_recovery_battery",
            &root2,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_TEAR", "manifest@s3"),
            ],
        );
        let out = erasure_wait_bounded(torn_manifest, std::time::Duration::from_secs(240));
        assert!(
            out.status.success() || erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr))
        );
        let output = root2.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root2), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root2.join("tree"))
        );

        // ---- Lost rename of every a.txt manifest: the writer's own
        // evidence disappears → typed refusal, gather keeps the sealed
        // file intact (never a mix), resume converges.
        let root3 = temp.path().join("lost-manifest");
        std::fs::create_dir_all(&root3).unwrap();
        erasure_fault_fixture(&root3);
        let sites3 = erasure_fault_local_sites(&root3);
        let lost_manifest = erasure_spawn_child(
            "erasure_powercut_recovery_battery",
            &root3,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_LOST", "a.txt.e@s"),
            ],
        );
        let out = erasure_wait_bounded(lost_manifest, std::time::Duration::from_secs(240));
        assert!(
            !out.status.success()
                && erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
            "a writer whose committed manifests vanish must be refused typed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let output = root3.join("g");
        let report =
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output).unwrap();
        assert_eq!(report["files_incomplete"].as_u64().unwrap(), 0);
        let gathered = erasure_tree_map(&output);
        assert!(
            !gathered.contains_key("a.txt"),
            "lost-manifest generation must not publish a.txt"
        );
        assert_eq!(
            gathered["sub/b.bin"],
            std::fs::read(root3.join("tree/sub/b.bin")).unwrap()
        );
        super::erasure_spread_opts(
            &root3.join("tree"),
            &sites3,
            3,
            2,
            &erasure_fault_opts("w-resume"),
        )
        .unwrap();
        let output = root3.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root3), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root3.join("tree"))
        );

        // ---- Kill at post-manifest + parent-side post-reboot damage:
        // the committed manifest comes back torn on one site, and the
        // whole newest generation is lost on another — resume must
        // converge and gather must equal the input exactly.
        for (tag, damage) in [("torn", true), ("lost", false)] {
            let root4 = temp.path().join(format!("reboot-{tag}"));
            std::fs::create_dir_all(&root4).unwrap();
            erasure_fault_fixture(&root4);
            let sites4 = erasure_fault_local_sites(&root4);
            let crashed = erasure_spawn_child(
                "erasure_powercut_recovery_battery",
                &root4,
                &[
                    ("AGENTFS_CHILD_WRITER", "w-alpha"),
                    ("AGENTFS_CHILD_INPUT", "a"),
                    ("AGENTFS_CHILD_TTL_MS", "2_000"),
                    ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                    ("AGENTFS_ERASURE_FAULT", "post-manifest"),
                ],
            );
            assert_eq!(
                erasure_wait_bounded(crashed, std::time::Duration::from_secs(120))
                    .status
                    .code(),
                Some(137)
            );
            // Site reboots mid-commit: s0 returns the newest manifest
            // torn; s1 lost the whole generation's manifests.
            let manifest_dir = root4.join("s0/manifest");
            if let Some(entry) = std::fs::read_dir(&manifest_dir)
                .unwrap()
                .flatten()
                .find(|e| e.file_name().to_string_lossy().starts_with("a.txt.e"))
            {
                if damage {
                    let path = entry.path();
                    let len = std::fs::metadata(&path).unwrap().len();
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .set_len(len / 2)
                        .unwrap();
                } else {
                    std::fs::remove_file(entry.path()).unwrap();
                }
            }
            if !damage {
                for entry in std::fs::read_dir(root4.join("s1/manifest"))
                    .map(|d| d.flatten().collect::<Vec<_>>())
                    .unwrap_or_default()
                {
                    if entry.file_name().to_string_lossy().contains(".e") {
                        std::fs::remove_file(entry.path()).unwrap();
                    }
                }
            }
            super::erasure_spread_opts(
                &root4.join("tree"),
                &sites4,
                3,
                2,
                &erasure_fault_opts("w-resume"),
            )
            .unwrap();
            let output = root4.join("g");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(&root4), &output).unwrap();
            assert_eq!(
                erasure_tree_map(&output),
                erasure_tree_map(&root4.join("tree")),
                "{tag}: resume after post-reboot damage must converge byte-identically"
            );
        }

        // ---- Torn lease object: the writer's own evidence no longer
        // parses → typed refusal; the next writer's scan treats it as
        // absent and converges.
        let root5 = temp.path().join("tear-lease");
        std::fs::create_dir_all(&root5).unwrap();
        erasure_fault_fixture(&root5);
        let sites5 = erasure_fault_local_sites(&root5);
        let torn_lease = erasure_spawn_child(
            "erasure_powercut_recovery_battery",
            &root5,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "10_000"),
                ("AGENTFS_CHILD_WAIT_MS", "10_000"),
                ("AGENTFS_ERASURE_TEAR", "lease-w@s"),
            ],
        );
        let out = erasure_wait_bounded(torn_lease, std::time::Duration::from_secs(240));
        assert!(
            !out.status.success()
                && erasure_is_typed_refusal(&String::from_utf8_lossy(&out.stderr)),
            "a writer whose lease comes back torn must be refused typed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        super::erasure_spread_opts(
            &root5.join("tree"),
            &sites5,
            3,
            2,
            &erasure_fault_opts("w-resume"),
        )
        .unwrap();
        let output = root5.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root5), &output).unwrap();
        assert_eq!(
            erasure_tree_map(&output),
            erasure_tree_map(&root5.join("tree"))
        );

        // ---- Torn manifest on one site over a sealed predecessor:
        // gather still picks the committed winner, prune still removes
        // the shadowed residue (winner replicated on 4 >= 3 sites).
        let root6 = temp.path().join("tear-over-sealed");
        std::fs::create_dir_all(&root6).unwrap();
        erasure_fault_fixture(&root6);
        let other6 = erasure_divergent_input(&root6, "other");
        let sites6 = erasure_fault_local_sites(&root6);
        erasure_seed_expired_lease(&root6, &sites6, 4);
        let alpha6 = erasure_spawn_child(
            "erasure_powercut_recovery_battery",
            &root6,
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
            ],
        );
        assert!(
            erasure_wait_bounded(alpha6, std::time::Duration::from_secs(240))
                .status
                .success()
        );
        let beta6 = erasure_spawn_child(
            "erasure_powercut_recovery_battery",
            &root6,
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_CHILD_WAIT_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide:w-alpha"),
                ("AGENTFS_ERASURE_TEAR", "manifest@s4"),
            ],
        );
        let out_beta6 = erasure_wait_bounded(beta6, std::time::Duration::from_secs(240));
        // The torn manifest is the writer's own evidence: it may come
        // back committed-but-invisible → typed refusal is legal. Either
        // way e5 is committed on 4 sites and wins gather deterministically.
        assert!(
            out_beta6.status.success()
                || erasure_is_typed_refusal(&String::from_utf8_lossy(&out_beta6.stderr)),
            "beta6 must succeed or be refused typed: {}",
            String::from_utf8_lossy(&out_beta6.stderr)
        );
        let output = root6.join("g");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root6), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&other6));
        super::erasure_prune_sites(&sites6, true, 1_500).unwrap();
        let output = root6.join("g2");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(&root6), &output).unwrap();
        assert_eq!(erasure_tree_map(&output), erasure_tree_map(&other6));
    }

    /// Skewed-AHEAD dead writer: a crashed writer whose clock was far
    /// ahead leaves a lease with a far-future deadline. The ratchet rule
    /// bounds the takeover to one freeze window — the frozen deadline
    /// proves death instead of being honored for its full skewed span.
    #[test]
    fn erasure_skewed_ahead_dead_writer_takeover_bounded() {
        let temp = tempfile::tempdir().unwrap();
        let sites = erasure_fault_local_sites(temp.path());
        // A dead writer's lease: deadline 1h in our future, frozen.
        let corpse = super::ErasureLease {
            writer: "w-corpse".to_string(),
            epoch: 4,
            deadline_unix_ms: super::erasure_now_unix_ms() + 3_600_000,
            nonce: 7,
        };
        for site in &sites {
            site.write_object_atomic(
                "w-corpse",
                &super::erasure_lease_rel("w-corpse"),
                &serde_json::to_vec(&corpse).unwrap(),
            )
            .unwrap();
        }
        let input = erasure_fault_fixture(temp.path());
        let opts = super::ErasureSpreadOptions {
            writer: "w-taker".to_string(),
            lease_ttl_ms: 1_500,
            lease_wait_ms: 30_000,
        };
        let started = std::time::Instant::now();
        super::erasure_spread_opts(&input, &sites, 3, 2, &opts)
            .expect("frozen far-future lease must not block takeover");
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(30),
            "takeover must be bounded by the freeze window, not the skewed deadline: {elapsed:?}"
        );
        erasure_fault_assert_converged(temp.path());
    }

    /// Skewed-behind zombie: suspended past takeover, then resumed — its
    /// own lease looks live to its behind-clock but a takeover already
    /// claimed seniority: refused or inert, never Ok on the shadowed
    /// generation.
    #[test]
    fn erasure_skewed_zombie_resume_after_takeover() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        erasure_fault_fixture(temp.path());
        // The takeover spreads *divergent* content — same content would
        // legitimately converge the zombie's generation.
        let divergent = temp.path().join("other");
        std::fs::create_dir_all(divergent.join("sub")).unwrap();
        std::fs::write(divergent.join("a.txt"), b"different".repeat(200)).unwrap();
        std::fs::write(divergent.join("sub/b.bin"), b"other".repeat(500)).unwrap();
        let child = erasure_spawn_child(
            "erasure_skewed_zombie_resume_after_takeover",
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-zombie"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "2_000"),
                ("AGENTFS_ERASURE_FAULT", "confirm-mid-slow"),
                ("AGENTFS_ERASURE_FAULT_SLEEP_MS", "8000"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "-5000"),
            ],
        );
        std::thread::sleep(std::time::Duration::from_millis(4_000));
        let takeover = super::erasure_spread_opts(
            &divergent,
            &erasure_fault_local_sites(temp.path()),
            3,
            2,
            &erasure_fault_opts("w-takeover"),
        );
        let output = child.wait_with_output().unwrap();
        assert!(
            !output.status.success(),
            "skewed zombie must not report success after takeover"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("(Divergent)")
                || stderr.contains("(Fenced)")
                || stderr.contains("(Visibility)")
                || stderr.contains("(ClockSkew)"),
            "skewed zombie must carry a typed refusal, got: {stderr}"
        );
        takeover.expect("takeover spread must converge");
        erasure_fault_assert_converged_to(temp.path(), &divergent);
    }

    /// Three divergent writers under combined scan lies and clock skew:
    /// one normal, one 45s behind, one blinded to recent epochs mid-
    /// protocol. At most one Ok; every loser carries a typed refusal;
    /// gather is byte-identical to the single winner's input.
    #[test]
    fn erasure_three_writer_skew_and_hiding() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_coord_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let input_a = erasure_fault_fixture(temp.path());
        for (name, bytes) in [
            ("other", b"second".repeat(200)),
            ("third", b"third".repeat(200)),
        ] {
            let dir = temp.path().join(name);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("a.txt"), bytes).unwrap();
        }
        let input_b = temp.path().join("other");
        let input_c = temp.path().join("third");
        let sites = erasure_fault_local_sites(temp.path());
        erasure_seed_expired_lease(temp.path(), &sites, 4);
        let name = "erasure_three_writer_skew_and_hiding";
        let a = erasure_spawn_child(
            name,
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-alpha"),
                ("AGENTFS_CHILD_INPUT", "a"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
            ],
        );
        let b = erasure_spawn_child(
            name,
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-beta"),
                ("AGENTFS_CHILD_INPUT", "b"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_ERASURE_CLOCK_SKEW_MS", "-45000"),
            ],
        );
        let c = erasure_spawn_child(
            name,
            temp.path(),
            &[
                ("AGENTFS_CHILD_WRITER", "w-gamma"),
                ("AGENTFS_CHILD_INPUT", "c"),
                ("AGENTFS_CHILD_TTL_MS", "30_000"),
                ("AGENTFS_ERASURE_SCAN_FAULT", "hide-ge-after:20:3@/s4"),
            ],
        );
        let outcomes = [
            a.wait_with_output().unwrap(),
            b.wait_with_output().unwrap(),
            c.wait_with_output().unwrap(),
        ];
        let oks = outcomes.iter().filter(|o| o.status.success()).count();
        assert!(oks <= 1, "at most one divergent writer may report success");
        for outcome in outcomes.iter().filter(|o| !o.status.success()) {
            let stderr = String::from_utf8_lossy(&outcome.stderr);
            assert!(
                stderr.contains("(Divergent)")
                    || stderr.contains("(Fenced)")
                    || stderr.contains("(LeaseContended)")
                    || stderr.contains("(Visibility)")
                    || stderr.contains("(ClockSkew)"),
                "loser must carry a typed refusal, got: {stderr}"
            );
        }
        if oks == 1 {
            let inputs = [&input_a, &input_b, &input_c];
            let winner_input = inputs[outcomes.iter().position(|o| o.status.success()).unwrap()];
            let output = temp.path().join("restored");
            super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
            let mut expected = Vec::new();
            super::collect_tree_files(winner_input, winner_input, &mut expected).unwrap();
            let mut actual = Vec::new();
            super::collect_tree_files(&output, &output, &mut actual).unwrap();
            assert_eq!(
                expected.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
                actual.iter().map(|(rel, _)| rel).collect::<Vec<_>>(),
                "gathered tree must contain exactly the winner's files"
            );
            for (rel, _) in &expected {
                assert_eq!(
                    std::fs::read(winner_input.join(rel)).unwrap(),
                    std::fs::read(output.join(rel)).unwrap(),
                    "{rel} must restore byte-identically"
                );
            }
        }
    }

    /// prune --apply refuses on unverifiable evidence: an expired lease
    /// that ratchets during the freeze window is a live skewed writer,
    /// not dead residue.
    #[test]
    fn erasure_prune_ratcheting_evidence_refuses() {
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-winner")).unwrap();
        // An expired-looking lease whose deadline keeps ratcheting —
        // a live writer whose clock is behind ours.
        let ghost = super::ErasureLease {
            writer: "w-ghost".to_string(),
            epoch: 9,
            deadline_unix_ms: super::erasure_now_unix_ms() - 1_000,
            nonce: 11,
        };
        for site in &sites {
            site.write_object_atomic(
                "w-ghost",
                &super::erasure_lease_rel("w-ghost"),
                &serde_json::to_vec(&ghost).unwrap(),
            )
            .unwrap();
        }
        // Ratchet it mid-freeze: the prune's second observation sees a
        // moved deadline and must refuse.
        let root = temp.path().to_path_buf();
        let ratcheter = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(700));
            for i in 0..5 {
                let site = super::ErasureSite::Local(root.join(format!("s{i}")));
                let renewed = super::ErasureLease {
                    writer: "w-ghost".to_string(),
                    epoch: 9,
                    deadline_unix_ms: super::erasure_now_unix_ms() + 500,
                    nonce: 11,
                };
                let _ = site.write_object_atomic(
                    "w-ghost",
                    &super::erasure_lease_rel("w-ghost"),
                    &serde_json::to_vec(&renewed).unwrap(),
                );
            }
        });
        let err = super::erasure_prune_sites(&sites, true, 1_500).unwrap_err();
        ratcheter.join().unwrap();
        assert!(
            format!("{err:#}").contains("(ClockSkew)") || format!("{err:#}").contains("(Fenced)"),
            "ratcheting evidence must refuse the apply, got: {err:#}"
        );
        // And the dry run reported the unproven state explicitly.
        for site in &sites {
            let _ = site.remove_object(&super::erasure_lease_rel("w-ghost"));
        }
        let dry = super::erasure_prune_sites(&sites, false, 1_500).unwrap();
        assert!(dry["safe_to_prune"].as_bool().unwrap());
    }

    /// Clock skew on coordination deadlines costs liveness, never
    /// safety: a far-future junior intent must not block; a far-future
    /// *senior* divergent intent produces an honest refusal (it is
    /// indistinguishable from a live writer); a past-deadline intent is
    /// ignored either way.
    #[test]
    fn erasure_intent_clock_skew_both_directions() {
        let temp = tempfile::tempdir().unwrap();
        let sites = erasure_fault_local_sites(temp.path());
        let now = super::erasure_now_unix_ms();
        let far = now + 3_600_000;

        erasure_craft_intent_object(
            &sites[0],
            "w-old",
            1,
            far,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        let input = erasure_fault_fixture(temp.path());
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-mine"))
            .expect("junior intent must not block");

        erasure_craft_intent_object(
            &sites[0],
            "w-old2",
            99,
            1,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        let report =
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-mine2"))
                .expect("expired senior intent must not block");
        assert_eq!(report["objects_uploaded"].as_u64().unwrap(), 0);

        // Intents floor the claim epoch, so a senior intent can never
        // face a fresh claim — it only exists under a live racing
        // writer — so drive confirm directly with a crafted lease at a
        // lower epoch: the skewed-future intent is treated as a live
        // writer and refused. Skew costs liveness, never safety.
        let mut lease = super::ErasureLease {
            writer: "w-mine3".to_string(),
            epoch: 5,
            deadline_unix_ms: now + 60_000,
            nonce: 0x5eed,
        };
        let opts = super::ErasureSpreadOptions {
            writer: "w-mine3".to_string(),
            lease_ttl_ms: 2_000,
            lease_wait_ms: 10_000,
        };
        erasure_publish_own_claim(&sites, &lease);
        let mut tracker = super::DeadlineTracker::new(opts.lease_ttl_ms);
        let mut floors = vec![0u64; sites.len()];
        let planned = vec![("a.txt".to_string(), serde_json::json!({"ours": true}))];
        erasure_craft_intent_object(
            &sites[0],
            "w-skewed",
            9,
            far,
            &[("a.txt", serde_json::json!({"different": true}))],
        );
        let err = super::erasure_confirm_commit(
            &sites,
            &opts,
            1,
            &mut lease,
            None,
            &planned,
            &mut tracker,
            &mut floors,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("(Divergent)"), "{err:#}");
    }

    /// erasure-prune: dry-run lists residue; apply refuses while any
    /// live lease/intent exists; permitted cleanup removes shadowed
    /// generations + orphan shards without changing gather output.
    #[test]
    fn erasure_prune_shadowed_generation() {
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-winner")).unwrap();

        let loser = super::ErasureManifest {
            version: 1,
            data: 3,
            parity: 2,
            original_len: 6,
            blake3: blake3::hash(b"losers").to_hex().to_string(),
            shard_len: 6,
            shard_digests: (0..5)
                .map(|i| {
                    blake3::hash(&[b"losers".as_slice(), &[i]].concat())
                        .to_hex()
                        .to_string()
                })
                .collect(),
            path: None,
            writer: None,
            epoch: None,
        };
        sites[0]
            .write_object_atomic(
                "w-loser",
                "manifest/a.txt.json",
                &serde_json::to_vec(&loser).unwrap(),
            )
            .unwrap();
        sites[1]
            .write_object_atomic("w-loser", "data/a.txt/shard-1-deadbeefdeadbee", b"junk")
            .unwrap();

        let live = super::ErasureLease {
            writer: "w-live".to_string(),
            epoch: 9,
            deadline_unix_ms: super::erasure_now_unix_ms() + 60_000,
            nonce: 3,
        };
        sites[0]
            .write_object_atomic(
                "w-live",
                &super::erasure_lease_rel("w-live"),
                &serde_json::to_vec(&live).unwrap(),
            )
            .unwrap();
        let dry = super::erasure_prune_sites(&sites, false, 1_500).unwrap();
        assert!(!dry["safe_to_prune"].as_bool().unwrap());
        assert!(
            !dry["shadowed_manifests"].as_array().unwrap().is_empty(),
            "dry run must list the shadowed generation"
        );
        let err = super::erasure_prune_sites(&sites, true, 1_500).unwrap_err();
        assert!(format!("{err:#}").contains("(Fenced)"), "{err:#}");
        sites[0]
            .remove_object(&super::erasure_lease_rel("w-live"))
            .unwrap();

        let report = super::erasure_prune_sites(&sites, true, 1_500).unwrap();
        assert!(report["safe_to_prune"].as_bool().unwrap());
        assert!(report["objects_removed"].as_u64().unwrap() >= 2);
        assert!(std::fs::read_dir(temp.path().join("s0/manifest"))
            .unwrap()
            .flatten()
            .all(|e| e.file_name().to_string_lossy() != "a.txt.json"));
        let output = temp.path().join("restored");
        super::erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        for relative in ["a.txt", "sub/b.bin"] {
            assert_eq!(
                std::fs::read(input.join(relative)).unwrap(),
                std::fs::read(output.join(relative)).unwrap(),
                "gather must be unchanged after a permitted prune"
            );
        }
    }

    #[test]
    fn erasure_lease_takeover_after_holder_crash() {
        if std::env::var("AGENTFS_FAULT_CHILD").is_ok() {
            erasure_fault_spread_child(false);
        }
        let temp = tempfile::tempdir().unwrap();
        let status = erasure_run_faulted_child(
            "erasure_lease_takeover_after_holder_crash",
            temp.path(),
            "post-manifest",
        );
        assert_eq!(status.code(), Some(137));
        // The child's lease is held but dead — the resume writer takes
        // over at a higher epoch once the TTL expires.
        let lease_file = temp.path().join("s0/lease-w-child.json");
        assert!(lease_file.exists(), "crashed holder must leave its lease");
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        let report =
            super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-taker"))
                .unwrap();
        assert!(report["epoch"].as_u64().unwrap() > 1);
        // Takeover released cleanly: no live lease remains on the sites.
        assert!(!lease_file.exists());
        erasure_fault_assert_converged(temp.path());
    }

    #[test]
    fn erasure_fenced_writer_aborts_on_renewal() {
        let temp = tempfile::tempdir().unwrap();
        let sites = erasure_fault_local_sites(temp.path());
        let opts = erasure_coord_opts("w-old");
        let mut tracker = super::DeadlineTracker::new(opts.lease_ttl_ms);
        let mut floors = vec![0u64; sites.len()];
        let mut lease =
            super::claim_lease_set(&sites, &opts, 1, &mut tracker, &mut floors).unwrap();
        // A higher-epoch live lease appears (takeover while we were
        // paused past our deadline — simulated directly).
        let usurper = super::ErasureLease {
            writer: "w-new".to_string(),
            epoch: lease.epoch + 5,
            deadline_unix_ms: super::erasure_now_unix_ms() + 60_000,
            nonce: 2,
        };
        for site in &sites {
            site.write_object_atomic(
                "w-new",
                &super::erasure_lease_rel("w-new"),
                &serde_json::to_vec(&usurper).unwrap(),
            )
            .unwrap();
        }
        let error = super::renew_lease_set(&sites, &opts, &mut lease, &mut tracker)
            .err()
            .unwrap();
        let site_error = error.downcast_ref::<super::ErasureSiteError>().unwrap();
        assert_eq!(site_error.kind, super::ErasureSiteErrorKind::Fenced);
    }

    #[test]
    fn erasure_lease_expired_and_future_deadlines() {
        let temp = tempfile::tempdir().unwrap();
        let sites = erasure_fault_local_sites(temp.path());
        // Clock skew forward: a lease whose deadline is far in the future
        // (skewed holder) is honored — the contender waits then refuses.
        let skewed = super::ErasureLease {
            writer: "w-skewed".to_string(),
            epoch: 7,
            deadline_unix_ms: super::erasure_now_unix_ms() + 3_600_000,
            nonce: 4,
        };
        for site in &sites {
            site.write_object_atomic(
                "w-skewed",
                &super::erasure_lease_rel("w-skewed"),
                &serde_json::to_vec(&skewed).unwrap(),
            )
            .unwrap();
        }
        let contender = super::ErasureSpreadOptions {
            writer: "w-contender".to_string(),
            lease_ttl_ms: 1_500,
            lease_wait_ms: 600,
        };
        let mut tracker = super::DeadlineTracker::new(contender.lease_ttl_ms);
        let mut floors = vec![0u64; sites.len()];
        let error = super::claim_lease_set(&sites, &contender, 1, &mut tracker, &mut floors)
            .err()
            .unwrap();
        let site_error = error.downcast_ref::<super::ErasureSiteError>().unwrap();
        assert_eq!(site_error.kind, super::ErasureSiteErrorKind::LeaseContended);

        // Clock skew backward: a lease already expired is fair game once
        // the freeze observation proves it dead — a wait window longer
        // than the TTL is needed for that proof.
        let expired = super::ErasureLease {
            writer: "w-skewed".to_string(),
            epoch: 8,
            deadline_unix_ms: 1,
            nonce: 5,
        };
        for site in &sites {
            site.write_object_atomic(
                "w-skewed",
                &super::erasure_lease_rel("w-skewed"),
                &serde_json::to_vec(&expired).unwrap(),
            )
            .unwrap();
        }
        // Expired evidence is dead only after a freeze window of
        // observation — the claim still succeeds, just after proving
        // no ratchet is coming.
        let patient = super::ErasureSpreadOptions {
            lease_wait_ms: 10_000,
            ..contender
        };
        let lease = super::claim_lease_set(&sites, &patient, 1, &mut tracker, &mut floors).unwrap();
        assert!(lease.epoch > 8, "epoch must advance past the stale floor");
    }

    #[test]
    fn erasure_gather_skips_inflight_file_publishes_committed() {
        use super::erasure_gather_sites;
        let temp = tempfile::tempdir().unwrap();
        let input = erasure_fault_fixture(temp.path());
        let sites = erasure_fault_local_sites(temp.path());
        super::erasure_spread_opts(&input, &sites, 3, 2, &erasure_fault_opts("w-setup")).unwrap();
        // Simulate an in-flight second file: shard + manifest committed
        // on only 2 of 5 sites (below data=3 publish threshold).
        for site_dir in (0..2).map(|i| temp.path().join(format!("s{i}"))) {
            std::fs::create_dir_all(site_dir.join("manifest")).unwrap();
            let m = serde_json::json!({
                "version":1,"data":3,"parity":2,"original_len":4,
                "blake3":"ab".repeat(32),"shard_len":2,
                "shard_digests":["aa","bb","cc","dd","ee"],
                "path":"inflight.bin","writer":"w-mid","epoch":9
            });
            std::fs::write(
                site_dir.join("manifest/inflight.bin.e9.json"),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
        }
        let output = temp.path().join("restored");
        let report =
            erasure_gather_sites(&erasure_fault_mapped_sites(temp.path()), &output).unwrap();
        assert_eq!(report["files_incomplete"].as_u64().unwrap(), 1);
        assert!(!output.join("inflight.bin").exists());
        assert_eq!(
            std::fs::read(input.join("a.txt")).unwrap(),
            std::fs::read(output.join("a.txt")).unwrap()
        );
    }
}
