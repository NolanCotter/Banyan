use agentfs::{
    execute_dag, Capability, DagOp, Durability, MergePreference, Provenance, QueryFilter,
    StreamingWrite, Volume, VolumeOpenOptions, WriteFile, WriteOptions,
};
use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use rayon::prelude::*;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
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
    /// Volume statistics.
    Stats {
        volume: PathBuf,
        #[arg(long, default_value = "main")]
        worldline: String,
    },
    /// Verify every chunk against its content hash.
    Verify { volume: PathBuf },
    /// Print a health report (chunk verification, head transaction, slab
    /// and journal inventory, writer-lock state); exits nonzero if any
    /// chunk fails verification.
    Doctor { volume: PathBuf },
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
            let volume = open_volume(&volume, at, &options)?;
            let mut reader = volume.open_reader(&worldline, &path)?;
            write_stream_output(out, &mut reader)?;
        }
        Commands::Mount {
            volume,
            mountpoint,
            worldline,
            read_only,
        } => {
            if read_only || at.is_some() {
                let volume = if let Some(tx) = at {
                    Volume::open_at_with_options(&volume, tx, &options)?
                } else {
                    Volume::open_read_only_with_options(&volume, &options)?
                };
                agentfs::mount_readonly(volume, worldline, &mountpoint)
                    .with_context(|| format!("mounting {}", mountpoint.display()))?;
            } else {
                let volume = Volume::open_with_options(&volume, &options)?;
                agentfs::mount_writable(volume, worldline, &mountpoint)
                    .with_context(|| format!("mounting {}", mountpoint.display()))?;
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
            let volume = open_volume(&volume, at, &options)?;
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
            let volume = open_volume(&volume, at, &options)?;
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
            let volume = open_volume(&volume, at, &options)?;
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
            let volume = open_volume(&volume, at, &options)?;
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
            let volume = open_volume(&volume, at, &options)?;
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
            let volume = open_volume(&volume, at, &options)?;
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
            let volume = open_volume(&volume, at, &options)?;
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
        Commands::Stats { volume, worldline } => {
            let volume = open_volume(&volume, at, &options)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&volume.stats(&worldline)?)?
            );
        }
        Commands::Verify { volume } => {
            let volume = open_volume(&volume, at, &options)?;
            println!("{}", serde_json::to_string_pretty(&volume.verify()?)?);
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
    let volume = open_volume(volume_path, access.at, access.options)?;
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
    use super::read_bounded;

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
}
