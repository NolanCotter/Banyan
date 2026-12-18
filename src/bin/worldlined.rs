//! One owner-only socket per volume. The FUSE projections share one writer.
use anyhow::{bail, ensure, Context, Result};
use banyan::{AgentFuse, BranchLimits, MergePreference, Volume, WriteFile, WriteOptions};
use fuser::{BackgroundSession, MountOption};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "worldlined/import_git.rs"]
mod import_git;
/// Brokered file payloads are hex-encoded inside newline-delimited JSON.
/// One MiB keeps a single request well below the four-MiB metadata frame
/// cap while still amortizing socket round trips for Finder-sized I/O.
const BROKER_MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
const BROKER_MAX_FRAME_BYTES: u64 = 4 * 1024 * 1024;
const POSIX_TYPE_ATTR: &str = "banyan.posix.type";
const POSIX_MODE_ATTR: &str = "banyan.posix.mode";
const MAX_SYMLINK_TARGET_BYTES: usize = 4096;

fn hex_encode(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(data.len() * 2);
    for byte in data {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

fn hex_decode(encoded: &str) -> Result<Vec<u8>> {
    ensure!(encoded.len() % 2 == 0, "hex payload has odd length");
    let mut out = Vec::with_capacity(encoded.len() / 2);
    for pair in encoded.as_bytes().chunks_exact(2) {
        let high = (pair[0] as char).to_digit(16);
        let low = (pair[1] as char).to_digit(16);
        let (Some(high), Some(low)) = (high, low) else {
            bail!("hex payload contains non-hex characters");
        };
        out.push(((high << 4) | low) as u8);
    }
    Ok(out)
}

fn broker_payload(encoded: &str) -> Result<Vec<u8>> {
    ensure!(
        encoded.len() <= BROKER_MAX_PAYLOAD_BYTES * 2,
        "broker payload exceeds {BROKER_MAX_PAYLOAD_BYTES} bytes"
    );
    hex_decode(encoded)
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Status,
    Stop,
    Destroy {
        branch: String,
    },
    Fork {
        source: String,
        target: String,
        #[serde(default)]
        limits: BranchLimits,
    },
    Snapshot {
        source: String,
        target: String,
    },
    Restore {
        source: String,
        target: String,
        #[serde(default)]
        limits: BranchLimits,
    },
    Diff {
        source: String,
        target: String,
    },
    Merge {
        source: String,
        target: String,
    },
    Usage {
        branch: String,
    },
    Mount {
        branch: String,
        path: PathBuf,
        #[serde(default)]
        native_caches: bool,
    },
    Unmount {
        branch: String,
    },
    Worldlines,
    List {
        branch: String,
        prefix: String,
        #[serde(default)]
        offset: usize,
        #[serde(default)]
        limit: Option<usize>,
    },
    Stat {
        branch: String,
        path: String,
    },
    Read {
        branch: String,
        path: String,
        offset: u64,
        len: u64,
    },
    Put {
        branch: String,
        path: String,
        data_hex: String,
    },
    Write {
        branch: String,
        path: String,
        offset: u64,
        data_hex: String,
    },
    Truncate {
        branch: String,
        path: String,
        size: u64,
    },
    Delete {
        branch: String,
        paths: Vec<String>,
    },
    Mkdir {
        branch: String,
        path: String,
    },
    CreateSpecial {
        branch: String,
        path: String,
        #[serde(rename = "type")]
        kind: String,
        rdev: u32,
    },
    Rename {
        branch: String,
        source: String,
        target: String,
    },
    HardLink {
        branch: String,
        source: String,
        target: String,
    },
    Symlink {
        branch: String,
        path: String,
        target: String,
    },
    SetAttr {
        branch: String,
        path: String,
        key: String,
        value: String,
    },
    RemoveAttr {
        branch: String,
        path: String,
        key: String,
    },
}

struct Projection {
    path: PathBuf,
    session: BackgroundSession,
    detached: bool,
    waiting: bool,
}

struct Engine {
    stopping: AtomicBool,
    volume: Arc<Volume>,
    mounts: Mutex<HashMap<String, Projection>>,
    root: PathBuf,
    last_gc_unixtime: AtomicU64,
    last_gc_tx: AtomicU64,
    last_gc_chunk_len: AtomicU64,
}

impl Engine {
    fn maintain(&self) -> Result<()> {
        let expired = self.volume.expired_branches();
        let mut changed = false;
        for branch in expired {
            if branch == "main" || self.retired(&branch)? {
                continue;
            }
            // Never forcibly detach a busy projection. Its writes already
            // fail at journal admission; retirement follows normal unmount.
            if self.handle(Request::Destroy { branch }).is_ok() {
                changed = true;
            }
        }
        if changed {
            let report = self.volume.collect_garbage()?;
            // The branch-retirement collection already did this cycle's
            // memory maintenance work; stamp the state so the interval
            // gate below does not immediately run a second pass.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_secs())
                .unwrap_or(0);
            self.last_gc_unixtime.store(now, Ordering::Release);
            self.last_gc_tx
                .store(self.volume.head_tx(), Ordering::Release);
            self.last_gc_chunk_len
                .store(report.index_len_after as u64, Ordering::Release);
            trim_heap();
        }
        self.maintain_memory()?;
        Ok(())
    }

    /// Periodic memory maintenance. Dead chunk-index entries are pruned
    /// only inside garbage collection, and the glibc allocator never
    /// returns fragmented heap to the kernel without an explicit trim,
    /// so write/delete churn otherwise accumulates in RSS for the whole
    /// daemon lifetime. Graded collection copies only slabs fragmented
    /// past the live-ratio threshold, and with no commits since the last
    /// pass there is no new garbage at all, so both halves of the skip
    /// test keep an idle or mostly-live volume cheap. The trim is what
    /// actually returns the collector's freed bytes: collection drops the
    /// live-set references, the allocator's free lists grow, and
    /// `malloc_trim` releases the freeable pages.
    ///
    /// History retention is explicit: collection runs with the default
    /// `reclaim_history=false`, so every chunk reachable from retained
    /// journal segments and checkpoint manifests is pinned as live —
    /// overwrite/delete churn is reclaimable only once its history is
    /// pruned. `BANYAN_HISTORY_RETENTION_TX` (default 0, disabled) sets
    /// how many head transactions of history to keep: when nonzero and
    /// the watermark lags `head - retention`, maintenance checkpoints as
    /// the head advances, prunes the journal segments covered by the
    /// newest checkpoint at or below `head - retention`, and only then
    /// collects, so superseded versions outside the window become
    /// reclaimable in the same pass. The watermark always lands exactly
    /// on a checkpoint so every transaction it advertises stays
    /// replayable; the effective window is therefore a superset of the
    /// configured one, ratcheting forward as checkpoints become eligible. Pruning intentionally destroys time-travel and
    /// merge-ancestry before the watermark (merges with ancestors at or
    /// after it are unaffected); the disabled default preserves the
    /// retain-everything semantics exactly, at the cost of unbounded
    /// history pinning for churn workloads. Journal pruning also drops
    /// checkpoint manifests strictly below the watermark — keeping only
    /// the newest of them as a time-travel base — so the checkpoint
    /// cadence pruning requires cannot accumulate unbounded manifests,
    /// each of which otherwise pins its namespace snapshot in the
    /// collector's live set.
    fn maintain_memory(&self) -> Result<()> {
        let interval = std::env::var("BANYAN_GC_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(600);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0);
        let last_run = self.last_gc_unixtime.load(Ordering::Acquire);
        if now.saturating_sub(last_run) < interval {
            return Ok(());
        }
        // Stamp the attempt before any early return so a persistently
        // failing or idle volume is revisited one interval later rather
        // than retried every minute.
        self.last_gc_unixtime.store(now, Ordering::Release);
        let head = self.volume.head_tx();
        // Bounded history retention, when enabled, runs before the skip
        // test: a volume that idles after heavy churn shows an unchanged
        // head, yet the first pass after retention is enabled still has
        // a watermark to advance. A prune that removed segments forces
        // the collection below — the newly unpinned chunks are exactly
        // the garbage the unchanged-pair skip cannot see.
        let mut pruned_segments = 0usize;
        let retention = std::env::var("BANYAN_HISTORY_RETENTION_TX")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        if retention > 0 {
            let target = head.saturating_sub(retention);
            // No target > watermark gate: the watermark is durable-first
            // by design, so segments can strand beneath it after a crash
            // or a backfill-pending .journal2 — and when the watermark
            // catches up exactly (watermark == target), gating would skip
            // the backfill and the primitive's same-watermark deletion
            // retry forever on an idle volume. Running every interval
            // costs only a no-op backfill and a journal scan when fully
            // pruned.
            // The watermark must land exactly on a checkpoint
            // manifest: open_at inside the retained window replays
            // from the newest manifest at-or-before the asked
            // transaction plus later journal records, and journal
            // records below the watermark are gone — a watermark
            // between checkpoints strands that replay base and makes
            // an in-window transaction unreconstructible. The prune
            // target is therefore the newest checkpoint at or below
            // head - retention, so the effective window is a superset
            // of the configured one and ratchets forward as new
            // checkpoints become eligible.
            //
            // Checkpointing here seeds that eligibility — but only
            // when the head advanced past the newest manifest, since
            // an unchanged head would just rewrite the same manifest
            // every interval. All failures degrade to skipping the
            // prune for this pass; the next interval retries.
            match self.volume.newest_checkpoint_tx() {
                Ok(newest) => {
                    if newest.is_none_or(|tx| head > tx) {
                        if let Err(error) = self.volume.checkpoint() {
                            eprintln!(
                                "memory maintenance: checkpoint before prune failed: {error}"
                            );
                        }
                    }
                }
                Err(error) => {
                    eprintln!("memory maintenance: checkpoint scan failed: {error}")
                }
            }
            let eligible = match self.volume.newest_checkpoint_at_or_before(target) {
                Ok(eligible) => eligible,
                Err(error) => {
                    eprintln!("memory maintenance: checkpoint scan failed: {error}");
                    None
                }
            };
            if let Some(eligible) = eligible {
                // No eligible > watermark guard: the watermark leads
                // deletion by design (durable-first), so segments can
                // strand underneath it after a crash or a backfill-
                // pending .journal2 — the primitive now finishes such
                // deletion even when the watermark cannot advance,
                // and costs only a journal scan when fully pruned.
                //
                // Covered .journal2 segments only delete once their
                // payloads are backfilled to slabs, so drain the WAL
                // first and deletion can complete in this pass; a
                // backfill failure degrades to a partial prune and
                // the next interval retries.
                if let Err(error) = self.volume.backfill_journal() {
                    eprintln!("memory maintenance: WAL backfill before prune failed: {error}");
                }
                match self.volume.prune_journal_before_report(eligible) {
                    Ok(report) => {
                        pruned_segments = report.journal_segments_removed;
                        if report.changed() {
                            // Invalidate the collection skip stamps, not
                            // just this pass's skip test: pruning journal
                            // segments or below-watermark manifests can
                            // unpin chunks in ways the unchanged-pair skip
                            // cannot see. In particular, manifest cleanup
                            // still happens when a covered .journal2 blocks
                            // segment removal and the segment count is zero.
                            self.last_gc_tx.store(0, Ordering::Release);
                            self.last_gc_chunk_len.store(u64::MAX, Ordering::Release);
                            eprintln!(
                                "memory maintenance: pruned {} journal segments and {} manifests before tx {eligible} (retention {retention})",
                                report.journal_segments_removed,
                                report.manifests_removed,
                            );
                        }
                    }
                    Err(error) => {
                        // A prune can fail after advancing the watermark or
                        // deleting a prefix of its segments/manifests. Treat
                        // that as possible new garbage and force the next
                        // collection rather than trusting a stale skip pair.
                        self.last_gc_tx.store(0, Ordering::Release);
                        self.last_gc_chunk_len.store(u64::MAX, Ordering::Release);
                        eprintln!("memory maintenance: journal prune refused: {error}")
                    }
                }
            }
        }
        let chunk_len = self.volume.chunk_index_len() as u64;
        // The skip needs both stamps to match: a streamed write can
        // append slab chunks and then fail before its commit advances
        // the head, leaving orphaned index entries the head comparison
        // alone would never notice on an otherwise-idle volume. The
        // index length grows on exactly those appends and shrinks only
        // inside collection, so an unchanged pair means no new garbage.
        if head == self.last_gc_tx.load(Ordering::Acquire)
            && chunk_len == self.last_gc_chunk_len.load(Ordering::Acquire)
            && last_run != 0
            && pruned_segments == 0
        {
            return Ok(());
        }
        // The transaction stamp follows the collection: had it been
        // recorded first, a transiently failing pass on a volume that
        // then idles would match the unchanged-head skip forever and
        // never retry. Stamping only on success means the next interval
        // re-runs the collection; the unixtime stamp above already
        // rate-limits the retry cadence.
        let report = match self.volume.collect_garbage() {
            Ok(report) => report,
            Err(error) => {
                // Invalidate the skip stamps: a failed pass scanned
                // nothing, yet the stamps can still hold a coincidentally
                // matching pair from an earlier success (for example
                // branch-retirement GC). Left intact on an idle volume,
                // the unchanged-pair skip would match forever and never
                // retry — stranding chunks a prune in this very pass may
                // just have unpinned.
                self.last_gc_tx.store(0, Ordering::Release);
                self.last_gc_chunk_len.store(u64::MAX, Ordering::Release);
                return Err(error.into());
            }
        };
        self.last_gc_tx.store(head, Ordering::Release);
        // The length stamp must describe exactly the state this pass
        // scanned: anything appended after the collector released its
        // write guard — including orphan chunks from writes that go on
        // to fail before committing — must count as uncollected work,
        // or the unchanged-pair skip could match forever while orphans
        // linger. The report measures inside the collection epoch.
        self.last_gc_chunk_len
            .store(report.index_len_after as u64, Ordering::Release);
        trim_heap();
        // The maintenance loop is otherwise silent: without this line the
        // only evidence of collection is RSS shape in an external observer.
        eprintln!(
            "memory maintenance: collected {} dead chunks ({} bytes), copied {} ({} bytes), deferred {}, slabs {}->{}",
            report.dead_chunks,
            report.dead_bytes,
            report.copied_chunks,
            report.copied_bytes,
            report.deferred_chunks,
            report.slabs_before,
            report.slabs_after,
        );
        Ok(())
    }

    fn retired(&self, name: &str) -> Result<bool> {
        ensure!(
            !name.contains('/') && name != "." && name != "..",
            "invalid name"
        );
        Ok(self.root.join("retired").join(name).try_exists()?)
    }

    fn usable_branch(&self, branch: &str, write: bool) -> Result<()> {
        ensure!(
            !branch.is_empty()
                && branch
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c) || c == b'@'),
            "invalid branch"
        );
        ensure!(!self.retired(branch)?, "workspace retired");
        ensure!(
            !self.volume.expired_branches().iter().any(|b| b == branch),
            "workspace expired"
        );
        if write {
            ensure!(!branch.starts_with('@'), "immutable snapshot");
        }
        Ok(())
    }

    fn configure(&self, branch: &str, limits: &BranchLimits) -> Result<()> {
        ensure!(
            !branch.is_empty()
                && branch
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c)),
            "invalid branch"
        );
        let dir = self.root.join("policies");
        // Startup interprets an absent policy as unrestricted. A failed
        // earlier claim can leave a policy, which must still be replaced.
        if *limits == BranchLimits::default() && !dir.join(format!("{branch}.json")).try_exists()? {
            return Ok(());
        }
        fs::create_dir_all(&dir)?;
        let tmp = dir.join("pending");
        let mut file = fs::File::create(&tmp)?;
        serde_json::to_writer(&mut file, limits)?;
        file.sync_all()?;
        fs::rename(tmp, dir.join(format!("{branch}.json")))?;
        fs::File::open(dir)?.sync_all()?;
        fs::File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    fn handle(&self, request: Request) -> Result<Value> {
        let v = &self.volume;
        // The mount registry only serializes lifecycle operations. Ordinary
        // file operations run on separate FUSE threads against the same Arc.
        let mut mounts = self
            .mounts
            .lock()
            .map_err(|_| anyhow::anyhow!("mount registry unavailable"))?;
        mounts.retain(|_, mount| mount.waiting || !mount.session.guard.is_finished());
        ensure!(!self.stopping.load(Ordering::Acquire), "daemon stopping");
        let retiring = matches!(&request, Request::Destroy { .. });
        let idle = |name: &str| -> Result<()> {
            ensure!(!self.retired(name)?, "workspace retired");
            ensure!(!mounts.contains_key(name), "unmount {name} first");
            if !retiring {
                ensure!(
                    !v.expired_branches().iter().any(|b| b == name),
                    "workspace expired"
                );
            }
            Ok(())
        };
        match request {
            Request::Stop => {
                ensure!(mounts.is_empty(), "unmount all branches before stopping");
                let tx = v.checkpoint()?;
                self.stopping.store(true, Ordering::Release);
                Ok(json!({"stopped":true,"checkpoint":tx}))
            }
            Request::Destroy { branch } => {
                idle(&branch)?;
                ensure!(
                    branch != "main"
                        && !branch.starts_with('@')
                        && v.worldlines().contains(&branch),
                    "expected disposable branch"
                );
                let dir = self.root.join("retired");
                fs::create_dir_all(&dir)?;
                fs::File::create_new(dir.join(&branch))?.sync_all()?;
                fs::File::open(dir)?.sync_all()?;
                fs::File::open(&self.root)?.sync_all()?;
                Ok(json!({"retired":branch,"history_retained":true}))
            }
            Request::Status => Ok(json!({
                "pid":std::process::id(), "branches":v.worldlines().into_iter().filter(|name| matches!(self.retired(name),Ok(false))).collect::<Vec<_>>(),
                "detached": mounts.iter().filter(|(_,m)| m.detached).map(|(k,_)|k).collect::<Vec<_>>(),
                "mounts":mounts.iter().map(|(k,m)|(k,&m.path)).collect::<HashMap<_,_>>()
            })),
            Request::Snapshot { source, target } => {
                idle(&source)?;
                ensure!(!source.starts_with('@'), "expected live branch");
                Ok(json!({"tx":v.fork(&source, &format!("@{target}"))?}))
            }
            Request::Restore {
                source,
                target,
                limits,
            } => {
                ensure!(!target.starts_with('@'), "reserved snapshot name");
                ensure!(!v.worldlines().contains(&target), "branch already exists");
                let limits = limits.validated()?;
                self.configure(&target, &limits)?;
                let tx = v.fork(&format!("@{source}"), &target)?;
                v.set_branch_limits(&target, limits)?;
                Ok(json!({"tx":tx}))
            }
            Request::Fork {
                source,
                target,
                limits,
            } => {
                idle(&source)?;
                ensure!(
                    !source.starts_with('@') && !target.starts_with('@'),
                    "use restore for snapshots"
                );
                ensure!(!v.worldlines().contains(&target), "branch already exists");
                let limits = limits.validated()?;
                self.configure(&target, &limits)?;
                let tx = v.fork(&source, &target)?;
                v.set_branch_limits(&target, limits)?;
                Ok(json!({"tx":tx}))
            }
            Request::Diff { source, target } => {
                idle(&source)?;
                idle(&target)?;
                drop(mounts);
                Ok(serde_json::to_value(v.diff(&source, &target)?)?)
            }
            Request::Merge { source, target } => {
                ensure!(
                    !source.starts_with('@') && !target.starts_with('@'),
                    "immutable snapshot"
                );
                idle(&source)?;
                idle(&target)?;
                let report = v.merge(&source, &target, MergePreference::Strict)?;
                ensure!(
                    report.conflicts.is_empty(),
                    "merge conflicts: {:?}",
                    report.conflicts
                );
                Ok(serde_json::to_value(report)?)
            }
            Request::Usage { branch } => {
                ensure!(!self.retired(&branch)?, "workspace retired");
                drop(mounts);
                Ok(serde_json::to_value(v.stats(&branch)?)?)
            }
            Request::Worldlines => {
                drop(mounts);
                Ok(json!(v
                    .worldlines()
                    .into_iter()
                    .filter(|name| matches!(self.retired(name), Ok(false)))
                    .collect::<Vec<_>>()))
            }
            Request::List {
                branch,
                prefix,
                offset,
                limit,
            } => {
                self.usable_branch(&branch, false)?;
                drop(mounts);
                let entries = v.list(&branch, &prefix)?;
                let start = offset.min(entries.len());
                let end = limit
                    .map(|limit| start.saturating_add(limit).min(entries.len()))
                    .unwrap_or(entries.len());
                Ok(serde_json::to_value(&entries[start..end])?)
            }
            Request::Stat { branch, path } => {
                self.usable_branch(&branch, false)?;
                drop(mounts);
                Ok(serde_json::to_value(v.stat(&branch, &path)?)?)
            }
            Request::Read {
                branch,
                path,
                offset,
                len,
            } => {
                self.usable_branch(&branch, false)?;
                ensure!(
                    len <= BROKER_MAX_PAYLOAD_BYTES as u64,
                    "read length exceeds {BROKER_MAX_PAYLOAD_BYTES} bytes"
                );
                drop(mounts);
                let data = v.read_range(&branch, &path, offset, len)?;
                Ok(json!({"data":hex_encode(&data)}))
            }
            Request::Put {
                branch,
                path,
                data_hex,
            } => {
                self.usable_branch(&branch, true)?;
                let data = broker_payload(&data_hex)?;
                drop(mounts);
                Ok(json!({"tx":v.put(&branch, &path, data)?}))
            }
            Request::Write {
                branch,
                path,
                offset,
                data_hex,
            } => {
                self.usable_branch(&branch, true)?;
                let data = broker_payload(&data_hex)?;
                drop(mounts);
                Ok(json!({"tx":v.write_range(&branch, &path, offset, &data)?}))
            }
            Request::Truncate { branch, path, size } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                Ok(json!({"tx":v.truncate_file_with_options(
                    &branch,
                    &path,
                    size,
                    WriteOptions::default(),
                )?}))
            }
            Request::Delete { branch, paths } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                Ok(json!({"tx":v.delete_batch(&branch, &paths)?}))
            }
            Request::Mkdir { branch, path } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                let mut write = WriteFile::new(path, Vec::new());
                write.attrs.insert(POSIX_TYPE_ATTR.into(), "dir".into());
                write.attrs.insert(POSIX_MODE_ATTR.into(), "755".into());
                Ok(json!({"tx":v.create_entry(&branch, write)?}))
            }
            Request::CreateSpecial {
                branch,
                path,
                kind,
                rdev,
            } => {
                self.usable_branch(&branch, true)?;
                ensure!(
                    matches!(kind.as_str(), "fifo" | "socket" | "block" | "char"),
                    "special file type must be fifo, socket, block, or char"
                );
                drop(mounts);
                let mut write = WriteFile::new(path, Vec::new());
                write.attrs.insert(POSIX_TYPE_ATTR.into(), kind);
                write.attrs.insert(POSIX_MODE_ATTR.into(), "644".into());
                write
                    .attrs
                    .insert("banyan.posix.rdev".into(), rdev.to_string());
                Ok(json!({"tx":v.create_entry(&branch, write)?}))
            }
            Request::Rename {
                branch,
                source,
                target,
            } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                Ok(json!({"tx":v.rename_prefix(&branch, &source, &target)?}))
            }
            Request::HardLink {
                branch,
                source,
                target,
            } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                ensure!(
                    v.list(&branch, &target)?.is_empty(),
                    "hard link target already exists"
                );
                Ok(json!({"tx":v.hard_link(&branch, &source, &target)?}))
            }
            Request::Symlink {
                branch,
                path,
                target,
            } => {
                self.usable_branch(&branch, true)?;
                ensure!(!target.is_empty(), "symlink target cannot be empty");
                ensure!(
                    target.len() <= MAX_SYMLINK_TARGET_BYTES,
                    "symlink target exceeds {MAX_SYMLINK_TARGET_BYTES} bytes"
                );
                ensure!(!target.contains('\0'), "symlink target cannot contain NUL");
                drop(mounts);
                ensure!(
                    v.list(&branch, &path)?.is_empty(),
                    "symlink path already exists"
                );
                let mut write = WriteFile::new(path, target.into_bytes());
                write.attrs.insert(POSIX_TYPE_ATTR.into(), "symlink".into());
                write.attrs.insert(POSIX_MODE_ATTR.into(), "777".into());
                Ok(json!({"tx":v.put_batch(&branch, vec![write])?}))
            }
            Request::SetAttr {
                branch,
                path,
                key,
                value,
            } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                Ok(json!({"tx":v.update_file_attrs(
                    &branch,
                    &path,
                    BTreeMap::from([(key, Some(value))]),
                )?}))
            }
            Request::RemoveAttr { branch, path, key } => {
                self.usable_branch(&branch, true)?;
                drop(mounts);
                Ok(json!({"tx":v.update_file_attrs(
                    &branch,
                    &path,
                    BTreeMap::from([(key, None)]),
                )?}))
            }
            Request::Mount {
                branch,
                path,
                native_caches,
            } => {
                ensure!(
                    !branch.starts_with('@'),
                    "restore snapshot into a fresh branch first"
                );
                idle(&branch)?;
                ensure!(path.is_absolute(), "absolute mount path required");
                let path = path.canonicalize()?;
                ensure!(
                    !path.starts_with(&self.root) && !self.root.starts_with(&path),
                    "overlapping volume"
                );
                for mount in mounts.values() {
                    let other = &mount.path;
                    ensure!(
                        !path.starts_with(other) && !other.starts_with(&path),
                        "overlapping mounts"
                    );
                }
                ensure!(
                    fs::read_dir(&path)?.next().is_none(),
                    "mount directory not empty"
                );
                let native_caches = native_caches && v.allows_native_caches(&branch);
                let projection = if native_caches {
                    AgentFuse::writable_snapshot_with_native_caches(
                        v.clone(),
                        &branch,
                        self.root.join("native-caches"),
                    )?
                } else {
                    AgentFuse::writable_snapshot(v.clone(), &branch)?
                };
                let session = fuser::spawn_mount2(
                    projection,
                    &path,
                    &[
                        MountOption::DefaultPermissions,
                        MountOption::FSName("banyan".into()),
                        // AutoUnmount implicitly requests allow_other in
                        // fuser. Keep projections private on stock Linux.
                    ],
                )?;
                mounts.insert(
                    branch,
                    Projection {
                        path: path.clone(),
                        session,
                        detached: false,
                        waiting: false,
                    },
                );
                Ok(json!({"mount":path,"native_caches":native_caches}))
            }
            Request::Unmount { branch } => {
                let mount = mounts.get_mut(&branch).context("not mounted")?;
                if !mount.detached {
                    let status = std::process::Command::new("fusermount3")
                        .arg("-u")
                        .arg(&mount.path)
                        .status()?;
                    ensure!(status.success(), "unmount failed; close open handles");
                    mount.detached = true;
                }
                // Keep this exact session reserved until its waiter joins it.
                // Other branches must remain usable when another namespace
                // retains a mount after it disappears from our own namespace.
                ensure!(!mount.waiting, "unmount already in progress");
                mount.waiting = true;
                let deadline = std::time::Instant::now() + Duration::from_secs(3);
                loop {
                    let mount = mounts.get_mut(&branch).context("lost mount reservation")?;
                    if mount.session.guard.is_finished() {
                        break;
                    }
                    if std::time::Instant::now() >= deadline {
                        mount.waiting = false;
                        bail!("detached {branch} locally but FUSE is still active; check for slow I/O or other mount namespaces");
                    }
                    drop(mounts);
                    std::thread::sleep(Duration::from_millis(2));
                    mounts = self
                        .mounts
                        .lock()
                        .map_err(|_| anyhow::anyhow!("mount registry unavailable"))?;
                }
                mounts
                    .remove(&branch)
                    .unwrap()
                    .session
                    .guard
                    .join()
                    .map_err(|_| anyhow::anyhow!("mount thread failed"))??;
                Ok(json!({"unmounted":branch}))
            }
        }
    }

    fn serve(&self, listener: &UnixListener, mut stream: UnixStream) -> Result<()> {
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(30)))?;
        let mut line = Vec::new();
        BufReader::new(&stream)
            .take(BROKER_MAX_FRAME_BYTES)
            .read_until(b'\n', &mut line)?;
        let result = if line.last() == Some(&b'\n') {
            serde_json::from_slice(&line)
                .map_err(anyhow::Error::from)
                .and_then(|r| {
                    let stop = matches!(&r, Request::Stop);
                    let value = self.handle(r)?;
                    if stop {
                        // Wake every worker blocked in accept, even if the
                        // client drops the reply. The listener remains owned.
                        if unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) } != 0 {
                            self.stopping.store(false, Ordering::Release);
                            return Err(std::io::Error::last_os_error().into());
                        }
                    }
                    Ok(value)
                })
        } else {
            Err(anyhow::anyhow!(
                "expected one newline-terminated request under the broker frame cap"
            ))
        };
        let reply = match result {
            Ok(value) => json!({"result":value}),
            Err(err) => json!({"error":format!("{err:#}")}),
        };
        serde_json::to_writer(&stream, &reply)?;
        stream.write_all(b"\n")?;
        Ok(())
    }
}

/// Return freeable heap pages to the kernel. glibc-only; other
/// allocators either reclaim eagerly or expose no such hook, and the
/// collection above still bounds their live set.
#[cfg(target_env = "gnu")]
fn trim_heap() {
    unsafe { libc::malloc_trim(0) };
}

#[cfg(not(target_env = "gnu"))]
fn trim_heap() {}

fn main() -> Result<()> {
    // Opt-in offline operation: `worldlined import-git DRIVE REPO COMMIT`.
    // Plain `worldlined PRIVATE_DIRECTORY` daemon startup is unchanged.
    {
        let mut args = std::env::args_os();
        let _ = args.next();
        if args
            .next()
            .is_some_and(|arg| arg.to_str() == Some("import-git"))
        {
            return import_git::run(args.collect());
        }
    }
    let root = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .context("usage: worldlined PRIVATE_DIRECTORY")?,
    )
    .canonicalize()?;
    let meta = root.metadata()?;
    ensure!(
        meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "expected owner-only directory"
    );
    // Acquire the engine's exclusive writer lock before reclaiming a stale
    // endpoint. A second startup must never unlink a live daemon's socket.
    let volume = Arc::new(Volume::open(root.join("volume"))?);
    for branch in volume.worldlines() {
        let path = root.join("policies").join(format!("{branch}.json"));
        if path.try_exists()? {
            volume.set_branch_limits(&branch, serde_json::from_reader(fs::File::open(path)?)?)?;
        }
    }
    let socket = root.join("engine.sock");
    if let Ok(meta) = socket.symlink_metadata() {
        if !meta.file_type().is_socket() || UnixStream::connect(&socket).is_ok() {
            bail!("socket path in use");
        }
        fs::remove_file(&socket)?;
    }
    let listener = UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))?;
    let engine = Engine {
        stopping: AtomicBool::new(false),
        volume,
        mounts: Mutex::default(),
        root,
        last_gc_unixtime: AtomicU64::new(0),
        last_gc_tx: AtomicU64::new(0),
        last_gc_chunk_len: AtomicU64::new(0),
    };
    std::thread::scope(|scope| {
        let maintenance = scope.spawn(|| {
            while !engine.stopping.load(Ordering::Acquire) {
                if let Err(err) = engine.maintain() {
                    eprintln!("workspace maintenance: {err:#}");
                }
                std::thread::park_timeout(Duration::from_secs(60));
            }
        });
        for _ in 0..8 {
            let wake = maintenance.thread().clone();
            let (engine, listener) = (&engine, &listener);
            scope.spawn(move || {
                while !engine.stopping.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if let Err(err) = engine.serve(listener, stream) {
                                eprintln!("{err:#}");
                            }
                        }
                        Err(_) if engine.stopping.load(Ordering::Acquire) => break,
                        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(err) => {
                            eprintln!("accept: {err}");
                            std::thread::sleep(Duration::from_millis(100));
                        }
                    }
                }
                wake.unpark();
            });
        }
    });
    fs::remove_file(socket)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_skips_new_file_but_replaces_stale_limits() {
        let temp = tempfile::tempdir().unwrap();
        let engine = Engine {
            stopping: AtomicBool::new(false),
            volume: Arc::new(Volume::create(temp.path().join("volume")).unwrap()),
            mounts: Mutex::default(),
            root: temp.path().to_owned(),
            last_gc_unixtime: AtomicU64::new(0),
            last_gc_tx: AtomicU64::new(0),
            last_gc_chunk_len: AtomicU64::new(0),
        };
        engine.configure("fresh", &BranchLimits::default()).unwrap();
        assert!(!temp.path().join("policies").exists());
        let restricted = BranchLimits {
            files: Some(1),
            ..Default::default()
        };
        engine.configure("fresh", &restricted).unwrap();
        let path = temp.path().join("policies/fresh.json");
        assert!(path.exists());
        engine.configure("fresh", &BranchLimits::default()).unwrap();
        let saved: BranchLimits = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert!(saved == BranchLimits::default());
    }

    #[test]
    fn maintenance_retires_only_expired_branches_and_preserves_recovery_points() {
        let temp = tempfile::tempdir().unwrap();
        let engine = Engine {
            stopping: AtomicBool::new(false),
            volume: Arc::new(Volume::create(temp.path().join("volume")).unwrap()),
            mounts: Mutex::default(),
            root: temp.path().to_owned(),
            last_gc_unixtime: AtomicU64::new(0),
            last_gc_tx: AtomicU64::new(0),
            last_gc_chunk_len: AtomicU64::new(0),
        };
        engine.volume.put("main", "a", vec![42]).unwrap();
        engine
            .handle(Request::Snapshot {
                source: "main".into(),
                target: "saved".into(),
            })
            .unwrap();
        engine
            .handle(Request::Fork {
                source: "main".into(),
                target: "expired".into(),
                limits: BranchLimits {
                    expires_at: Some(1),
                    ..Default::default()
                },
            })
            .unwrap();
        assert!(engine
            .handle(Request::Merge {
                source: "expired".into(),
                target: "main".into(),
            })
            .is_err());
        engine.maintain().unwrap();
        engine.maintain().unwrap();
        assert!(engine.retired("expired").unwrap());
        assert!(!engine.retired("main").unwrap());
        assert_eq!(engine.volume.get("@saved", "a").unwrap(), vec![42]);
        assert!(engine
            .handle(Request::Destroy {
                branch: "main".into()
            })
            .is_err());
    }

    #[test]
    fn broker_file_operations_round_trip_metadata_and_binary_payloads() {
        let temp = tempfile::tempdir().unwrap();
        let engine = Engine {
            stopping: AtomicBool::new(false),
            volume: Arc::new(Volume::create(temp.path().join("volume")).unwrap()),
            mounts: Mutex::default(),
            root: temp.path().to_owned(),
            last_gc_unixtime: AtomicU64::new(0),
            last_gc_tx: AtomicU64::new(0),
            last_gc_chunk_len: AtomicU64::new(0),
        };
        let payload: Vec<u8> = (0..=255).collect();
        engine
            .handle(Request::Put {
                branch: "main".into(),
                path: "dir/file".into(),
                data_hex: hex_encode(&payload),
            })
            .unwrap();
        for index in 0..3 {
            engine
                .handle(Request::Put {
                    branch: "main".into(),
                    path: format!("bulk/{index}"),
                    data_hex: hex_encode(&[index as u8]),
                })
                .unwrap();
        }
        let page = engine
            .handle(Request::List {
                branch: "main".into(),
                prefix: "bulk".into(),
                offset: 1,
                limit: Some(1),
            })
            .unwrap();
        assert_eq!(page[0]["path"].as_str().unwrap(), "bulk/1");
        engine
            .handle(Request::Mkdir {
                branch: "main".into(),
                path: "empty".into(),
            })
            .unwrap();
        engine
            .handle(Request::Symlink {
                branch: "main".into(),
                path: "dir/link".into(),
                target: "file".into(),
            })
            .unwrap();
        engine
            .handle(Request::HardLink {
                branch: "main".into(),
                source: "dir/file".into(),
                target: "dir/copy".into(),
            })
            .unwrap();
        engine
            .handle(Request::SetAttr {
                branch: "main".into(),
                path: "dir/file".into(),
                key: "banyan.xattr.user.note".into(),
                value: hex_encode(&[0, 175, 255]),
            })
            .unwrap();
        engine
            .handle(Request::CreateSpecial {
                branch: "main".into(),
                path: "dev/fifo0".into(),
                kind: "fifo".into(),
                rdev: 0,
            })
            .unwrap();
        engine
            .handle(Request::CreateSpecial {
                branch: "main".into(),
                path: "dev/sda".into(),
                kind: "block".into(),
                rdev: 259,
            })
            .unwrap();
        let stat = engine
            .handle(Request::Stat {
                branch: "main".into(),
                path: "dir/file".into(),
            })
            .unwrap();
        assert_eq!(
            stat["attrs"]["banyan.xattr.user.note"].as_str().unwrap(),
            "00afff"
        );
        let fifo = engine
            .handle(Request::Stat {
                branch: "main".into(),
                path: "dev/fifo0".into(),
            })
            .unwrap();
        assert_eq!(fifo["attrs"]["banyan.posix.type"].as_str(), Some("fifo"));
        assert_eq!(fifo["attrs"]["banyan.posix.rdev"].as_str(), Some("0"));
        let block = engine
            .handle(Request::Stat {
                branch: "main".into(),
                path: "dev/sda".into(),
            })
            .unwrap();
        assert_eq!(block["attrs"]["banyan.posix.type"].as_str(), Some("block"));
        assert_eq!(block["attrs"]["banyan.posix.rdev"].as_str(), Some("259"));
        let read = engine
            .handle(Request::Read {
                branch: "main".into(),
                path: "dir/file".into(),
                offset: 0,
                len: payload.len() as u64,
            })
            .unwrap();
        assert_eq!(hex_decode(read["data"].as_str().unwrap()).unwrap(), payload);
        engine
            .handle(Request::Truncate {
                branch: "main".into(),
                path: "dir/file".into(),
                size: 4,
            })
            .unwrap();
        engine
            .handle(Request::Truncate {
                branch: "main".into(),
                path: "dir/file".into(),
                size: 6,
            })
            .unwrap();
        let truncated = engine
            .handle(Request::Read {
                branch: "main".into(),
                path: "dir/file".into(),
                offset: 0,
                len: 6,
            })
            .unwrap();
        assert_eq!(
            hex_decode(truncated["data"].as_str().unwrap()).unwrap(),
            vec![0, 1, 2, 3, 0, 0]
        );
        engine
            .handle(Request::Rename {
                branch: "main".into(),
                source: "dir".into(),
                target: "renamed".into(),
            })
            .unwrap();
        assert!(engine
            .handle(Request::Stat {
                branch: "main".into(),
                path: "renamed/file".into(),
            })
            .is_ok());
        engine
            .handle(Request::RemoveAttr {
                branch: "main".into(),
                path: "renamed/file".into(),
                key: "banyan.xattr.user.note".into(),
            })
            .unwrap();
        engine
            .handle(Request::Delete {
                branch: "main".into(),
                paths: vec!["renamed/file".into()],
            })
            .unwrap();
        assert!(engine
            .handle(Request::Stat {
                branch: "main".into(),
                path: "renamed/file".into(),
            })
            .is_err());
    }

    #[test]
    fn hex_codec_rejects_invalid_input() {
        assert_eq!(
            hex_decode(&hex_encode(&[0, 1, 175, 255])).unwrap(),
            vec![0, 1, 175, 255]
        );
        assert!(hex_decode("abc").is_err());
        assert!(hex_decode("zz").is_err());
    }
}
