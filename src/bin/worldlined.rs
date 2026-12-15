//! One owner-only socket per volume. The FUSE projections share one writer.
use agentfs::{AgentFuse, BranchLimits, MergePreference, Volume};
use anyhow::{bail, ensure, Context, Result};
use fuser::{BackgroundSession, MountOption};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
            self.volume.collect_garbage()?;
        }
        Ok(())
    }

    fn retired(&self, name: &str) -> Result<bool> {
        ensure!(
            !name.contains('/') && name != "." && name != "..",
            "invalid name"
        );
        Ok(self.root.join("retired").join(name).try_exists()?)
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
                        MountOption::FSName("agentfs".into()),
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
            .take(65536)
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
                "expected one newline-terminated request under 64 KiB"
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

fn main() -> Result<()> {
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
}
