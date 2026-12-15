//! Opt-in native disposable caches on writable AgentFuse mounts.
//!
//! The mount process is this test binary re-executed as a helper child
//! (its `cache_mount_helper_child` test mounts and blocks), because the
//! opt-in constructor lives on `AgentFuse` and the `afs` CLI has no
//! cache flag yet. The `off` helper mode mounts through the pre-existing
//! `mount_writable` path for comparison.

use agentfs::{AgentFuse, Volume};
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const HELPER_ENV: &str = "AGENTFS_CACHE_MOUNT_HELPER";
const VOLUME_ENV: &str = "AGENTFS_CACHE_MOUNT_VOLUME";
const MOUNTPOINT_ENV: &str = "AGENTFS_CACHE_MOUNT_POINT";
const WORLDLINE_ENV: &str = "AGENTFS_CACHE_MOUNT_WORLDLINE";
const CACHE_ROOT_ENV: &str = "AGENTFS_CACHE_MOUNT_CACHE_ROOT";

/// Helper-child entry point. Inert in a normal test run; when the
/// parent test re-executes this binary with the helper env set, it
/// mounts (blocking) and exits when unmounted.
#[test]
fn cache_mount_helper_child() {
    let Ok(mode) = env::var(HELPER_ENV) else {
        return;
    };
    let volume_path = PathBuf::from(env::var(VOLUME_ENV).expect("helper volume env"));
    let mountpoint = PathBuf::from(env::var(MOUNTPOINT_ENV).expect("helper mountpoint env"));
    let worldline = env::var(WORLDLINE_ENV).unwrap_or_else(|_| "main".to_string());
    let volume = Arc::new(Volume::open(&volume_path).expect("helper volume open"));
    if mode == "on" {
        let cache_root = PathBuf::from(env::var(CACHE_ROOT_ENV).expect("helper cache env"));
        AgentFuse::mount_writable_with_native_caches(volume, worldline, &mountpoint, cache_root)
            .expect("helper mount");
    } else {
        agentfs::mount_writable(volume, worldline, &mountpoint).expect("helper mount");
    }
    std::process::exit(0);
}

fn fuse_available() -> bool {
    Path::new("/dev/fuse").exists()
        && Command::new("fusermount")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
}

struct MountGuard {
    child: Child,
    mountpoint: PathBuf,
    stopped: bool,
}

impl MountGuard {
    fn stop(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        let _ = Command::new("fusermount")
            .arg("-u")
            .arg(&self.mountpoint)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                _ => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    return;
                }
            }
        }
    }

    fn unmount(mut self) {
        self.stop();
    }
}

impl Drop for MountGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_mount(
    volume: &Path,
    mountpoint: &Path,
    worldline: &str,
    cache_root: Option<&Path>,
) -> MountGuard {
    let exe = env::current_exe().expect("test binary path");
    let mut command = Command::new(exe);
    command
        .args(["--exact", "cache_mount_helper_child", "--nocapture"])
        .env(HELPER_ENV, if cache_root.is_some() { "on" } else { "off" })
        .env(VOLUME_ENV, volume)
        .env(MOUNTPOINT_ENV, mountpoint)
        .env(WORLDLINE_ENV, worldline)
        .stdin(Stdio::null());
    if let Some(cache_root) = cache_root {
        command.env(CACHE_ROOT_ENV, cache_root);
    }
    let mut child = command.spawn().expect("spawn cache mount helper");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let mounts = fs::read_to_string("/proc/mounts").unwrap_or_default();
        if mounts.lines().any(|line| {
            let mut parts = line.split_whitespace();
            parts.next() == Some("agentfs")
                && parts.next() == Some(mountpoint.to_str().unwrap_or(""))
                && parts.next().is_some_and(|kind| kind.starts_with("fuse"))
        }) {
            return MountGuard {
                child,
                mountpoint: mountpoint.to_path_buf(),
                stopped: false,
            };
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("cache mount helper exited early with {status}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("cache mount helper did not establish the mount in time");
}

fn init_volume() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    Volume::create(&root).unwrap();
    (temp, root)
}

fn cache_component_paths(volume: &Volume, worldline: &str) -> Vec<String> {
    volume
        .list(worldline, "/")
        .unwrap()
        .into_iter()
        .map(|file| file.path)
        .filter(|path| {
            path.split('/')
                .any(|part| matches!(part, "target" | "node_modules" | ".venv"))
        })
        .collect()
}

fn is_not_found(path: &Path) -> bool {
    fs::metadata(path).is_err()
}

#[test]
fn writable_native_cache_mount_keeps_caches_out_of_the_volume() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (temp, volume_path) = init_volume();
    {
        let volume = Volume::open(&volume_path).unwrap();
        volume
            .put("main", "src/main.rs", b"fn main() {}".to_vec())
            .unwrap();
        volume
            .put("main", "crates/foo/Cargo.toml", b"[package]".to_vec())
            .unwrap();
        // A cache copy committed before the opt-in: shadowed while
        // enabled, untouched in the volume.
        volume
            .put("main", "target/debug/committed", b"stale".to_vec())
            .unwrap();
    }
    let cache_root = temp.path().join("caches");
    let mountpoint = tempfile::tempdir().unwrap();
    let mount = spawn_mount(&volume_path, mountpoint.path(), "main", Some(&cache_root));
    let root = mountpoint.path().to_path_buf();

    // Shadowed: the committed copy is not visible through the mount.
    assert!(is_not_found(&root.join("target/debug/committed")));

    // Ordinary files still land in the volume.
    fs::write(root.join("src/other.rs"), b"other").unwrap();

    // cargo-style tree.
    fs::create_dir_all(root.join("target/debug")).unwrap();
    fs::write(root.join("target/debug/app"), b"binary-v1").unwrap();
    let mut toolx = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(root.join("target/debug/toolx"))
        .unwrap();
    toolx.write_all(b"tool-bytes").unwrap();
    drop(toolx);
    fs::set_permissions(
        root.join("target/debug/toolx"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    assert_eq!(
        fs::metadata(root.join("target/debug/toolx"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o755
    );
    fs::write(root.join("target/.cargo-lock"), b"").unwrap();

    // npm-style tree with a relative symlink, and a hard link.
    fs::create_dir_all(root.join("node_modules/pkg")).unwrap();
    fs::write(root.join("node_modules/pkg/index.js"), b"export {}").unwrap();
    fs::create_dir(root.join("node_modules/.bin")).unwrap();
    std::os::unix::fs::symlink("../pkg/index.js", root.join("node_modules/.bin/tool")).unwrap();
    assert_eq!(
        fs::read(root.join("node_modules/.bin/tool")).unwrap(),
        b"export {}"
    );
    assert_eq!(
        fs::read_link(root.join("node_modules/.bin/tool")).unwrap(),
        PathBuf::from("../pkg/index.js")
    );
    fs::hard_link(
        root.join("target/debug/toolx"),
        root.join("target/debug/toolx-link"),
    )
    .unwrap();
    assert_eq!(
        fs::metadata(root.join("target/debug/toolx")).unwrap().ino(),
        fs::metadata(root.join("target/debug/toolx-link"))
            .unwrap()
            .ino()
    );
    fs::write(root.join("target/debug/toolx-link"), b"linked-content").unwrap();
    assert_eq!(
        fs::read(root.join("target/debug/toolx")).unwrap(),
        b"linked-content"
    );

    // python-venv-style and nested cargo trees.
    fs::create_dir_all(root.join(".venv/lib/python3.12/site-packages")).unwrap();
    fs::write(
        root.join(".venv/lib/python3.12/site-packages/mod.py"),
        b"# module",
    )
    .unwrap();
    fs::create_dir_all(root.join("crates/foo/target/debug")).unwrap();
    fs::write(root.join("crates/foo/target/debug/libfoo.rlib"), b"rlib").unwrap();
    assert_eq!(
        fs::read(root.join("crates/foo/target/debug/libfoo.rlib")).unwrap(),
        b"rlib"
    );

    let cache_ino = fs::metadata(root.join("target/debug/toolx")).unwrap().ino();
    // Lookalike names are volume files, not caches.
    fs::write(root.join("target.txt"), b"volume-file").unwrap();
    fs::create_dir(root.join("mytarget")).unwrap();
    fs::write(root.join("mytarget/x"), b"volume-x").unwrap();

    assert_eq!(
        fs::metadata(root.join("target/debug/toolx")).unwrap().ino(),
        cache_ino
    );
    assert_eq!(
        fs::read(root.join("target/debug/toolx")).unwrap(),
        b"linked-content"
    );
    // Rename within the cache, unlink within the cache.
    fs::rename(
        root.join("target/debug/app"),
        root.join("target/debug/app2"),
    )
    .unwrap();
    fs::write(root.join("target/debug/junk"), b"junk").unwrap();
    fs::remove_file(root.join("target/debug/junk")).unwrap();
    assert!(is_not_found(&root.join("target/debug/junk")));

    // Across stores rename must fail before either file is changed.
    for (from, to, payload) in [
        ("target/debug/app2", "src/built.txt", &b"binary-v1"[..]),
        ("src/temp.txt", "target/debug/moved.txt", &b"temp"[..]),
    ] {
        let source = root.join(from);
        let target = root.join(to);
        if from == "src/temp.txt" {
            fs::write(&source, payload).unwrap();
        }
        fs::write(&target, b"previous").unwrap();
        let error = fs::rename(&source, &target).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EXDEV));
        assert_eq!(fs::read(&source).unwrap(), payload);
        assert_eq!(fs::read(&target).unwrap(), b"previous");
        fs::copy(&source, &target).unwrap();
        assert_eq!(fs::read(&target).unwrap(), payload);
        fs::remove_file(&source).unwrap();
        assert!(is_not_found(&source));
    }

    // Positional IO, truncate, chmod, seek-end, fsyncdir on cache files.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("target/debug/toolx"))
            .unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(b"+tail").unwrap();
        file.sync_data().unwrap();
        file.set_len(5).unwrap();
        drop(file);
        assert_eq!(fs::read(root.join("target/debug/toolx")).unwrap(), b"linke");
        let dir = fs::File::open(root.join("target")).unwrap();
        dir.sync_all().unwrap();
    }

    // fallocate extends a cache file with a zero tail.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(root.join("target/debug/alloc"))
            .unwrap();
        file.write_all(b"0123456789").unwrap();
        file.sync_data().unwrap();
        let rc = unsafe { libc::fallocate(file.as_raw_fd(), 0, 10, 40) };
        assert_eq!(rc, 0, "fallocate: {}", std::io::Error::last_os_error());
        drop(file);
        let data = fs::read(root.join("target/debug/alloc")).unwrap();
        assert_eq!(data.len(), 50);
        assert!(data[10..].iter().all(|byte| *byte == 0));
    }

    // copy_file_range between two cache files.
    {
        let src = fs::File::open(root.join("target/debug/toolx")).unwrap();
        let dst = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(root.join("target/debug/copy.bin"))
            .unwrap();
        let mut off_in: libc::off64_t = 0;
        let mut off_out: libc::off64_t = 0;
        let copied = unsafe {
            libc::copy_file_range(
                src.as_raw_fd(),
                &mut off_in,
                dst.as_raw_fd(),
                &mut off_out,
                5,
                0,
            )
        };
        assert_eq!(
            copied,
            5,
            "copy_file_range: {}",
            std::io::Error::last_os_error()
        );
        drop(src);
        drop(dst);
        assert_eq!(
            fs::read(root.join("target/debug/copy.bin")).unwrap(),
            b"linke"
        );
    }

    // Directory listing shows the cache root only because the host
    // subtree exists.
    let names: Vec<String> = fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    for expected in ["target", "node_modules", ".venv", "src"] {
        assert!(names.iter().any(|name| name == expected), "{names:?}");
    }

    mount.unmount();

    // Volume truth: only the pre-committed shadowed copy remains under
    // a cache name; every new cache byte stayed out.
    let volume = Volume::open(&volume_path).unwrap();
    assert_eq!(
        cache_component_paths(&volume, "main"),
        vec!["target/debug/committed".to_string()]
    );
    assert_eq!(volume.get("main", "src/other.rs").unwrap(), b"other");
    assert_eq!(volume.get("main", "src/built.txt").unwrap(), b"binary-v1");
    assert_eq!(volume.get("main", "target.txt").unwrap(), b"volume-file");
    assert_eq!(volume.get("main", "mytarget/x").unwrap(), b"volume-x");
    assert_eq!(
        volume.get("main", "target/debug/committed").unwrap(),
        b"stale"
    );
    assert!(volume.get("main", "src/temp.txt").is_err());
    assert!(volume.get("main", "target/debug/moved.txt").is_err());
    drop(volume);

    // Native truth: per-branch host subtree with modes and symlinks.
    let native = cache_root.join("main");
    assert_eq!(
        fs::read(native.join("target/debug/moved.txt")).unwrap(),
        b"temp"
    );
    assert_eq!(
        fs::read(native.join("node_modules/pkg/index.js")).unwrap(),
        b"export {}"
    );
    assert_eq!(
        fs::read_link(native.join("node_modules/.bin/tool")).unwrap(),
        PathBuf::from("../pkg/index.js")
    );
    assert_eq!(
        fs::read(native.join(".venv/lib/python3.12/site-packages/mod.py")).unwrap(),
        b"# module"
    );
    assert_eq!(
        fs::read(native.join("crates/foo/target/debug/libfoo.rlib")).unwrap(),
        b"rlib"
    );
    assert!(!native.join("target/debug/junk").exists());
    assert!(!native.join("target/debug/app2").exists());
    let mode = fs::metadata(native.join("target/debug/toolx"))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(
        mode & 0o100,
        0,
        "native toolx must keep its exec bit: {mode:o}"
    );
}

#[test]
fn native_caches_are_isolated_per_branch_and_disposable() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (temp, volume_path) = init_volume();
    {
        let volume = Volume::open(&volume_path).unwrap();
        volume.put("main", "src/lib.rs", b"lib".to_vec()).unwrap();
        volume.fork("main", "feature").unwrap();
    }
    let cache_root = temp.path().join("caches");
    let mountpoint = tempfile::tempdir().unwrap();
    let root = mountpoint.path().to_path_buf();

    let mount = spawn_mount(&volume_path, mountpoint.path(), "main", Some(&cache_root));
    fs::create_dir_all(root.join("target/debug")).unwrap();
    fs::write(root.join("target/debug/lib"), b"main-build").unwrap();
    mount.unmount();

    // The forked branch mounts the same cache root but not the same
    // cache: no `target` exists for it until it creates one.
    let mount = spawn_mount(
        &volume_path,
        mountpoint.path(),
        "feature",
        Some(&cache_root),
    );
    assert!(is_not_found(&root.join("target/debug/lib")));
    let names: Vec<String> = fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(!names.iter().any(|name| name == "target"), "{names:?}");
    fs::create_dir_all(root.join("target/debug")).unwrap();
    fs::write(root.join("target/debug/lib"), b"feature-build").unwrap();
    mount.unmount();

    // Back on main, its own cache is intact.
    let mount = spawn_mount(&volume_path, mountpoint.path(), "main", Some(&cache_root));
    assert_eq!(
        fs::read(root.join("target/debug/lib")).unwrap(),
        b"main-build"
    );
    mount.unmount();

    // Disposable: deleting the native subtree loses only the cache.
    fs::remove_dir_all(cache_root.join("main/target")).unwrap();
    let mount = spawn_mount(&volume_path, mountpoint.path(), "main", Some(&cache_root));
    assert!(is_not_found(&root.join("target/debug/lib")));
    fs::write(root.join("src/still-works.txt"), b"works").unwrap();
    mount.unmount();

    let volume = Volume::open(&volume_path).unwrap();
    assert!(cache_component_paths(&volume, "main").is_empty());
    assert!(cache_component_paths(&volume, "feature").is_empty());
    assert_eq!(volume.get("main", "src/still-works.txt").unwrap(), b"works");
    assert_eq!(
        fs::read(cache_root.join("feature/target/debug/lib")).unwrap(),
        b"feature-build"
    );
}

#[test]
fn native_hardlinks_report_host_nlink_and_survive_relink_cycles() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (temp, volume_path) = init_volume();
    {
        let volume = Volume::open(&volume_path).unwrap();
        volume.put("main", "src/lib.rs", b"lib".to_vec()).unwrap();
    }
    let cache_root = temp.path().join("caches");
    let mountpoint = tempfile::tempdir().unwrap();
    let root = mountpoint.path().to_path_buf();
    let mount = spawn_mount(&volume_path, mountpoint.path(), "main", Some(&cache_root));

    fs::create_dir_all(root.join("target/debug")).unwrap();
    let toolx = root.join("target/debug/toolx");
    let toolx_link = root.join("target/debug/toolx-link");

    // The kernel tracks link counts on the shared inode: unlinking one
    // hard link decrements its cached nlink, and if userspace reported
    // 1 for a host file that is linked twice the count hits zero and
    // the kernel discards the inode — the surviving path then fails
    // with ENOENT without the daemon ever being asked. Every stat here
    // must see the host truth so the kernel arithmetic never reaches
    // zero while a link remains.
    for cycle in 0..24 {
        fs::write(&toolx, b"tool-bytes").unwrap();
        if toolx_link.exists() {
            fs::remove_file(&toolx_link).unwrap();
        }
        fs::hard_link(&toolx, &toolx_link).unwrap_or_else(|error| {
            panic!("cycle {cycle}: hard link failed after unlink+rewrite: {error}")
        });
        assert_eq!(
            fs::metadata(&toolx).unwrap().nlink(),
            2,
            "cycle {cycle}: linked host file must report nlink 2"
        );
        assert_eq!(fs::metadata(&toolx_link).unwrap().nlink(), 2);
        // Extend through the second link, then verify the first path
        // reads the full contents: a stale sibling size would clamp
        // the read after a kernel revalidation.
        fs::write(&toolx_link, b"linked-content").unwrap();
        assert_eq!(
            fs::metadata(&toolx).unwrap().size(),
            b"linked-content".len() as u64
        );
        assert_eq!(fs::read(&toolx).unwrap(), b"linked-content");
        fs::remove_file(&toolx_link).unwrap();
        assert_eq!(
            fs::metadata(&toolx).unwrap().nlink(),
            1,
            "cycle {cycle}: surviving link must report nlink 1 after unlink"
        );
    }

    mount.unmount();
}

#[test]
fn caches_stay_in_the_volume_without_the_opt_in() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume_path) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let mount = spawn_mount(&volume_path, mountpoint.path(), "main", None);
    let root = mountpoint.path();
    fs::create_dir_all(root.join("target/debug")).unwrap();
    fs::write(root.join("target/debug/app"), b"in-volume").unwrap();
    fs::create_dir_all(root.join("node_modules/pkg")).unwrap();
    fs::write(root.join("node_modules/pkg/index.js"), b"in-volume-js").unwrap();
    mount.unmount();

    let volume = Volume::open(&volume_path).unwrap();
    assert_eq!(
        volume.get("main", "target/debug/app").unwrap(),
        b"in-volume"
    );
    assert_eq!(
        volume.get("main", "node_modules/pkg/index.js").unwrap(),
        b"in-volume-js"
    );
}
