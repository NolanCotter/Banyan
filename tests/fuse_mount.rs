use agentfs::Volume;
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn c_string(bytes: &[u8]) -> CString {
    CString::new(bytes).unwrap()
}

fn path_cstring(path: &Path) -> CString {
    c_string(path.as_os_str().as_bytes())
}

fn renameat2(old: &Path, new: &Path, flags: libc::c_uint) -> std::io::Result<()> {
    let old = path_cstring(old);
    let new = path_cstring(new);
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            old.as_ptr(),
            libc::AT_FDCWD,
            new.as_ptr(),
            flags,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn set_user_xattr(path: &Path, name: &str, value: &[u8]) {
    let path = path_cstring(path);
    let name = c_string(name.as_bytes());
    let result = unsafe {
        libc::setxattr(
            path.as_ptr(),
            name.as_ptr(),
            value.as_ptr() as *const libc::c_void,
            value.len(),
            0,
        )
    };
    assert_eq!(
        result,
        0,
        "setxattr failed: {}",
        std::io::Error::last_os_error()
    );
}

fn get_user_xattr(path: &Path, name: &str) -> Vec<u8> {
    let path = path_cstring(path);
    let name = c_string(name.as_bytes());
    let size = unsafe { libc::getxattr(path.as_ptr(), name.as_ptr(), std::ptr::null_mut(), 0) };
    assert!(
        size >= 0,
        "getxattr size failed: {}",
        std::io::Error::last_os_error()
    );
    let mut value = vec![0u8; size as usize];
    let read = unsafe {
        libc::getxattr(
            path.as_ptr(),
            name.as_ptr(),
            value.as_mut_ptr() as *mut libc::c_void,
            value.len(),
        )
    };
    assert_eq!(read, size);
    value
}

fn list_user_xattrs(path: &Path) -> Vec<Vec<u8>> {
    let path = path_cstring(path);
    let size = unsafe { libc::listxattr(path.as_ptr(), std::ptr::null_mut(), 0) };
    assert!(
        size >= 0,
        "listxattr size failed: {}",
        std::io::Error::last_os_error()
    );
    let mut raw = vec![0u8; size as usize];
    let read = unsafe { libc::listxattr(path.as_ptr(), raw.as_mut_ptr() as *mut i8, raw.len()) };
    assert_eq!(read, size);
    raw.split(|byte| *byte == 0)
        .filter(|name| !name.is_empty())
        .map(|name| name.to_vec())
        .collect()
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
}

impl MountGuard {
    fn unmount(mut self) {
        let _ = Command::new("fusermount")
            .arg("-u")
            .arg(&self.mountpoint)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = self.child.wait();
    }
}

impl Drop for MountGuard {
    fn drop(&mut self) {
        let _ = Command::new("fusermount")
            .arg("-u")
            .arg(&self.mountpoint)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn mount(volume: &Path, mountpoint: &Path) -> Option<MountGuard> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_afs"))
        .arg("mount")
        .arg(volume)
        .arg(mountpoint)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let mounts = fs::read_to_string("/proc/mounts").unwrap_or_default();
        if mounts.lines().any(|line| {
            let mut parts = line.split_whitespace();
            parts.next() == Some("agentfs")
                && parts.next() == Some(mountpoint.to_str().unwrap_or(""))
                && parts.next().is_some_and(|kind| kind.starts_with("fuse"))
        }) {
            return Some(MountGuard {
                child,
                mountpoint: mountpoint.to_path_buf(),
            });
        }
        if child.try_wait().ok().flatten().is_some() {
            let _ = child.wait();
            return None;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

fn init_volume() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    Volume::create(&root).unwrap();
    (temp, root)
}

#[test]
fn writable_mount_supports_posix_mutation_and_open_unlink_semantics() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path().to_path_buf();

    fs::create_dir(root.join("dir")).unwrap();
    fs::write(root.join("dir/file"), b"hello").unwrap();
    let source = root.join("dir/file");
    let before = fs::metadata(&source).unwrap().modified().unwrap();
    fs::write(root.join("dir/other"), b"x").unwrap();
    assert_eq!(before, fs::metadata(&source).unwrap().modified().unwrap());
    let build = std::time::SystemTime::now();
    fs::write(&source, b"hello").unwrap();
    assert!(fs::metadata(&source).unwrap().modified().unwrap() >= build);
    fs::remove_file(root.join("dir/other")).unwrap();
    fs::rename(root.join("dir/file"), root.join("dir/renamed")).unwrap();
    assert_eq!(fs::read(root.join("dir/renamed")).unwrap(), b"hello");
    symlink("dir/renamed", root.join("link-to-renamed")).unwrap();
    assert_eq!(
        fs::read_link(root.join("link-to-renamed")).unwrap(),
        PathBuf::from("dir/renamed")
    );
    assert_eq!(fs::read(root.join("link-to-renamed")).unwrap(), b"hello");

    fs::hard_link(root.join("dir/renamed"), root.join("hard-renamed")).unwrap();
    fs::write(root.join("hard-renamed"), b"shared").unwrap();
    assert_eq!(fs::read(root.join("dir/renamed")).unwrap(), b"shared");
    assert_eq!(fs::metadata(root.join("dir/renamed")).unwrap().nlink(), 2);

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join("dir/renamed"))
        .unwrap();
    fs::remove_file(root.join("dir/renamed")).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut contents = String::new();
    file.read_to_string(&mut contents).unwrap();
    assert_eq!(contents, "shared");
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(b"+open").unwrap();
    file.sync_data().unwrap();
    drop(file);
    // The remaining hard link is the same inode: it observes the append
    // made through the open handle after dir/renamed itself was unlinked.
    assert_eq!(fs::read(root.join("hard-renamed")).unwrap(), b"shared+open");

    // Renames retarget open handles to the moved object.
    let mut moved = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(root.join("move-src"))
        .unwrap();
    moved.write_all(b"abc").unwrap();
    fs::rename(root.join("move-src"), root.join("move-dst")).unwrap();
    moved.seek(SeekFrom::End(0)).unwrap();
    moved.write_all(b"def").unwrap();
    moved.sync_data().unwrap();
    drop(moved);
    assert_eq!(fs::read(root.join("move-dst")).unwrap(), b"abcdef");

    // Replacing an open target preserves the target handle's original object.
    fs::write(root.join("replace-a"), b"new").unwrap();
    fs::write(root.join("replace-b"), b"old").unwrap();
    let mut replaced = File::open(root.join("replace-b")).unwrap();
    fs::rename(root.join("replace-a"), root.join("replace-b")).unwrap();
    let mut old = String::new();
    replaced.read_to_string(&mut old).unwrap();
    assert_eq!(old, "old");
    drop(replaced);
    assert_eq!(fs::read(root.join("replace-b")).unwrap(), b"new");

    set_user_xattr(&root.join("replace-b"), "user.agent-note", b"binary\0value");
    assert_eq!(
        get_user_xattr(&root.join("replace-b"), "user.agent-note"),
        b"binary\0value"
    );
    assert!(list_user_xattrs(&root.join("replace-b"))
        .iter()
        .any(|name| name == b"user.agent-note"));

    fs::set_permissions(root.join("replace-b"), fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        fs::metadata(root.join("replace-b"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    // RENAME_EXCHANGE swaps two objects atomically; inodes follow objects.
    fs::write(root.join("exch-a"), b"left").unwrap();
    fs::write(root.join("exch-b"), b"right").unwrap();
    let ino_a = fs::metadata(root.join("exch-a")).unwrap().ino();
    let ino_b = fs::metadata(root.join("exch-b")).unwrap().ino();
    renameat2(
        &root.join("exch-a"),
        &root.join("exch-b"),
        libc::RENAME_EXCHANGE,
    )
    .unwrap();
    assert_eq!(fs::read(root.join("exch-a")).unwrap(), b"right");
    assert_eq!(fs::read(root.join("exch-b")).unwrap(), b"left");
    assert_eq!(fs::metadata(root.join("exch-a")).unwrap().ino(), ino_b);
    assert_eq!(fs::metadata(root.join("exch-b")).unwrap().ino(), ino_a);

    // RENAME_NOREPLACE refuses to replace an existing target.
    let err = renameat2(
        &root.join("exch-a"),
        &root.join("exch-b"),
        libc::RENAME_NOREPLACE,
    )
    .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EEXIST));

    // Exchange requires both paths to exist.
    let err = renameat2(
        &root.join("exch-a"),
        &root.join("exch-missing"),
        libc::RENAME_EXCHANGE,
    )
    .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::ENOENT));

    // Directory exchange swaps whole subtrees; inodes follow their objects.
    fs::create_dir(root.join("xdir1")).unwrap();
    fs::create_dir(root.join("xdir1/sub")).unwrap();
    fs::write(root.join("xdir1/top"), b"one").unwrap();
    fs::write(root.join("xdir1/sub/deep"), b"deep-one").unwrap();
    fs::create_dir(root.join("xdir2")).unwrap();
    fs::write(root.join("xdir2/top"), b"two").unwrap();
    let dir_ino = fs::metadata(root.join("xdir1")).unwrap().ino();
    renameat2(
        &root.join("xdir1"),
        &root.join("xdir2"),
        libc::RENAME_EXCHANGE,
    )
    .unwrap();
    assert_eq!(fs::read(root.join("xdir1/top")).unwrap(), b"two");
    assert_eq!(fs::read(root.join("xdir2/top")).unwrap(), b"one");
    assert_eq!(fs::read(root.join("xdir2/sub/deep")).unwrap(), b"deep-one");
    assert_eq!(fs::metadata(root.join("xdir2")).unwrap().ino(), dir_ino);

    // Exchanging a directory with a regular file is invalid.
    let err = renameat2(
        &root.join("xdir1"),
        &root.join("exch-a"),
        libc::RENAME_EXCHANGE,
    )
    .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EINVAL));

    fs::remove_file(root.join("xdir1/top")).unwrap();
    fs::remove_file(root.join("xdir2/top")).unwrap();
    fs::remove_file(root.join("xdir2/sub/deep")).unwrap();
    fs::remove_dir(root.join("xdir2/sub")).unwrap();
    fs::remove_dir(root.join("xdir1")).unwrap();
    fs::remove_dir(root.join("xdir2")).unwrap();
    // fallocate: extend, punch-hole zeroing, zero-range extension.
    {
        use std::os::unix::io::AsRawFd;
        let mut alloc = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("alloc"))
            .unwrap();
        alloc.write_all(b"0123456789").unwrap();
        alloc.sync_data().unwrap();
        let rc = unsafe { libc::fallocate(alloc.as_raw_fd(), 0, 100, 50) };
        assert_eq!(
            rc,
            0,
            "fallocate extend: {}",
            std::io::Error::last_os_error()
        );
        alloc.seek(SeekFrom::Start(0)).unwrap();
        let mut whole = Vec::new();
        alloc.read_to_end(&mut whole).unwrap();
        assert_eq!(whole.len(), 150);
        assert!(
            whole[100..].iter().all(|b| *b == 0),
            "extended tail must read zeros"
        );
        alloc.seek(SeekFrom::Start(100)).unwrap();
        let mut tail = vec![0xFFu8; 50];
        alloc.read_exact(&mut tail).unwrap();
        assert!(
            tail.iter().all(|b| *b == 0),
            "extended region must read zeros"
        );

        let rc = unsafe {
            libc::fallocate(
                alloc.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                2,
                4,
            )
        };
        assert_eq!(
            rc,
            0,
            "fallocate punch: {}",
            std::io::Error::last_os_error()
        );
        alloc.seek(SeekFrom::Start(0)).unwrap();
        let mut head = [0u8; 10];
        alloc.read_exact(&mut head).unwrap();
        assert_eq!(&head, b"01\x00\x00\x00\x006789");

        let rc =
            unsafe { libc::fallocate(alloc.as_raw_fd(), libc::FALLOC_FL_COLLAPSE_RANGE, 0, 10) };
        assert_eq!(rc, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EOPNOTSUPP)
        );
    }
    // fsync on a directory handle drains writeback and succeeds.
    {
        let dir_file = File::open(root.join("dir")).unwrap();
        dir_file.sync_all().unwrap();
    }
    fs::remove_file(root.join("alloc")).unwrap();
    fs::remove_file(root.join("exch-a")).unwrap();
    fs::remove_file(root.join("exch-b")).unwrap();
    fs::remove_file(root.join("move-dst")).unwrap();
    fs::remove_file(root.join("replace-b")).unwrap();
    fs::remove_file(root.join("link-to-renamed")).unwrap();
    fs::remove_file(root.join("hard-renamed")).unwrap();
    // dir/renamed was already unlinked above while its handle was open.
    fs::remove_dir(root.join("dir")).unwrap();
    assert!(fs::read_dir(root).unwrap().next().is_none());
    mount.unmount();

    let volume = Volume::open(&volume).unwrap();
    assert!(volume
        .list("main", "\u{1}agentfs/orphan")
        .unwrap()
        .is_empty());
}

/// Killing the mount process with unsynced writeback in flight must recover
/// to whole generations only: each file is either its previous complete
/// contents or the new complete contents, never torn, and the volume
/// verifies clean.
#[test]
fn writable_mount_unsynced_kill_recovers_whole_generations() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume_path) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(mut mount) = mount(&volume_path, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path().to_path_buf();
    let gen1 = vec![b'1'; 256 * 1024];
    let gen2 = vec![b'2'; 256 * 1024];
    {
        let mut file = File::create(root.join("a")).unwrap();
        file.write_all(&gen1).unwrap();
        file.sync_all().unwrap();
    }

    // Overwrite + create without syncing, then kill immediately.
    {
        let mut file = OpenOptions::new().write(true).open(root.join("a")).unwrap();
        file.write_all(&gen2).unwrap();
    }
    {
        let mut file = File::create(root.join("b")).unwrap();
        file.write_all(&gen2).unwrap();
    }

    let pid = mount.child.id() as i32;
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
    let _ = mount.child.wait();
    let _ = Command::new("fusermount")
        .arg("-u")
        .arg(mountpoint.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();

    let volume = Volume::open(&volume_path).unwrap();
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    let a = volume.get("main", "a").unwrap();
    assert!(
        a == gen1 || a == gen2,
        "file a recovered torn ({} bytes): {:02x?}...",
        a.len(),
        &a[..a.len().min(8)]
    );
    match volume.get("main", "b") {
        Ok(b) => assert_eq!(b, gen2, "file b recovered torn"),
        Err(agentfs::Error::FileNotFound(_, _)) => {}
        Err(error) => panic!("unexpected error reading b: {error:?}"),
    }
    // Orphan bookkeeping from the killed mount must not wedge reopening.
    drop(volume);
    let volume = Volume::open(&volume_path).unwrap();
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn doctor_reports_health_and_detects_corruption() {
    let (_temp, volume) = init_volume();
    {
        let volume = Volume::open(&volume).unwrap();
        volume.put("main", "a", b"doctor-data".to_vec()).unwrap();
        // Materialize the WAL payload so the corruption below lands in a real
        // slab entry (journal-resident payloads are not slab bytes).
        volume.backfill_journal().unwrap();
    }
    let run_doctor = |path: &Path| {
        Command::new(env!("CARGO_BIN_EXE_afs"))
            .arg("doctor")
            .arg(path)
            .output()
            .unwrap()
    };
    let output = run_doctor(&volume);
    assert!(
        output.status.success(),
        "doctor failed: {:?}",
        output.status
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("\"bad_chunks\": 0"), "{stdout}");
    assert!(stdout.contains("\"healthy\": true"), "{stdout}");

    // Corrupt one payload byte in the first slab: doctor must fail nonzero.
    let slab = volume.join("slabs/0000000000000001.slab");
    let mut bytes = std::fs::read(&slab).unwrap();
    let at = bytes.len() - 1;
    bytes[at] ^= 0xff;
    std::fs::write(&slab, &bytes).unwrap();
    let output = run_doctor(&volume);
    assert!(!output.status.success(), "doctor accepted corruption");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"bad_chunks\": 1"), "{stdout}");
}

#[test]
fn writable_mount_fsync_survives_mount_process_kill() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(mut mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let path = mountpoint.path().join("durable");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    let expected = vec![0x5au8; 256 * 1024];
    file.write_all(&expected).unwrap();
    file.sync_data().unwrap();
    drop(file);

    let pid = mount.child.id() as i32;
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
    let _ = mount.child.wait();
    let _ = Command::new("fusermount")
        .arg("-u")
        .arg(mountpoint.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();

    let volume = Volume::open(&volume).unwrap();
    assert_eq!(volume.get("main", "durable").unwrap(), expected);
}

#[test]
fn mount_statfs_reports_capacity() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(_mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    fs::write(mountpoint.path().join("probe"), b"statfs").unwrap();

    let path = path_cstring(mountpoint.path());
    let mut host: libc::statvfs = unsafe { std::mem::zeroed() };
    let result = unsafe { libc::statvfs(path.as_ptr(), &mut host) };
    assert_eq!(
        result,
        0,
        "statvfs failed: {}",
        std::io::Error::last_os_error()
    );
    assert!(host.f_blocks > 0, "statfs must report nonzero total blocks");
    assert!(host.f_bsize >= 512, "statfs block size: {}", host.f_bsize);
    assert_eq!(host.f_namemax, 255);
}

#[test]
fn mount_copy_file_range_copies_between_files() {
    use std::os::unix::io::AsRawFd as _;

    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(_mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path();
    let content: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
    fs::write(root.join("src.bin"), &content).unwrap();
    File::create(root.join("dst.bin")).unwrap();

    let f_in = File::open(root.join("src.bin")).unwrap();
    let f_out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join("dst.bin"))
        .unwrap();
    let mut off_in: libc::off64_t = 100;
    let mut off_out: libc::off64_t = 10;
    let copied = unsafe {
        libc::copy_file_range(
            f_in.as_raw_fd(),
            &mut off_in,
            f_out.as_raw_fd(),
            &mut off_out,
            1000,
            0,
        )
    };
    assert_eq!(
        copied,
        1000,
        "copy_file_range failed: {}",
        std::io::Error::last_os_error()
    );
    // Short copy at EOF: only the remaining source bytes are copied.
    let mut off_in: libc::off64_t = 4900;
    let mut off_out: libc::off64_t = 2000;
    let copied = unsafe {
        libc::copy_file_range(
            f_in.as_raw_fd(),
            &mut off_in,
            f_out.as_raw_fd(),
            &mut off_out,
            9999,
            0,
        )
    };
    assert_eq!(copied, 100);
    drop(f_in);
    drop(f_out);

    let data = fs::read(root.join("dst.bin")).unwrap();
    assert_eq!(data.len(), 2100);
    assert!(data[..10].iter().all(|b| *b == 0));
    assert_eq!(&data[10..1010], &content[100..1100]);
    assert!(data[1010..2000].iter().all(|b| *b == 0));
    assert_eq!(&data[2000..2100], &content[4900..5000]);

    // A fresh whole-file copy exercises the immutable chunk-reference fast
    // path rather than the byte-copy fallback.
    fs::write(root.join("full-src.bin"), &content).unwrap();
    File::create(root.join("full-dst.bin")).unwrap();
    let f_in = File::open(root.join("full-src.bin")).unwrap();
    let f_out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join("full-dst.bin"))
        .unwrap();
    let mut off_in: libc::off64_t = 0;
    let mut off_out: libc::off64_t = 0;
    let copied = unsafe {
        libc::copy_file_range(
            f_in.as_raw_fd(),
            &mut off_in,
            f_out.as_raw_fd(),
            &mut off_out,
            content.len(),
            0,
        )
    };
    assert_eq!(copied as usize, content.len());
    drop(f_in);
    drop(f_out);
    assert_eq!(fs::read(root.join("full-dst.bin")).unwrap(), content);
}

#[test]
fn mount_truncate_through_one_link_discards_sibling_dirty_writes() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(_mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path();
    fs::write(root.join("a.txt"), b"initial").unwrap();
    fs::hard_link(root.join("a.txt"), root.join("b.txt")).unwrap();

    // Stage unflushed writes through one link, then truncate through the
    // other. The truncate is ordered after the writes, so closing the
    // first handle afterwards must not resurrect the written bytes.
    let mut writer = OpenOptions::new()
        .write(true)
        .open(root.join("b.txt"))
        .unwrap();
    writer.write_all(b"XYZ").unwrap();
    let truncated = OpenOptions::new()
        .write(true)
        .open(root.join("a.txt"))
        .unwrap();
    truncated.set_len(0).unwrap();
    drop(truncated);
    drop(writer);

    assert_eq!(fs::read(root.join("a.txt")).unwrap(), b"");
    assert_eq!(fs::read(root.join("b.txt")).unwrap(), b"");
}

#[test]
fn mount_mknod_creates_regular_files_and_real_fifos() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(_mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path();

    let target = root.join("made-by-mknod");
    let c_path = path_cstring(&target);
    let result = unsafe { libc::mknod(c_path.as_ptr(), 0o644, 0) };
    assert_eq!(
        result,
        0,
        "mknod failed: {}",
        std::io::Error::last_os_error()
    );
    fs::write(&target, b"node-data").unwrap();
    assert_eq!(fs::read(&target).unwrap(), b"node-data");

    let again = unsafe { libc::mknod(c_path.as_ptr(), 0o644, 0) };
    assert_eq!(again, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EEXIST)
    );

    let fifo = root.join("a-fifo");
    let c_fifo = path_cstring(&fifo);
    let result = unsafe { libc::mknod(c_fifo.as_ptr(), libc::S_IFIFO | 0o644, 0) };
    assert_eq!(
        result,
        0,
        "fifo mknod failed: {}",
        std::io::Error::last_os_error()
    );
    assert!(fs::symlink_metadata(&fifo).unwrap().file_type().is_fifo());

    // FIFO bytes are pipe-buffer state owned by the kernel, not file content
    // stored in AgentFS. Exercise the real rendezvous behavior with
    // nonblocking endpoints so the test cannot hang if the node is faked.
    let read_fd = unsafe { libc::open(c_fifo.as_ptr(), libc::O_RDONLY | libc::O_NONBLOCK) };
    assert!(
        read_fd >= 0,
        "fifo read open failed: {}",
        std::io::Error::last_os_error()
    );
    let write_fd = unsafe { libc::open(c_fifo.as_ptr(), libc::O_WRONLY | libc::O_NONBLOCK) };
    assert!(
        write_fd >= 0,
        "fifo write open failed: {}",
        std::io::Error::last_os_error()
    );
    let written = unsafe { libc::write(write_fd, b"pipe".as_ptr() as *const libc::c_void, 4) };
    assert_eq!(written, 4);
    let mut buf = [0u8; 4];
    let read = unsafe { libc::read(read_fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
    assert_eq!(read, 4);
    assert_eq!(&buf, b"pipe");
    unsafe {
        libc::close(write_fd);
        libc::close(read_fd);
    }

    // FIFOs may be hard-linked like other non-directory nodes. Both names
    // share the same AgentFS object identity and therefore the same inode.
    let fifo_link = root.join("a-fifo-link");
    fs::hard_link(&fifo, &fifo_link).unwrap();
    assert!(fs::symlink_metadata(&fifo_link)
        .unwrap()
        .file_type()
        .is_fifo());
    assert_eq!(
        fs::symlink_metadata(&fifo).unwrap().ino(),
        fs::symlink_metadata(&fifo_link).unwrap().ino()
    );
    assert_eq!(fs::symlink_metadata(&fifo).unwrap().nlink(), 2);
}

#[test]
fn mount_creation_records_owner_and_setgid_inheritance() {
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume) = init_volume();
    let mountpoint = tempfile::tempdir().unwrap();
    let Some(_mount) = mount(&volume, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path();
    let parent = root.join("groupdir");
    fs::create_dir(&parent).unwrap();
    let mut permissions = fs::metadata(&parent).unwrap().permissions();
    permissions.set_mode(0o2755);
    fs::set_permissions(&parent, permissions).unwrap();

    let child_dir = parent.join("child-dir");
    let child_file = parent.join("child-file");
    fs::create_dir(&child_dir).unwrap();
    fs::write(&child_file, b"owned").unwrap();

    let uid = unsafe { libc::getuid() };
    let gid = unsafe { libc::getgid() };
    for path in [&parent, &child_dir, &child_file] {
        let metadata = fs::metadata(path).unwrap();
        assert_eq!(metadata.uid(), uid);
        assert_eq!(metadata.gid(), gid);
    }
    assert_ne!(
        fs::metadata(&child_dir).unwrap().permissions().mode() & libc::S_ISGID,
        0,
        "child directory should inherit the parent's setgid bit"
    );
    assert_eq!(
        fs::metadata(&child_file).unwrap().permissions().mode() & libc::S_ISGID,
        0,
        "regular files inherit the group but not the directory setgid bit"
    );
}

fn set_times(path: &Path, atime_secs: i64, atime_nanos: i64, mtime_secs: i64, mtime_nanos: i64) {
    let c_path = path_cstring(path);
    let times = [
        libc::timespec {
            tv_sec: atime_secs,
            tv_nsec: atime_nanos,
        },
        libc::timespec {
            tv_sec: mtime_secs,
            tv_nsec: mtime_nanos,
        },
    ];
    let rc = unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0) };
    assert_eq!(
        rc,
        0,
        "utimensat failed: {}",
        std::io::Error::last_os_error()
    );
}

fn read_attr_string(
    volume: &agentfs::Volume,
    worldline: &str,
    path: &str,
    key: &str,
) -> Option<String> {
    volume
        .list(worldline, path)
        .unwrap()
        .into_iter()
        .find(|f| f.path == path)
        .and_then(|f| f.attrs.get(key).cloned())
}

#[test]
fn mount_projects_archival_timestamps_special_files_implicit_dir_materialization_and_orphan_attrs()
{
    if !fuse_available() {
        eprintln!("skipping: /dev/fuse or fusermount unavailable");
        return;
    }
    let (_temp, volume_path) = init_volume();
    {
        let volume = Volume::open(&volume_path).unwrap();
        // Implicit directory `dir` comes from this file only.
        volume
            .put("main", "dir/file.txt", b"payload".to_vec())
            .unwrap();
        // Pre-populate archival special files.
        let mut fifo = agentfs::WriteFile::new("nodes/fifo", Vec::new());
        fifo.attrs
            .insert("agentfs.posix.type".into(), "fifo".into());
        fifo.attrs.insert("agentfs.posix.mode".into(), "640".into());
        fifo.attrs
            .insert("agentfs.posix.atime".into(), "10.000000001".into());
        fifo.attrs
            .insert("agentfs.posix.mtime".into(), "20.000000002".into());
        fifo.attrs
            .insert("agentfs.posix.ctime".into(), "30.000000003".into());
        fifo.attrs
            .insert("agentfs.posix.btime".into(), "40.000000004".into());
        let mut sock = agentfs::WriteFile::new("nodes/sock", Vec::new());
        sock.attrs
            .insert("agentfs.posix.type".into(), "socket".into());
        sock.attrs.insert("agentfs.posix.mode".into(), "755".into());
        let mut blk = agentfs::WriteFile::new("nodes/blk", Vec::new());
        blk.attrs
            .insert("agentfs.posix.type".into(), "block".into());
        blk.attrs.insert("agentfs.posix.rdev".into(), "259".into());
        blk.attrs.insert("agentfs.posix.mode".into(), "660".into());
        let mut chr = agentfs::WriteFile::new("nodes/chr", Vec::new());
        chr.attrs.insert("agentfs.posix.type".into(), "char".into());
        chr.attrs.insert("agentfs.posix.rdev".into(), "1029".into());
        chr.attrs.insert("agentfs.posix.mode".into(), "666".into());
        volume
            .put_batch("main", vec![fifo, sock, blk, chr])
            .unwrap();

        // Open-unlink orphan attr preservation source file.
        let mut doomed = agentfs::WriteFile::new("doomed", b"bye".to_vec());
        doomed
            .attrs
            .insert("agentfs.posix.mode".into(), "751".into());
        doomed
            .attrs
            .insert("agentfs.posix.mtime".into(), "50.000000005".into());
        volume.put_batch("main", vec![doomed]).unwrap();
    }

    let mountpoint = tempfile::tempdir().unwrap();
    let Some(_mount) = mount(&volume_path, mountpoint.path()) else {
        eprintln!("skipping: FUSE mount could not be established");
        return;
    };
    let root = mountpoint.path();

    // Special file projection: metadata only, no host device access.
    let fifo_meta = fs::symlink_metadata(root.join("nodes/fifo")).unwrap();
    assert!(fifo_meta.file_type().is_fifo());
    assert_eq!(fifo_meta.permissions().mode() & 0o777, 0o640);
    let sock_meta = fs::symlink_metadata(root.join("nodes/sock")).unwrap();
    assert!(sock_meta.file_type().is_socket());
    let blk_meta = fs::symlink_metadata(root.join("nodes/blk")).unwrap();
    assert!(blk_meta.file_type().is_block_device());
    assert_eq!(blk_meta.rdev(), 259);
    let chr_meta = fs::symlink_metadata(root.join("nodes/chr")).unwrap();
    assert!(chr_meta.file_type().is_char_device());
    assert_eq!(chr_meta.rdev(), 1029);

    // Archival timestamps: utimensat stores agentfs.posix.atime/mtime and updates ctime.
    let file_path = root.join("dir/file.txt");
    set_times(&file_path, 100, 1, 200, 2);
    let meta = fs::metadata(&file_path).unwrap();
    assert_eq!(meta.atime(), 100);
    assert_eq!(meta.atime_nsec(), 1);
    assert_eq!(meta.mtime(), 200);
    assert_eq!(meta.mtime_nsec(), 2);

    // Implicit directory xattr/chmod materialization.
    let dir_path = root.join("dir");
    set_user_xattr(&dir_path, "user.dir-note", b"kept");
    assert_eq!(get_user_xattr(&dir_path, "user.dir-note"), b"kept");
    fs::set_permissions(&dir_path, fs::Permissions::from_mode(0o705)).unwrap();
    assert_eq!(
        fs::metadata(&dir_path).unwrap().permissions().mode() & 0o777,
        0o705
    );

    // Orphan attr preservation: open, unlink, fstat retains projected attrs.
    let doomed_path = root.join("doomed");
    let doomed = OpenOptions::new().read(true).open(&doomed_path).unwrap();
    let before = doomed.metadata().unwrap();
    assert_eq!(before.permissions().mode() & 0o777, 0o751);
    fs::remove_file(&doomed_path).unwrap();
    let after = doomed.metadata().unwrap();
    assert_eq!(after.permissions().mode() & 0o777, 0o751);
    assert_eq!(after.mtime(), 50);
    assert_eq!(after.mtime_nsec(), 5);
    drop(doomed);

    // Persisted attrs should be visible in the volume after unmount/flush.
    drop(_mount);
    let volume = Volume::open(&volume_path).unwrap();
    assert_eq!(
        read_attr_string(&volume, "main", "dir/file.txt", "agentfs.posix.atime").as_deref(),
        Some("100.000000001")
    );
    assert_eq!(
        read_attr_string(&volume, "main", "dir/file.txt", "agentfs.posix.mtime").as_deref(),
        Some("200.000000002")
    );
    let dir_mode = read_attr_string(&volume, "main", "dir", "agentfs.posix.mode");
    assert_eq!(dir_mode.as_deref(), Some("705"));
    let dir_xattr = read_attr_string(&volume, "main", "dir", "agentfs.xattr.user.dir-note");
    assert!(dir_xattr.is_some(), "implicit dir xattr should materialize");
}
