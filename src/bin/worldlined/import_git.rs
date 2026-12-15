//! Opt-in offline Git import for `forkweave init`.
//!
//! The daemon is not involved: this entry point opens the volume directly
//! while its exclusive writer lock is free (daemon stopped), refuses any
//! drive that is not fresh (only an empty `main` worldline), and imports
//! one committed tree with bounded `put_batch` commits. Blobs above
//! [`SMALL_BLOB_MAX`] use the engine's streaming commit path so a giant
//! blob is never materialized in memory. Every entry is validated
//! (paths, conflicts, blob sizes, symlink bound) before the first commit,
//! and the result is verified against the plan and checkpointed before
//! success is reported, so the caller can treat exit status + the JSON
//! line as the publish gate for the drive.

use agentfs::{StreamingWrite, Volume, WriteFile, WriteOptions};
use anyhow::{bail, ensure, Context, Result};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

// POSIX projection attribute keys. These must match the keys the FUSE
// projection in src/fuse.rs writes (POSIX_*_ATTR there); the library does
// not export them to this binary crate.
const POSIX_TYPE_ATTR: &str = "agentfs.posix.type";
const POSIX_MODE_ATTR: &str = "agentfs.posix.mode";
const POSIX_UID_ATTR: &str = "agentfs.posix.uid";
const POSIX_GID_ATTR: &str = "agentfs.posix.gid";

/// Maximum entries (files, symlinks, explicit dirs) in one `put_batch`.
const MAX_BATCH_ENTRIES: usize = 512;
/// Maximum summed blob bytes held by one in-memory `put_batch`.
const MAX_BATCH_BYTES: u64 = 32 * 1024 * 1024;
/// Blobs larger than this use the streaming commit path instead.
const SMALL_BLOB_MAX: u64 = 4 * 1024 * 1024;
/// Symlink targets larger than this cannot be valid path names.
const MAX_SYMLINK_BYTES: u64 = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GitKind {
    Regular,
    Executable,
    Symlink,
}

#[derive(Clone, Debug)]
struct PlanEntry {
    path: String,
    oid: String,
    kind: GitKind,
    size: u64,
}

struct Report {
    files: usize,
    dirs: usize,
    symlinks: usize,
    streamed: usize,
    bytes: u64,
    commits: u64,
    checkpoint_tx: u64,
}

/// Entry point for `worldlined import-git DRIVE_ROOT REPO COMMIT_HEX`.
pub fn run(args: Vec<OsString>) -> Result<()> {
    ensure!(
        args.len() == 3,
        "usage: worldlined import-git DRIVE_ROOT REPO COMMIT_HEX"
    );
    let commit = args[2].to_str().context("commit must be UTF-8 hex")?;
    let report = run_git_import(
        PathBuf::from(args[0].clone()),
        PathBuf::from(args[1].clone()),
        commit,
    )?;
    println!(
        "{}",
        json!({
            "files": report.files,
            "dirs": report.dirs,
            "symlinks": report.symlinks,
            "streamed": report.streamed,
            "bytes": report.bytes,
            "commits": report.commits,
            "checkpoint_tx": report.checkpoint_tx,
        })
    );
    Ok(())
}

pub(crate) fn run_git_import(
    drive_root_arg: impl AsRef<Path>,
    repo_arg: impl AsRef<Path>,
    commit_arg: &str,
) -> Result<Report> {
    let drive_root = drive_root_arg
        .as_ref()
        .canonicalize()
        .context("drive root")?;
    ensure!(drive_root.is_dir(), "drive root is not a directory");
    let meta = drive_root.metadata()?;
    ensure!(
        meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "expected owner-only drive directory"
    );
    let volume_root = drive_root.join("volume");
    ensure!(volume_root.is_dir(), "drive volume is missing");
    // The writer lock taken by Volume::open below is the real exclusion,
    // but a live engine socket gives a clearer refusal than VolumeLocked.
    if UnixStream::connect(drive_root.join("engine.sock")).is_ok() {
        bail!("engine appears to be running; stop it before offline import");
    }
    let repo = repo_arg.as_ref().canonicalize().context("repository")?;
    ensure!(repo.is_dir(), "repository is not a directory");
    let commit = validate_oid(commit_arg, "commit")?;

    // Exclusive writer: fails while a daemon owns the volume.
    let volume =
        Volume::open(&volume_root).context("open fresh volume (daemon must be stopped)")?;
    let worldlines = volume.worldlines();
    ensure!(
        worldlines.len() == 1 && worldlines[0] == "main",
        "offline import requires a fresh drive with only the main worldline"
    );
    ensure!(
        volume.list("main", "/")?.is_empty(),
        "offline import requires an empty main worldline"
    );

    // Plan and validate everything before the first commit.
    let mut entries = list_tree(&repo, &commit)?;
    let dirs = validate_plan(&entries)?;
    fill_sizes(&repo, &mut entries)?;
    let expected = expected_map(&entries, &dirs);

    let mut importer = BulkImporter::new(&volume, CatFile::spawn(&repo)?);
    let mut files = 0usize;
    let mut symlinks = 0usize;
    let mut bytes = 0u64;
    for entry in &entries {
        importer.import_entry(entry)?;
        files += 1;
        bytes += entry.size;
        if entry.kind == GitKind::Symlink {
            symlinks += 1;
        }
    }
    importer.flush()?;
    let commits = importer.commits;
    let streamed = importer.streamed;
    importer.cat.finish()?;
    drop(importer);

    verify(&volume, &expected)?;
    let checkpoint_tx = volume.checkpoint()?;
    Ok(Report {
        files,
        dirs: dirs.len(),
        symlinks,
        streamed,
        bytes,
        commits,
        checkpoint_tx,
    })
}

fn validate_oid(text: &str, what: &str) -> Result<String> {
    ensure!(
        (text.len() == 40 || text.len() == 64) && text.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid {what} object id"
    );
    Ok(text.to_ascii_lowercase())
}

fn validate_git_path(path: &str) -> Result<()> {
    ensure!(!path.is_empty(), "empty Git path");
    for component in path.split('/') {
        ensure!(
            !component.is_empty()
                && component != "."
                && component != ".."
                && !component.contains('\0')
                && !component.eq_ignore_ascii_case(".git"),
            "invalid Git path {path:?}"
        );
    }
    Ok(())
}

fn ancestors(path: &str) -> Vec<String> {
    path.match_indices('/')
        .map(|(index, _)| path[..index].to_string())
        .collect()
}

/// Validate every path and file/dir conflict; return all parent dirs.
fn validate_plan(entries: &[PlanEntry]) -> Result<BTreeSet<String>> {
    let mut paths = BTreeSet::new();
    for entry in entries {
        validate_git_path(&entry.path)?;
        ensure!(
            paths.insert(entry.path.clone()),
            "duplicate Git path {}",
            entry.path
        );
    }
    let mut dirs = BTreeSet::new();
    for entry in entries {
        for ancestor in ancestors(&entry.path) {
            ensure!(
                !paths.contains(&ancestor),
                "Git path {} conflicts with file {}",
                entry.path,
                ancestor
            );
            dirs.insert(ancestor);
        }
    }
    Ok(dirs)
}

fn git_command(repo: &Path) -> Command {
    let mut command = Command::new("git");
    // --no-replace-objects: import the exact committed bytes for the oid,
    // never a replace-ref substitute.
    command.arg("--no-replace-objects").arg("-C").arg(repo);
    for (key, value) in std::env::vars_os() {
        if !key.to_string_lossy().starts_with("GIT_") {
            command.env(&key, &value);
        }
    }
    command
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    command
}

/// A git child that is killed and reaped if dropped on an error path.
struct GitChild(Child);

impl GitChild {
    fn wait_success(&mut self) -> Result<()> {
        let status = self.0.wait()?;
        ensure!(status.success(), "git exited with {status}");
        Ok(())
    }
}

impl Drop for GitChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn list_tree(repo: &Path, commit: &str) -> Result<Vec<PlanEntry>> {
    let mut command = git_command(repo);
    command
        .arg("ls-tree")
        .arg("-rz")
        .arg("-r")
        .arg("--full-tree")
        .arg(commit);
    let mut child = GitChild(command.spawn().context("spawn git ls-tree")?);
    let stdout = child.0.stdout.take().context("git ls-tree stdout")?;
    let mut reader = BufReader::with_capacity(64 * 1024, stdout);
    let mut entries = Vec::new();
    let mut record = Vec::new();
    loop {
        record.clear();
        if reader.read_until(0, &mut record)? == 0 {
            break;
        }
        ensure!(record.last() == Some(&0), "truncated git ls-tree output");
        record.pop();
        ensure!(!record.is_empty(), "empty git ls-tree entry");
        let tab = record
            .iter()
            .position(|byte| *byte == b'\t')
            .context("malformed git ls-tree entry")?;
        let header = std::str::from_utf8(&record[..tab]).context("non-UTF-8 git ls-tree header")?;
        let mut fields = header.split_ascii_whitespace();
        let mode = fields.next().context("malformed git ls-tree entry")?;
        let kind = fields.next().context("malformed git ls-tree entry")?;
        let oid = fields.next().context("malformed git ls-tree entry")?;
        ensure!(fields.next().is_none(), "malformed git ls-tree entry");
        let path = String::from_utf8(record[tab + 1..].to_vec()).map_err(|error| {
            anyhow::anyhow!(
                "non-UTF-8 Git path in tree: {}",
                String::from_utf8_lossy(&error.into_bytes())
            )
        })?;
        let git_kind = match (mode, kind) {
            ("100644", "blob") => GitKind::Regular,
            ("100755", "blob") => GitKind::Executable,
            ("120000", "blob") => GitKind::Symlink,
            ("160000", "commit") => {
                bail!("unsupported Git entry {path} (submodules require separate drives)")
            }
            _ => bail!("unsupported Git entry {mode} {kind} {path}"),
        };
        entries.push(PlanEntry {
            path,
            oid: validate_oid(oid, "tree entry")?,
            kind: git_kind,
            size: 0,
        });
    }
    drop(reader);
    child.wait_success()?;
    Ok(entries)
}

/// Resolve every blob size up front so symlink bounds and batch/stream
/// classification are known before any commit is made.
fn fill_sizes(repo: &Path, entries: &mut [PlanEntry]) -> Result<()> {
    let mut command = git_command(repo);
    command.arg("cat-file").arg("--batch-check");
    command.stdin(Stdio::piped());
    let mut child = GitChild(command.spawn().context("spawn git cat-file")?);
    let mut stdin = child.0.stdin.take().context("git cat-file stdin")?;
    let stdout = child.0.stdout.take().context("git cat-file stdout")?;
    let mut reader = BufReader::with_capacity(64 * 1024, stdout);
    for entry in entries.iter_mut() {
        writeln!(stdin, "{}", entry.oid)?;
        stdin.flush()?;
        let mut line = String::new();
        ensure!(
            reader.read_line(&mut line)? > 0,
            "truncated git cat-file response for {}",
            entry.path
        );
        ensure!(
            line.ends_with('\n'),
            "unterminated git cat-file response for {}",
            entry.path
        );
        let mut fields = line.split_whitespace();
        let oid = fields.next().context("malformed git cat-file response")?;
        let kind = fields.next().context("malformed git cat-file response")?;
        let size = fields.next().context("malformed git cat-file response")?;
        ensure!(
            fields.next().is_none() && oid == entry.oid && kind == "blob",
            "unexpected git cat-file response for {}",
            entry.path
        );
        entry.size = size
            .parse::<u64>()
            .with_context(|| format!("invalid blob size for {}", entry.path))?;
        if entry.kind == GitKind::Symlink {
            ensure!(
                entry.size <= MAX_SYMLINK_BYTES,
                "oversized symlink {} ({} bytes)",
                entry.path,
                entry.size
            );
        }
    }
    drop(reader);
    drop(stdin);
    child.wait_success()
}

fn posix_attrs(kind: Option<&str>, mode: &str) -> BTreeMap<String, String> {
    let mut attrs = BTreeMap::new();
    if let Some(kind) = kind {
        attrs.insert(POSIX_TYPE_ATTR.to_string(), kind.to_string());
    }
    attrs.insert(POSIX_MODE_ATTR.to_string(), mode.to_string());
    attrs.insert(
        POSIX_UID_ATTR.to_string(),
        unsafe { libc::geteuid() }.to_string(),
    );
    attrs.insert(
        POSIX_GID_ATTR.to_string(),
        unsafe { libc::getegid() }.to_string(),
    );
    attrs
}

fn entry_attrs(entry: &PlanEntry) -> BTreeMap<String, String> {
    match entry.kind {
        GitKind::Regular => posix_attrs(None, "644"),
        GitKind::Executable => posix_attrs(None, "755"),
        GitKind::Symlink => posix_attrs(Some("symlink"), "777"),
    }
}

fn dir_attrs() -> BTreeMap<String, String> {
    posix_attrs(Some("dir"), "755")
}

struct Expected {
    size: u64,
    attrs: BTreeMap<String, String>,
}

fn expected_map(entries: &[PlanEntry], dirs: &BTreeSet<String>) -> BTreeMap<String, Expected> {
    let mut expected = BTreeMap::new();
    for dir in dirs {
        expected.insert(
            dir.clone(),
            Expected {
                size: 0,
                attrs: dir_attrs(),
            },
        );
    }
    for entry in entries {
        expected.insert(
            entry.path.clone(),
            Expected {
                size: entry.size,
                attrs: entry_attrs(entry),
            },
        );
    }
    expected
}

fn verify(volume: &Volume, expected: &BTreeMap<String, Expected>) -> Result<()> {
    let actual = volume.list("main", "/")?;
    ensure!(
        actual.len() == expected.len(),
        "import verification count mismatch: {} entries in volume, {} planned",
        actual.len(),
        expected.len()
    );
    for file in &actual {
        let want = expected
            .get(&file.path)
            .with_context(|| format!("unexpected imported path {}", file.path))?;
        ensure!(
            want.size == file.size && want.attrs == file.attrs,
            "import verification mismatch for {}: planned size {} attrs {:?}, found size {} attrs {:?}",
            file.path,
            want.size,
            want.attrs,
            file.size,
            file.attrs
        );
    }
    Ok(())
}

/// Sequential `git cat-file --batch` client. Requests are issued and
/// fully consumed one blob at a time, in plan order.
struct CatFile {
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    child: GitChild,
}

impl CatFile {
    fn spawn(repo: &Path) -> Result<Self> {
        let mut command = git_command(repo);
        command.arg("cat-file").arg("--batch");
        command.stdin(Stdio::piped());
        let mut child = GitChild(command.spawn().context("spawn git cat-file")?);
        let stdin = child.0.stdin.take().context("git cat-file stdin")?;
        let stdout = child.0.stdout.take().context("git cat-file stdout")?;
        Ok(Self {
            stdin: Some(stdin),
            stdout: BufReader::with_capacity(64 * 1024, stdout),
            child,
        })
    }

    fn begin_blob(&mut self, oid: &str, expected_size: u64) -> Result<()> {
        let stdin = self.stdin.as_mut().context("git cat-file stdin closed")?;
        writeln!(stdin, "{oid}")?;
        stdin.flush()?;
        let mut line = String::new();
        ensure!(
            self.stdout.read_line(&mut line)? > 0,
            "truncated git cat-file response for {oid}"
        );
        ensure!(
            line.ends_with('\n'),
            "unterminated git cat-file response for {oid}"
        );
        let mut fields = line.split_whitespace();
        let found_oid = fields.next().context("malformed git cat-file response")?;
        let kind = fields.next().context("malformed git cat-file response")?;
        let size = fields.next().context("malformed git cat-file response")?;
        let size: u64 = size
            .parse()
            .with_context(|| format!("invalid blob size for {oid}"))?;
        ensure!(
            fields.next().is_none() && found_oid == oid && kind == "blob",
            "unexpected git cat-file response for {oid}"
        );
        ensure!(
            size == expected_size,
            "git cat-file size mismatch for {oid}: header {size}, expected {expected_size}"
        );
        Ok(())
    }

    fn finish_blob(&mut self) -> Result<()> {
        let mut trailer = [0u8; 1];
        self.stdout.read_exact(&mut trailer)?;
        ensure!(trailer == [b'\n'], "invalid git cat-file trailer");
        Ok(())
    }

    /// Read one whole small blob; callers keep `size` at or below
    /// [`SMALL_BLOB_MAX`] (symlinks are further bounded in planning).
    fn read_blob(&mut self, oid: &str, size: u64) -> Result<Vec<u8>> {
        ensure!(size <= SMALL_BLOB_MAX, "blob {oid} too large to read whole");
        self.begin_blob(oid, size)?;
        let mut data = vec![0u8; size as usize];
        self.stdout.read_exact(&mut data)?;
        self.finish_blob()?;
        Ok(data)
    }

    fn finish(&mut self) -> Result<()> {
        self.stdin = None;
        self.child.wait_success()
    }
}

/// Reader for one streamed blob: issues the cat-file request on first
/// read, serves exactly the announced bytes, then consumes the trailer
/// before reporting EOF so the next request starts at a clean boundary.
struct BlobReader<'a> {
    cat: &'a mut CatFile,
    oid: String,
    remaining: u64,
    started: bool,
    finished: bool,
}

impl<'a> BlobReader<'a> {
    fn new(cat: &'a mut CatFile, oid: &str, size: u64) -> Self {
        Self {
            cat,
            oid: oid.to_string(),
            remaining: size,
            started: false,
            finished: false,
        }
    }
}

fn io_error(error: anyhow::Error) -> io::Error {
    io::Error::other(format!("{error:#}"))
}

impl Read for BlobReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.finished {
            return Ok(0);
        }
        if !self.started {
            // remaining still holds the full announced size here.
            self.cat
                .begin_blob(&self.oid, self.remaining)
                .map_err(io_error)?;
            self.started = true;
        }
        if self.remaining == 0 {
            self.cat.finish_blob().map_err(io_error)?;
            self.finished = true;
            return Ok(0);
        }
        if buf.is_empty() {
            return Ok(0);
        }
        let want = if self.remaining < buf.len() as u64 {
            self.remaining as usize
        } else {
            buf.len()
        };
        let read = self.cat.stdout.read(&mut buf[..want])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated git blob",
            ));
        }
        self.remaining -= read as u64;
        Ok(read)
    }
}

struct BulkImporter<'a> {
    volume: &'a Volume,
    cat: CatFile,
    pending: Vec<WriteFile>,
    pending_bytes: u64,
    emitted_dirs: BTreeSet<String>,
    commits: u64,
    streamed: usize,
}

impl<'a> BulkImporter<'a> {
    fn new(volume: &'a Volume, cat: CatFile) -> Self {
        Self {
            volume,
            cat,
            pending: Vec::new(),
            pending_bytes: 0,
            emitted_dirs: BTreeSet::new(),
            commits: 0,
            streamed: 0,
        }
    }

    fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let writes = std::mem::take(&mut self.pending);
        // Default WriteOptions: DataAndJournal durability, never weakened.
        self.volume.put_batch("main", writes)?;
        self.pending_bytes = 0;
        self.commits += 1;
        Ok(())
    }

    fn reserve_batch(&mut self, bytes: u64) -> Result<()> {
        if !self.pending.is_empty()
            && (self.pending.len() >= MAX_BATCH_ENTRIES
                || self.pending_bytes.saturating_add(bytes) > MAX_BATCH_BYTES)
        {
            self.flush()?;
        }
        Ok(())
    }

    fn queue_dir(&mut self, dir: &str) -> Result<()> {
        if !self.emitted_dirs.insert(dir.to_string()) {
            return Ok(());
        }
        self.reserve_batch(0)?;
        let mut write = WriteFile::new(dir.to_string(), Vec::new());
        write.attrs = dir_attrs();
        self.pending.push(write);
        Ok(())
    }

    fn queue_write(&mut self, write: WriteFile) -> Result<()> {
        let bytes = write.data.len() as u64;
        self.reserve_batch(bytes)?;
        self.pending.push(write);
        self.pending_bytes += bytes;
        Ok(())
    }

    fn import_entry(&mut self, entry: &PlanEntry) -> Result<()> {
        for ancestor in ancestors(&entry.path) {
            self.queue_dir(&ancestor)?;
        }
        if entry.kind == GitKind::Symlink {
            let data = self.cat.read_blob(&entry.oid, entry.size)?;
            let mut write = WriteFile::new(entry.path.clone(), data);
            write.attrs = entry_attrs(entry);
            self.queue_write(write)?;
        } else if entry.size <= SMALL_BLOB_MAX {
            let data = self.cat.read_blob(&entry.oid, entry.size)?;
            let mut write = WriteFile::new(entry.path.clone(), data);
            write.attrs = entry_attrs(entry);
            self.queue_write(write)?;
        } else {
            self.flush()?;
            {
                let mut reader = BlobReader::new(&mut self.cat, &entry.oid, entry.size);
                let mut write = StreamingWrite::new(entry.path.clone(), &mut reader);
                write.attrs = entry_attrs(entry);
                self.volume.commit_streaming_batch_with_options(
                    "main",
                    vec![write],
                    Vec::new(),
                    WriteOptions::default(),
                )?;
            }
            self.commits += 1;
            self.streamed += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    fn git(repo: &Path, args: &[&str]) {
        let mut command = Command::new("git");
        command.arg("-C").arg(repo);
        command.args(args).stdin(Stdio::null());
        let output = command.output().expect("run git");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn head(repo: &Path) -> String {
        let output = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(["rev-parse", "HEAD"])
            .output()
            .expect("run git rev-parse");
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn fresh_drive(parent: &Path) -> PathBuf {
        let drive = parent.join("drive");
        std::fs::create_dir(&drive).expect("create drive dir");
        std::fs::set_permissions(&drive, std::fs::Permissions::from_mode(0o700))
            .expect("set drive permissions");
        // The returned Volume is dropped here, releasing the writer lock.
        let _volume_handle = Volume::create(drive.join("volume")).expect("create volume");
        drive
    }

    #[test]
    fn git_path_validation_rejects_internal_and_escaping_paths() {
        for bad in [
            "",
            "/absolute",
            "a//b",
            "a/",
            "a/./b",
            "a/../b",
            "..",
            ".git/config",
            "a/.GIT/config",
        ] {
            assert!(validate_git_path(bad).is_err(), "accepted {bad:?}");
        }
        for good in ["a", "a/b.txt", ".gitignore", "a/.gitignore", "a.b/c"] {
            assert!(validate_git_path(good).is_ok(), "rejected {good:?}");
        }
    }

    #[test]
    fn offline_import_preserves_bytes_modes_symlink_dirs_and_streams_large() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q"]);

        let binary = vec![0u8, 1, 0, 255, b'a', b'\n', 0];
        let nested = repo.join("a/b");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("binary.bin"), &binary).unwrap();
        let script = repo.join("script");
        std::fs::write(&script, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(repo.join("empty"), b"").unwrap();
        let large_len = SMALL_BLOB_MAX as usize + 12345;
        let large: Vec<u8> = (0..large_len).map(|i| (i % 251) as u8).collect();
        std::fs::write(repo.join("large.bin"), &large).unwrap();
        symlink("a/b/binary.bin", repo.join("link")).unwrap();
        symlink("../script", nested.join("uplink")).unwrap();
        git(&repo, &["add", "."]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Worldline Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-qm",
                "base",
            ],
        );
        let commit = head(&repo);

        let drive = fresh_drive(temp.path());
        let report = run_git_import(&drive, &repo, &commit).expect("offline import");
        assert_eq!(report.files, 6);
        assert_eq!(report.symlinks, 2);
        assert_eq!(report.streamed, 1);
        assert_eq!(report.dirs, 2);

        let volume = Volume::open_read_only(drive.join("volume")).unwrap();
        assert_eq!(volume.get("main", "a/b/binary.bin").unwrap(), binary);
        assert_eq!(volume.get("main", "large.bin").unwrap(), large);
        assert!(volume.get("main", "empty").unwrap().is_empty());
        assert_eq!(
            volume.get("main", "link").unwrap(),
            b"a/b/binary.bin".to_vec()
        );
        assert_eq!(
            volume.get("main", "a/b/uplink").unwrap(),
            b"../script".to_vec()
        );

        let dir = volume.stat("main", "a").unwrap();
        assert_eq!(dir.attrs[POSIX_TYPE_ATTR], "dir");
        assert_eq!(dir.attrs[POSIX_MODE_ATTR], "755");
        let nested_dir = volume.stat("main", "a/b").unwrap();
        assert_eq!(nested_dir.attrs[POSIX_TYPE_ATTR], "dir");

        let file = volume.stat("main", "a/b/binary.bin").unwrap();
        assert_eq!(file.attrs[POSIX_MODE_ATTR], "644");
        assert!(!file.attrs.contains_key(POSIX_TYPE_ATTR));
        let script = volume.stat("main", "script").unwrap();
        assert_eq!(script.attrs[POSIX_MODE_ATTR], "755");
        let link = volume.stat("main", "link").unwrap();
        assert_eq!(link.attrs[POSIX_TYPE_ATTR], "symlink");
        assert_eq!(link.attrs[POSIX_MODE_ATTR], "777");
    }

    #[test]
    fn offline_import_refuses_nonfresh_drive_without_changes() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q"]);
        std::fs::write(repo.join("a"), b"one").unwrap();
        git(&repo, &["add", "."]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Worldline Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-qm",
                "base",
            ],
        );
        let commit = head(&repo);
        let drive = fresh_drive(temp.path());
        run_git_import(&drive, &repo, &commit).expect("first import");

        let before: Vec<(String, u64)> = {
            let volume = Volume::open_read_only(drive.join("volume")).unwrap();
            volume
                .list("main", "/")
                .unwrap()
                .into_iter()
                .map(|file| (file.path, file.size))
                .collect()
        };
        assert!(
            run_git_import(&drive, &repo, &commit).is_err(),
            "second import into a populated drive must fail"
        );
        let after: Vec<(String, u64)> = {
            let volume = Volume::open_read_only(drive.join("volume")).unwrap();
            volume
                .list("main", "/")
                .unwrap()
                .into_iter()
                .map(|file| (file.path, file.size))
                .collect()
        };
        assert_eq!(before, after);
    }

    #[test]
    fn offline_import_bad_commit_leaves_fresh_drive_empty() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q"]);
        let drive = fresh_drive(temp.path());
        let missing = "0".repeat(40);
        assert!(run_git_import(&drive, &repo, &missing).is_err());
        let volume = Volume::open_read_only(drive.join("volume")).unwrap();
        assert!(volume.list("main", "/").unwrap().is_empty());
    }
}
