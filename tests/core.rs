use banyan::{
    volume_identity_at, Capability, DiffKind, Durability, Error, MergePreference, QueryFilter,
    ReplicationCoordinator, Volume, WriteFile, WriteOptions, VOLUME_ID_FILE,
};
use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn new_volume() -> (TempDir, Volume) {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).expect("create volume");
    (temp, volume)
}

#[test]
fn sparse_diff_preserves_order_direction_and_payload_semantics() {
    let (_dir, v) = new_volume();
    let files = (0..1024)
        .map(|i| WriteFile::new(format!("f{i:04}"), vec![1]))
        .collect();
    v.put_batch("main", files).unwrap();
    v.fork("main", "trial").unwrap();
    assert!(v.diff("main", "trial").unwrap().is_empty());
    v.put("trial", "f0512", vec![2, 3]).unwrap();
    v.put("trial", "f0513", vec![1]).unwrap();
    v.put("trial", "a", vec![4]).unwrap();
    v.delete_batch("trial", &["f1023".into()]).unwrap();
    let changes = v.diff("main", "trial").unwrap();
    assert_eq!(changes.len(), 3);
    assert_eq!(changes[0].path, "a");
    assert_eq!(changes[0].kind, DiffKind::Added);
    assert_eq!(changes[1].path, "f0512");
    assert_eq!(changes[1].kind, DiffKind::Modified);
    assert_eq!(changes[1].left_size, Some(1));
    assert_eq!(changes[1].right_size, Some(2));
    assert_eq!(changes[2].path, "f1023");
    assert_eq!(changes[2].kind, DiffKind::Removed);
    let reverse = v.diff("trial", "main").unwrap();
    assert_eq!(reverse[0].kind, DiffKind::Removed);
    assert_eq!(reverse[2].kind, DiffKind::Added);
}

fn copy_dir_recursive(source: &Path, destination: &Path) {
    std::fs::create_dir(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn immutable_v1_volume_fixture_remains_readable() {
    // Frozen compatibility fixtures predate the Banyan rename: their stored
    // plaintext is historical and must not be regenerated, so the expected
    // payload keeps the original AgentFS text.
    const PAYLOAD: &[u8] = b"AgentFS format v1 compatibility fixture.\n";
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/volume-v1");
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("volume-v1");
    copy_dir_recursive(&fixture, &root);
    // Restore the secret-key custody mode (0600) git cannot record — see the
    // v2 WAL fixture test.
    std::fs::set_permissions(
        root.join("capability.key"),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .expect("chmod fixture capability.key");

    // The fixture carries the pre-rename marker exactly as v0.1.x releases
    // wrote it: field volumes are never rewritten, so the compatibility
    // regression must exercise the legacy bytes, not the current marker.
    assert_eq!(
        std::fs::read(root.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n"
    );
    assert!(
        std::fs::read_to_string(root.join("volume.id"))
            .unwrap()
            .starts_with("agentfs-volume-id-v1:"),
        "fixture must exercise the pre-rename lineage identity prefix"
    );
    let volume = Volume::open(&root).expect("open v1 compatibility fixture");
    assert_eq!(volume.head_tx(), 1);
    assert_eq!(volume.get("main", "compatibility/v1.txt").unwrap(), PAYLOAD);
    let report = volume.verify().expect("verify v1 fixture chunks");
    assert_eq!(report.files_checked, 1);
    assert_eq!(report.bytes_checked, PAYLOAD.len() as u64);
    assert_eq!(report.bad_chunks, 0);
    assert_eq!(
        std::fs::read(root.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n",
        "writable open and verify must not rewrite the legacy volume marker"
    );

    // The frozen journal itself must replay too: without manifests the
    // open cannot shortcut through the checkpoint and must deserialize
    // the v1 journal events.
    let journal_only = temp.path().join("volume-v1-journal-only");
    copy_dir_recursive(&fixture, &journal_only);
    std::fs::remove_dir_all(journal_only.join("manifests")).unwrap();
    let replayed = Volume::open_read_only(&journal_only).expect("open v1 fixture without manifest");
    assert_eq!(replayed.head_tx(), 1);
    assert_eq!(
        replayed.get("main", "compatibility/v1.txt").unwrap(),
        PAYLOAD
    );
    assert_eq!(
        std::fs::read(journal_only.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n",
        "read-only journal replay must not rewrite the legacy volume marker"
    );
}

#[test]
fn immutable_v2_wal_fixture_remains_readable() {
    // Frozen compatibility fixtures predate the Banyan rename: their stored
    // plaintext is historical and must not be regenerated, so the expected
    // payload keeps the original AgentFS text.
    const PAYLOAD: &[u8] = b"AgentFS N8 WAL format v2 fixture.\n";
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/volume-v2-wal");
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("volume-v2-wal");
    copy_dir_recursive(&fixture, &root);
    // git cannot record the secret-key custody mode (0600) the fixture was
    // generated with — restore it on the copy or doctor's capability check
    // correctly reports unhealthy.
    std::fs::set_permissions(
        root.join("capability.key"),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .expect("chmod fixture capability.key");

    // The fixture's only committed transaction lives in the WAL stream: a v1
    // scan sees just the frozen genesis segment while the anchor records the
    // combined newest id, which is what refuses an old binary loudly.
    assert_eq!(newest_v1_journal_id(&root), 1);
    let anchor: u64 = std::fs::read_to_string(root.join("journal").join("journal.anchor"))
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(anchor, 2);

    let volume = Volume::open_read_only(&root).expect("open v2 WAL fixture");
    assert_eq!(volume.head_tx(), 1);
    assert_eq!(volume.get("main", "compatibility/v2.txt").unwrap(), PAYLOAD);
    let report = volume.verify().expect("verify v2 fixture");
    assert_eq!(report.files_checked, 1);
    assert_eq!(report.bad_chunks, 0);
    assert!(report.chunks_checked >= 1, "payload verified from journal2");
    assert!(volume.doctor().unwrap().healthy);
}

fn cloned_empty_volumes(temp: &TempDir) -> (Volume, Volume) {
    let source_root = temp.path().join("source");
    let replica_root = temp.path().join("replica");
    drop(Volume::create(&source_root).unwrap());
    copy_dir_recursive(&source_root, &replica_root);
    (
        Volume::open(&source_root).unwrap(),
        Volume::open(&replica_root).unwrap(),
    )
}

#[test]
fn volume_identity_created_persistent_and_reported() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    let identity = volume
        .volume_identity()
        .expect("new volume identity")
        .to_string();
    assert_eq!(identity.len(), 64);
    assert!(identity
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    assert_eq!(
        volume_identity_at(&root).unwrap().as_deref(),
        Some(identity.as_str())
    );
    assert_eq!(
        volume.doctor().unwrap().volume_identity.as_deref(),
        Some(identity.as_str())
    );
    drop(volume);
    let reopened = Volume::open_read_only(&root).unwrap();
    assert_eq!(
        reopened.volume_identity().as_deref(),
        Some(identity.as_str())
    );
}

#[test]
fn malformed_volume_identity_fails_closed() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    drop(volume);
    std::fs::write(root.join(VOLUME_ID_FILE), b"banyan-volume-id-v1:nothex\n").unwrap();
    assert!(Volume::open_read_only(&root).is_err());
    assert!(volume_identity_at(&root).is_err());
    std::fs::remove_file(root.join(VOLUME_ID_FILE)).unwrap();
    std::os::unix::fs::symlink("/etc/passwd", root.join(VOLUME_ID_FILE)).unwrap();
    assert!(Volume::open_read_only(&root).is_err());
}

#[test]
fn legacy_volume_identity_requires_explicit_adoption() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    drop(volume);
    std::fs::remove_file(root.join(VOLUME_ID_FILE)).unwrap();
    let read_only = Volume::open_read_only(&root).unwrap();
    assert_eq!(read_only.volume_identity(), None);
    drop(read_only);
    let writable = Volume::open(&root).unwrap();
    assert_eq!(writable.volume_identity(), None);
    let identity = writable.adopt_volume_identity().unwrap();
    assert_eq!(writable.adopt_volume_identity().unwrap(), identity);
    assert_eq!(
        writable.volume_identity().as_deref(),
        Some(identity.as_str())
    );
    assert_eq!(
        volume_identity_at(&root).unwrap().as_deref(),
        Some(identity.as_str())
    );
}

#[test]
fn backup_propagates_identity_and_refuses_cross_lineage_destination() {
    let (temp, volume) = new_volume();
    volume.put("main", "data.txt", b"lineage".to_vec()).unwrap();
    let identity = volume.volume_identity().unwrap();
    let backup = temp.path().join("backup");
    volume.backup_to(&backup).unwrap();
    assert_eq!(
        volume_identity_at(&backup).unwrap().as_deref(),
        Some(identity.as_str())
    );

    let other_root = temp.path().join("other");
    let other = Volume::create(&other_root).unwrap();
    assert_ne!(other.volume_identity().as_deref(), Some(identity.as_str()));
    assert!(volume.backup_to(&other_root).is_err());
}

#[cfg(unix)]
#[test]
fn backup_rejects_symlink_aliases_of_source_volume() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("volume");
    let alias = temp.path().join("volume-alias");
    let volume = Volume::create(&source).unwrap();
    volume.put("main", "data", b"fixture".to_vec()).unwrap();
    symlink(&source, &alias).unwrap();

    assert!(volume.backup_to(&alias).is_err());
    assert!(volume.backup_to(alias.join("nested-backup")).is_err());
    assert!(!source.join("nested-backup").exists());
    drop(volume);

    // Opening through the alias must not make the real source path appear to
    // be an independent backup destination either.
    let aliased_volume = Volume::open(&alias).unwrap();
    assert!(aliased_volume.backup_to(&source).is_err());
}

#[cfg(unix)]
#[test]
fn backup_rejects_symlink_parent_aliases_with_dotdot() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("real/volume");
    let volume = Volume::create(&source).unwrap();
    std::fs::create_dir_all(source.join("subdir")).unwrap();
    let alias = temp.path().join("alias");
    symlink(source.join("subdir"), &alias).unwrap();

    // The kernel resolves alias first, then applies `..`, so this path points
    // back into the source volume. Lexically removing `alias/..` would miss it.
    let destination = alias.join("../nested-backup");
    assert!(volume.backup_to(&destination).is_err());
    assert!(!source.join("nested-backup").exists());
}

#[test]
fn promotion_refuses_cross_lineage_replica() {
    let (temp, volume) = new_volume();
    volume.put("main", "data.txt", b"lineage".to_vec()).unwrap();
    let replica = temp.path().join("replica");
    volume.replicate_to(&replica).unwrap();
    drop(volume);

    let other_root = temp.path().join("other");
    let other = Volume::create(&other_root).unwrap();
    let other_identity = other.volume_identity().unwrap();
    drop(other);
    std::fs::write(
        replica.join(VOLUME_ID_FILE),
        format!("banyan-volume-id-v1:{other_identity}\n"),
    )
    .unwrap();
    assert!(Volume::promote_replica(temp.path().join("volume"), &replica).is_err());
}

#[test]
fn put_get_and_reopen() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "notes/hello.txt", b"hello agents".to_vec())
        .expect("put");
    assert_eq!(
        volume.get("main", "notes/hello.txt").expect("get"),
        b"hello agents"
    );
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    assert_eq!(
        reopened
            .get("main", "notes/hello.txt")
            .expect("get after reopen"),
        b"hello agents"
    );
}

#[test]
fn readers_observe_consistent_snapshots_during_overwrites() {
    let (_temp, volume) = new_volume();
    let volume = std::sync::Arc::new(volume);
    let content_a = vec![b'a'; 4096];
    let content_b = vec![b'b'; 4096];
    volume
        .put("main", "file.bin", content_a.clone())
        .expect("seed put");
    let stop = std::sync::atomic::AtomicBool::new(false);
    let (writer_a, writer_b) = (content_a.clone(), content_b.clone());
    std::thread::scope(|scope| {
        let writer = {
            let volume = volume.clone();
            let stop = &stop;
            scope.spawn(move || {
                for iteration in 0..60 {
                    let content = if iteration % 2 == 0 {
                        writer_b.clone()
                    } else {
                        writer_a.clone()
                    };
                    volume
                        .put("main", "file.bin", content)
                        .expect("overwrite put");
                }
                stop.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };
        let mut readers = Vec::new();
        for _ in 0..3 {
            let volume = volume.clone();
            let stop = &stop;
            let content_a = &content_a;
            let content_b = &content_b;
            readers.push(scope.spawn(move || {
                for _ in 0..5_000 {
                    if stop.load(std::sync::atomic::Ordering::SeqCst) {
                        break;
                    }
                    let got = volume.get("main", "file.bin").expect("get during writes");
                    assert!(
                        got == *content_a || got == *content_b,
                        "reader observed torn content ({} bytes)",
                        got.len()
                    );
                    let ranged = volume
                        .read_range("main", "file.bin", 0, 4096)
                        .expect("read_range during writes");
                    assert!(ranged == *content_a || ranged == *content_b);
                    assert_eq!(volume.stat("main", "file.bin").expect("stat").size, 4096);
                }
            }));
        }
        writer.join().expect("writer thread");
        for reader in readers {
            reader.join().expect("reader thread");
        }
    });
}

#[test]
fn duplicate_content_is_stored_once() {
    let (_temp, volume) = new_volume();
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("a.bin", b"same bytes".to_vec()),
                WriteFile::new("b.bin", b"same bytes".to_vec()),
            ],
        )
        .expect("batch");
    let stats = volume.stats("main").expect("stats");
    assert_eq!(stats.unique_chunks, 1);
    assert_eq!(volume.get("main", "a.bin").expect("a"), b"same bytes");
    assert_eq!(volume.get("main", "b.bin").expect("b"), b"same bytes");
}

#[test]
fn large_file_roundtrip_and_range_read() {
    let (_temp, volume) = new_volume();
    let mut data = Vec::new();
    for index in 0..700_000u32 {
        data.extend_from_slice(&index.to_le_bytes());
    }
    volume
        .put("main", "large.bin", data.clone())
        .expect("put large");
    assert_eq!(volume.get("main", "large.bin").expect("get large"), data);
    let range = volume
        .read_range("main", "large.bin", 1_000_000, 65_536)
        .expect("range");
    assert_eq!(range, data[1_000_000..1_065_536]);
}

#[test]
fn large_shifted_files_reuse_content_defined_chunks() {
    let (_temp, volume) = new_volume();
    let mut base = vec![0u8; 3 * 1024 * 1024];
    let mut state = 0x9e3779b97f4a7c15u64;
    for byte in &mut base {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state as u8;
    }
    let insertion_at = 1536 * 1024;
    let mut shifted = Vec::with_capacity(base.len() + 7);
    shifted.extend_from_slice(&base[..insertion_at]);
    shifted.extend_from_slice(b"insert!");
    shifted.extend_from_slice(&base[insertion_at..]);

    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("base.bin", base),
                WriteFile::new("shifted.bin", shifted),
            ],
        )
        .expect("write large files");
    let stats = volume.stats("main").expect("stats");
    let logical_chunks = volume
        .stat("main", "base.bin")
        .expect("base stat")
        .chunk_count
        + volume
            .stat("main", "shifted.bin")
            .expect("shifted stat")
            .chunk_count;
    assert!(
        stats.unique_chunks < logical_chunks * 3 / 4,
        "expected substantial CDC reuse: unique={}, logical={}",
        stats.unique_chunks,
        logical_chunks
    );
}

#[test]
fn worldline_fork_is_copy_on_write() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "file.txt", b"base".to_vec())
        .expect("base");
    volume.fork("main", "experiment").expect("fork");
    volume
        .put("experiment", "file.txt", b"changed".to_vec())
        .expect("change experiment");

    assert_eq!(volume.get("main", "file.txt").expect("main"), b"base");
    assert_eq!(
        volume.get("experiment", "file.txt").expect("experiment"),
        b"changed"
    );
}

#[test]
fn merge_applies_non_conflicting_changes() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "shared.txt", b"base".to_vec())
        .expect("base");
    volume.fork("main", "experiment").expect("fork");
    volume
        .put("main", "main-only.txt", b"main".to_vec())
        .expect("main write");
    volume
        .put("experiment", "experiment-only.txt", b"experiment".to_vec())
        .expect("experiment write");

    let report = volume
        .merge("experiment", "main", MergePreference::Strict)
        .expect("merge");
    assert!(report.conflicts.is_empty());
    assert!(report.tx.is_some());
    assert_eq!(
        volume.get("main", "main-only.txt").expect("main-only"),
        b"main"
    );
    assert_eq!(
        volume
            .get("main", "experiment-only.txt")
            .expect("experiment-only"),
        b"experiment"
    );
}

#[test]
fn strict_merge_reports_conflicts_and_source_preference_resolves() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "shared.txt", b"base".to_vec())
        .expect("base");
    volume.fork("main", "experiment").expect("fork");
    volume
        .put("main", "shared.txt", b"main".to_vec())
        .expect("main write");
    volume
        .put("experiment", "shared.txt", b"experiment".to_vec())
        .expect("experiment write");

    let strict = volume
        .merge("experiment", "main", MergePreference::Strict)
        .expect("strict merge");
    assert_eq!(strict.tx, None);
    assert_eq!(strict.conflicts, vec!["shared.txt".to_string()]);
    assert_eq!(
        volume.get("main", "shared.txt").expect("unchanged"),
        b"main"
    );

    let resolved = volume
        .merge("experiment", "main", MergePreference::Source)
        .expect("preferred merge");
    assert!(resolved.tx.is_some());
    assert_eq!(
        volume.get("main", "shared.txt").expect("resolved"),
        b"experiment"
    );
}

#[test]
fn query_matches_tags_and_content() {
    let (_temp, volume) = new_volume();
    volume
        .put(
            "main",
            "docs/a.txt",
            b"the cortex lattice remembers".to_vec(),
        )
        .expect("put");
    volume
        .set_attr("main", "docs/a.txt", "kind", "note")
        .expect("tag");
    volume
        .put("main", "docs/b.bin", vec![0, 1, 2, 3])
        .expect("put binary");

    let hits = volume
        .query(
            "main",
            QueryFilter {
                path_contains: Some("docs".into()),
                tag_key: Some("kind".into()),
                tag_value: Some("note".into()),
                contains: Some(b"lattice".to_vec()),
                identifier: None,
                limit: None,
            },
        )
        .expect("query");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "docs/a.txt");
    assert!(hits[0]
        .snippet
        .as_ref()
        .expect("snippet")
        .contains("lattice"));
}

#[test]
fn historical_open_replays_to_transaction_and_is_read_only() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    let tx1 = volume
        .put("main", "file.txt", b"before".to_vec())
        .expect("tx1");
    volume
        .put("main", "file.txt", b"after".to_vec())
        .expect("tx2");
    drop(volume);

    let historical = Volume::open_at(&root, tx1).expect("open historical");
    assert!(historical.is_read_only());
    assert_eq!(
        historical.get("main", "file.txt").expect("historical get"),
        b"before"
    );
    assert!(historical
        .put("main", "blocked.txt", b"nope".to_vec())
        .is_err());

    let current = Volume::open(&root).expect("open current");
    assert_eq!(
        current.get("main", "file.txt").expect("current get"),
        b"after"
    );
}

#[test]
fn checkpoint_reopens_without_replaying_tail() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a.txt", b"a".to_vec()).expect("put a");
    volume.fork("main", "branch").expect("fork");
    volume.put("branch", "b.txt", b"b".to_vec()).expect("put b");
    let tx = volume.checkpoint().expect("checkpoint");
    assert!(tx >= 3);
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    assert_eq!(reopened.get("main", "a.txt").expect("a"), b"a");
    assert_eq!(reopened.get("branch", "b.txt").expect("b"), b"b");
    assert!(reopened.worldlines().contains(&"branch".to_string()));
}

#[test]
fn verify_checks_all_chunks() {
    let (_temp, volume) = new_volume();
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("a.txt", b"aaaa".to_vec()),
                WriteFile::new("b.txt", b"bbbb".to_vec()),
            ],
        )
        .expect("batch");
    let report = volume.verify().expect("verify");
    assert_eq!(report.chunks_checked, 2);
    assert_eq!(report.bad_chunks, 0);
}

#[test]
fn doctor_reports_undecryptable_wal_pending_chunks() {
    // A small commit rides the WAL as an inline payload instead of a slab
    // entry. On a keyless read-only open that payload stays pending and
    // cannot be decrypted; doctor must count it as a bad chunk exactly
    // like verify does, never as a vacuous pass.
    let (temp, volume) = new_volume();
    volume
        .put("main", "small.txt", b"tiny".to_vec())
        .expect("put");
    drop(volume);

    let root = temp.path().join("volume");
    std::fs::remove_file(root.join("capability.key")).expect("remove capability key");
    let keyless = Volume::open_read_only(&root).expect("keyless read-only open");
    let report = keyless.doctor().expect("doctor");
    assert_eq!(
        report.chunks_checked, 1,
        "pending WAL payload must be rehashed by doctor"
    );
    assert_eq!(
        report.bad_chunks, 1,
        "undecryptable pending payload must count as a bad chunk"
    );
    assert!(!report.healthy);
    let verify = keyless.verify().expect("verify");
    assert_eq!(verify.chunks_checked, 1);
    assert_eq!(verify.bad_chunks, 1);
}

#[test]
fn mixed_commit_is_atomic_and_single_transaction() {
    let (_temp, volume) = new_volume();
    let first = volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("keep.txt", b"old".to_vec()),
                WriteFile::new("remove.txt", b"gone".to_vec()),
            ],
        )
        .expect("initial batch");

    assert!(volume
        .commit_batch(
            "main",
            vec![WriteFile::new("side-effect.txt", b"nope".to_vec())],
            vec!["missing.txt".into()],
        )
        .is_err());
    assert!(volume.get("main", "side-effect.txt").is_err());

    let tx = volume
        .commit_batch(
            "main",
            vec![
                WriteFile::new("keep.txt", b"new".to_vec()),
                WriteFile::new("created.txt", b"created".to_vec()),
            ],
            vec!["remove.txt".into()],
        )
        .expect("mixed commit");
    assert_eq!(tx, first + 1);
    assert_eq!(volume.get("main", "keep.txt").expect("keep"), b"new");
    assert_eq!(
        volume.get("main", "created.txt").expect("created"),
        b"created"
    );
    assert!(volume.get("main", "remove.txt").is_err());
}

#[test]
fn mixed_commit_rejects_conflicting_paths_before_writing() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "file.txt", b"before".to_vec())
        .expect("put");
    let error = volume
        .commit_batch(
            "main",
            vec![WriteFile::new("file.txt", b"after".to_vec())],
            vec!["file.txt".into()],
        )
        .expect_err("conflicting batch");
    assert!(error
        .to_string()
        .contains("cannot be both upserted and deleted"));
    assert_eq!(
        volume.get("main", "file.txt").expect("unchanged"),
        b"before"
    );
}

#[test]
fn dag_stages_overlay_and_flushes_one_atomic_batch() {
    let (_temp, volume) = new_volume();
    let operations = vec![
        banyan::DagOp::Const {
            id: "hello".into(),
            text: Some("hello ".into()),
            hex: None,
        },
        banyan::DagOp::Const {
            id: "world".into(),
            text: Some("world".into()),
            hex: None,
        },
        banyan::DagOp::Write {
            id: "write-a".into(),
            path: "scratch/a.txt".into(),
            worldline: None,
            input: Some("hello".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-b".into(),
            path: "scratch/b.txt".into(),
            worldline: None,
            input: Some("world".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Read {
            id: "read-a".into(),
            path: "scratch/a.txt".into(),
            worldline: None,
            depends_on: vec!["write-a".into()],
        },
        banyan::DagOp::Read {
            id: "read-b".into(),
            path: "scratch/b.txt".into(),
            worldline: None,
            depends_on: vec!["write-b".into()],
        },
        banyan::DagOp::Concat {
            id: "combined".into(),
            inputs: vec!["read-a".into(), "read-b".into()],
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-output".into(),
            path: "out.txt".into(),
            worldline: None,
            input: Some("combined".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Delete {
            id: "delete-b".into(),
            path: "scratch/b.txt".into(),
            worldline: None,
            depends_on: vec!["read-b".into()],
        },
    ];

    let report =
        banyan::execute_dag(&volume, &operations, Default::default()).expect("execute dag");
    assert_eq!(report.transactions.len(), 1);
    assert_eq!(report.transactions[0].0, "main");
    assert_eq!(volume.get("main", "out.txt").expect("out"), b"hello world");
    assert_eq!(volume.get("main", "scratch/a.txt").expect("a"), b"hello ");
    assert!(volume.get("main", "scratch/b.txt").is_err());
}

#[test]
fn dag_fork_is_a_write_barrier_and_merge_integrates_worldlines() {
    let (_temp, volume) = new_volume();
    let operations = vec![
        banyan::DagOp::Const {
            id: "seed".into(),
            text: Some("seed".into()),
            hex: None,
        },
        banyan::DagOp::Write {
            id: "write-seed".into(),
            path: "seed.txt".into(),
            worldline: None,
            input: Some("seed".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Fork {
            id: "fork-exp".into(),
            source: "main".into(),
            target: "exp".into(),
            depends_on: vec!["write-seed".into()],
        },
        banyan::DagOp::Const {
            id: "branch-data".into(),
            text: Some("branch".into()),
            hex: None,
        },
        banyan::DagOp::Write {
            id: "write-branch".into(),
            path: "branch.txt".into(),
            worldline: Some("exp".into()),
            input: Some("branch-data".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: vec!["fork-exp".into()],
        },
        banyan::DagOp::Merge {
            id: "merge-exp".into(),
            source: "exp".into(),
            target: "main".into(),
            preference: MergePreference::Strict,
            depends_on: vec!["write-branch".into()],
        },
    ];

    let report =
        banyan::execute_dag(&volume, &operations, Default::default()).expect("execute dag");
    assert!(report
        .transactions
        .iter()
        .any(|(worldline, _)| worldline == "exp"));
    assert_eq!(volume.get("main", "seed.txt").expect("seed"), b"seed");
    assert_eq!(
        volume.get("main", "branch.txt").expect("merged branch"),
        b"branch"
    );
    assert_eq!(volume.get("exp", "seed.txt").expect("exp seed"), b"seed");
}

#[test]
fn dag_rejects_unordered_writes_to_same_path() {
    let (_temp, volume) = new_volume();
    let write = |id: &str| banyan::DagOp::Write {
        id: id.into(),
        path: "same.txt".into(),
        worldline: None,
        input: None,
        text: Some("x".into()),
        hex: None,
        attrs: Default::default(),
        provenance: Vec::new(),
        depends_on: Vec::new(),
    };
    let operations = vec![write("one"), write("two")];
    let error = banyan::execute_dag(&volume, &operations, Default::default())
        .expect_err("unordered write conflict");
    assert!(error.to_string().contains("without a dependency ordering"));
    assert!(volume.get("main", "same.txt").is_err());
}

#[test]
fn dag_rejects_unordered_read_write_same_path() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "same.txt", b"before".to_vec())
        .expect("put");
    let operations = vec![
        banyan::DagOp::Read {
            id: "read".into(),
            path: "same.txt".into(),
            worldline: None,
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write".into(),
            path: "same.txt".into(),
            worldline: None,
            input: None,
            text: Some("after".into()),
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];
    let error = banyan::execute_dag(&volume, &operations, Default::default())
        .expect_err("unordered read/write conflict");
    assert!(error.to_string().contains("without a dependency ordering"));
    assert_eq!(
        volume.get("main", "same.txt").expect("unchanged"),
        b"before"
    );
}

#[test]
fn commit_group_is_atomic_across_worldlines_and_replays() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "seed.txt", b"seed".to_vec())
        .expect("seed");
    volume.fork("main", "branch").expect("fork");

    assert!(volume
        .commit_group(vec![
            banyan::WorldlineBatch::new(
                "main",
                vec![WriteFile::new(
                    "main-write.txt",
                    b"must not commit".to_vec()
                )],
                Vec::new(),
            ),
            banyan::WorldlineBatch::new("branch", Vec::new(), vec!["missing.txt".into()],),
        ])
        .is_err());
    assert!(volume.get("main", "main-write.txt").is_err());

    let tx = volume
        .commit_group(vec![
            banyan::WorldlineBatch::new(
                "main",
                vec![WriteFile::new("main-write.txt", b"main".to_vec())],
                Vec::new(),
            ),
            banyan::WorldlineBatch::new(
                "branch",
                vec![WriteFile::new("branch-write.txt", b"branch".to_vec())],
                vec!["seed.txt".into()],
            ),
        ])
        .expect("group commit");
    assert_eq!(volume.get("main", "main-write.txt").expect("main"), b"main");
    assert_eq!(
        volume.get("branch", "branch-write.txt").expect("branch"),
        b"branch"
    );
    assert!(volume.get("branch", "seed.txt").is_err());
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen group");
    assert_eq!(reopened.stats("main").expect("stats").last_tx, tx);
    assert_eq!(
        reopened
            .get("main", "main-write.txt")
            .expect("replayed main"),
        b"main"
    );
    assert_eq!(
        reopened
            .get("branch", "branch-write.txt")
            .expect("replayed branch"),
        b"branch"
    );
    assert!(reopened.get("branch", "seed.txt").is_err());
}

#[test]
fn dag_multi_worldline_flush_uses_one_group_transaction() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "seed.txt", b"seed".to_vec())
        .expect("seed");
    volume.fork("main", "branch").expect("fork");
    let operations = vec![
        banyan::DagOp::Write {
            id: "write-main".into(),
            path: "main.txt".into(),
            worldline: Some("main".into()),
            input: None,
            text: Some("main".into()),
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-branch".into(),
            path: "branch.txt".into(),
            worldline: Some("branch".into()),
            input: None,
            text: Some("branch".into()),
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];
    let report = banyan::execute_dag(&volume, &operations, Default::default()).expect("dag");
    assert_eq!(report.transactions.len(), 2);
    assert_eq!(report.transactions[0].1, report.transactions[1].1);
    assert_eq!(volume.get("main", "main.txt").expect("main"), b"main");
    assert_eq!(
        volume.get("branch", "branch.txt").expect("branch"),
        b"branch"
    );
}

#[test]
fn dag_query_sees_logical_overlay_state() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "old.txt", b"needle committed".to_vec())
        .expect("old");

    let operations = vec![
        banyan::DagOp::Write {
            id: "write-new".into(),
            path: "new.txt".into(),
            worldline: None,
            input: None,
            text: Some("needle staged".into()),
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Delete {
            id: "delete-old".into(),
            path: "old.txt".into(),
            worldline: None,
            depends_on: Vec::new(),
        },
        banyan::DagOp::Query {
            id: "query-overlay".into(),
            worldline: None,
            path_contains: Some(".txt".into()),
            tag_key: None,
            tag_value: None,
            contains: Some("needle".into()),
            identifier: None,
            limit: None,
            depends_on: vec!["write-new".into(), "delete-old".into()],
        },
        banyan::DagOp::Write {
            id: "write-query-result".into(),
            path: "query-result.txt".into(),
            worldline: None,
            input: Some("query-overlay".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];

    banyan::execute_dag(&volume, &operations, Default::default()).expect("dag");
    assert_eq!(
        volume
            .get("main", "query-result.txt")
            .expect("query result"),
        b"new.txt"
    );
    assert!(volume.get("main", "old.txt").is_err());
    assert_eq!(
        volume.get("main", "new.txt").expect("new"),
        b"needle staged"
    );
}

#[test]
fn dag_computation_operators_are_deterministic() {
    let (_temp, volume) = new_volume();
    let operations = vec![
        banyan::DagOp::Const {
            id: "input".into(),
            text: Some("abc".into()),
            hex: None,
        },
        banyan::DagOp::Replace {
            id: "replaced".into(),
            input: "input".into(),
            needle: "b".into(),
            replacement: "X".into(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Reverse {
            id: "reversed".into(),
            input: "replaced".into(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::HexEncode {
            id: "encoded".into(),
            input: "input".into(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::HexDecode {
            id: "roundtrip".into(),
            input: "encoded".into(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Hash {
            id: "digest".into(),
            input: "input".into(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-reversed".into(),
            path: "reversed.bin".into(),
            worldline: None,
            input: Some("reversed".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-roundtrip".into(),
            path: "roundtrip.bin".into(),
            worldline: None,
            input: Some("roundtrip".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-digest".into(),
            path: "digest.bin".into(),
            worldline: None,
            input: Some("digest".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];
    banyan::execute_dag(&volume, &operations, Default::default()).expect("dag");
    assert_eq!(
        volume.get("main", "reversed.bin").expect("reversed"),
        b"cXa"
    );
    assert_eq!(
        volume.get("main", "roundtrip.bin").expect("roundtrip"),
        b"abc"
    );
    assert_eq!(
        volume.get("main", "digest.bin").expect("digest"),
        blake3::hash(b"abc").as_bytes().to_vec()
    );
}

#[test]
fn garbage_collection_reclaims_dead_chunks_and_preserves_live_data() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("keep.txt", b"keep this".to_vec()),
                WriteFile::new("dead.txt", b"dead bytes".to_vec()),
            ],
        )
        .expect("write");
    volume
        .delete_batch("main", &["dead.txt".into()])
        .expect("delete");
    assert_eq!(volume.stats("main").expect("stats").unique_chunks, 2);

    let report = volume
        .collect_garbage_with_options(banyan::GcOptions {
            reclaim_history: true,
            ..Default::default()
        })
        .expect("gc");
    assert_eq!(report.live_chunks, 1);
    assert_eq!(report.copied_chunks, 1);
    assert_eq!(report.dead_chunks, 1);
    assert_eq!(volume.stats("main").expect("stats").unique_chunks, 1);
    assert_eq!(
        volume.get("main", "keep.txt").expect("live read"),
        b"keep this"
    );
    volume
        .put("main", "after-gc.txt", b"still writable".to_vec())
        .expect("write after gc");
    assert_eq!(volume.verify().expect("verify after gc").bad_chunks, 0);
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen after gc");
    assert_eq!(
        reopened.get("main", "keep.txt").expect("reopened read"),
        b"keep this"
    );
    assert_eq!(
        reopened.get("main", "after-gc.txt").expect("post-gc write"),
        b"still writable"
    );
    assert_eq!(
        reopened.verify().expect("reopened verify").chunks_checked,
        2
    );
}

#[test]
fn gc_repacks_victim_chunks_in_logical_file_order() {
    fn slab_hash_order(root: &Path) -> Vec<[u8; 32]> {
        let mut paths: Vec<_> = std::fs::read_dir(root.join("slabs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "slab"))
            .collect();
        paths.sort();
        let mut hashes = Vec::new();
        for path in paths {
            let bytes = std::fs::read(path).unwrap();
            let mut offset = 16usize;
            while offset + 48 <= bytes.len() {
                let len = u64::from_le_bytes(bytes[offset + 8..offset + 16].try_into().unwrap());
                hashes.push(bytes[offset + 16..offset + 48].try_into().unwrap());
                offset += 48 + len as usize;
            }
        }
        hashes
    }

    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    let write_revision = |revision: u8| {
        volume
            .put_batch(
                "main",
                vec![
                    WriteFile::new("z-last.txt", vec![b'z', revision]),
                    WriteFile::new("a-first.txt", vec![b'a', revision]),
                    WriteFile::new("m-middle.txt", vec![b'm', revision]),
                ],
            )
            .unwrap();
    };
    write_revision(1);
    write_revision(2);

    let report = volume
        .collect_garbage_with_options(banyan::GcOptions {
            reclaim_history: true,
            ..Default::default()
        })
        .expect("gc");
    assert_eq!(report.copied_chunks, 3);

    let order = slab_hash_order(&root);
    let expected: Vec<[u8; 32]> = [[b'a', 2], [b'm', 2], [b'z', 2]]
        .into_iter()
        .map(|bytes| *blake3::hash(&bytes).as_bytes())
        .collect();
    let positions: Vec<usize> = expected
        .iter()
        .map(|hash| order.iter().position(|entry| entry == hash).unwrap())
        .collect();
    assert_eq!(
        positions,
        vec![0, 1, 2],
        "logical file order should survive repacking; got hash order {order:?}"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn scoped_volume_enforces_worldline_capabilities() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "file.txt", b"capability test".to_vec())
        .expect("put");

    let read_only = volume
        .scope(banyan::Capability::read_only("main"))
        .expect("read scope");
    assert_eq!(
        read_only.get("file.txt").expect("scoped read"),
        b"capability test"
    );
    assert!(read_only
        .commit_batch_with_options(
            vec![WriteFile::new("denied.txt", b"denied".to_vec())],
            Vec::new(),
            Default::default(),
        )
        .is_err());
    assert!(volume.get("main", "denied.txt").is_err());

    let write_only = volume
        .scope(banyan::Capability::none("main").with_write())
        .expect("write scope");
    assert!(write_only.get("file.txt").is_err());
    write_only
        .commit_batch_with_options(
            vec![WriteFile::new("allowed.txt", b"allowed".to_vec())],
            Vec::new(),
            Default::default(),
        )
        .expect("scoped write");
    assert_eq!(
        volume.get("main", "allowed.txt").expect("written"),
        b"allowed"
    );
    assert!(volume.scope(banyan::Capability::full("missing")).is_err());
}

#[test]
fn scoped_fork_does_not_grant_target_worldline() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "seed.txt", b"seed".to_vec())
        .expect("put");
    let scoped = volume
        .scope(banyan::Capability::full("main"))
        .expect("scope");
    scoped.fork("child").expect("scoped fork");
    assert!(volume.worldlines().contains(&"child".to_string()));
    assert_eq!(
        volume.get("child", "seed.txt").expect("fork content"),
        b"seed"
    );
}

#[test]
fn scoped_dag_defaults_to_capability_worldline_and_denies_escape() {
    let (_temp, volume) = new_volume();
    volume.fork("main", "agent").expect("fork");
    let scoped = volume
        .scope(banyan::Capability::full("agent"))
        .expect("scope");
    let operations = vec![
        banyan::DagOp::Const {
            id: "data".into(),
            text: Some("scoped".into()),
            hex: None,
        },
        banyan::DagOp::Write {
            id: "write".into(),
            path: "result.txt".into(),
            worldline: None,
            input: Some("data".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];
    scoped
        .execute_dag(&operations, Default::default())
        .expect("scoped dag");
    assert_eq!(
        volume.get("agent", "result.txt").expect("agent write"),
        b"scoped"
    );
    assert!(volume.get("main", "result.txt").is_err());

    let escape = vec![banyan::DagOp::Write {
        id: "escape".into(),
        path: "escape.txt".into(),
        worldline: Some("main".into()),
        input: None,
        text: Some("nope".into()),
        hex: None,
        attrs: Default::default(),
        provenance: Vec::new(),
        depends_on: Vec::new(),
    }];
    assert!(scoped.execute_dag(&escape, Default::default()).is_err());
    assert!(volume.get("main", "escape.txt").is_err());
}

#[test]
fn scoped_read_capability_cannot_write_through_dag_wasm_effects() {
    let (_temp, volume) = new_volume();
    volume
        .put(
            "main",
            "modules/writer.wat",
            WRITE_FILE_WAT.as_bytes().to_vec(),
        )
        .unwrap();
    let scoped = volume
        .scope(banyan::Capability::read_only("main"))
        .expect("read-only scope");
    let operations = vec![
        banyan::DagOp::Const {
            id: "input".into(),
            text: Some("go".into()),
            hex: None,
        },
        banyan::DagOp::Wasm {
            id: "transform".into(),
            input: "input".into(),
            module: "modules/writer.wat".into(),
            worldline: None,
            fuel: Some(1_000_000),
            max_memory: Some(1024 * 1024),
            max_output: Some(1024 * 1024),
            effects: vec![],
            max_file_bytes: None,
            write_effects: vec!["guest.txt".into()],
            max_write_bytes: Some(4096),
            tx: false,
            depends_on: vec![],
        },
    ];
    let error = scoped
        .execute_dag(&operations, Default::default())
        .expect_err("read authority must not stage wasm writes");
    assert!(
        error.to_string().contains("CapabilityDenied") || error.to_string().contains("denied"),
        "unexpected error: {error}"
    );
    assert!(volume.get("main", "guest.txt").is_err());
}

#[test]
fn trigram_index_is_persistent_and_correct_across_reopen() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("docs/match.txt", b"alpha needle omega".to_vec()),
                WriteFile::new("docs/other.txt", b"needle".to_vec()),
                WriteFile::new("docs/miss.txt", b"completely different".to_vec()),
            ],
        )
        .expect("write");
    let filter = QueryFilter {
        path_contains: Some("docs".into()),
        tag_key: None,
        tag_value: None,
        contains: Some(b"needle".to_vec()),
        identifier: None,
        limit: None,
    };
    let first = volume.query("main", filter.clone()).expect("first query");
    assert_eq!(first.len(), 2);
    assert!(root.join("indexes/trigram.bin").exists());
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    let second = reopened.query("main", filter).expect("second query");
    assert_eq!(second.len(), 2);
    assert!(second.iter().any(|hit| hit.path == "docs/match.txt"));
    assert!(second.iter().any(|hit| hit.path == "docs/other.txt"));
}

#[test]
fn dag_writes_record_operation_provenance() {
    let (_temp, volume) = new_volume();
    let operations = vec![
        banyan::DagOp::Const {
            id: "source".into(),
            text: Some("tracked".into()),
            hex: None,
        },
        banyan::DagOp::Write {
            id: "write-output".into(),
            path: "tracked.txt".into(),
            worldline: None,
            input: Some("source".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];
    banyan::execute_dag(&volume, &operations, Default::default()).expect("dag");
    let info = volume.stat("main", "tracked.txt").expect("stat");
    assert!(info
        .provenance
        .iter()
        .any(|entry| { entry.kind == "banyan.operation" && entry.reference == "write-output" }));
    assert!(info
        .provenance
        .iter()
        .any(|entry| { entry.kind == "banyan.derived_from" && entry.reference == "source" }));
}

#[test]
fn streaming_put_roundtrips_large_file_after_reopen() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    let mut data = vec![0u8; 3 * 1024 * 1024 + 123];
    let mut state = 0x9e3779b97f4a7c15u64;
    for byte in &mut data {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state as u8;
    }
    let mut cursor = std::io::Cursor::new(data.clone());
    volume
        .put_reader("main", "streamed.bin", &mut cursor)
        .expect("streaming put");
    assert_eq!(
        volume.get("main", "streamed.bin").expect("streamed read"),
        data
    );
    assert_eq!(volume.verify().expect("verify").bad_chunks, 0);
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    let range = reopened
        .read_range("main", "streamed.bin", 1_000_000, 65_536)
        .expect("range");
    assert_eq!(range, data[1_000_000..1_065_536]);
}

#[test]
fn capability_tokens_roundtrip_and_reject_tampering_or_expiry() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "secret", b"classified".to_vec())
        .unwrap();
    let token = volume
        .issue_token(Capability::read_only("main"), None)
        .expect("issue token");
    assert!(
        token.starts_with("banyan1:"),
        "new tokens use the current prefix"
    );
    let scoped = volume.open_token(&token).expect("open token");
    assert_eq!(scoped.get("secret").expect("token read"), b"classified");

    // AgentFS v0.1.x bearer tokens remain valid across the rename: the
    // prefix is human-readable framing and the MAC still authenticates the
    // same payload bytes.
    let legacy_token = token.replacen("banyan1:", "afs1:", 1);
    let legacy_scoped = volume
        .open_token(&legacy_token)
        .expect("legacy-prefixed token opens");
    assert_eq!(
        legacy_scoped.get("secret").expect("legacy token read"),
        b"classified"
    );
    assert!(matches!(
        scoped.put_batch_with_options(
            vec![banyan::WriteFile::new("x", b"x".to_vec())],
            banyan::WriteOptions::default(),
        ),
        Err(Error::CapabilityDenied(_))
    ));

    let mut tampered = token.clone();
    let last = tampered.len() - 1;
    let replacement = if tampered.as_bytes()[last] == b'0' {
        b'1'
    } else {
        b'0'
    };
    tampered.replace_range(last..=last, std::str::from_utf8(&[replacement]).unwrap());
    assert!(matches!(
        volume.open_token(&tampered),
        Err(Error::InvalidCapabilityToken(_))
    ));

    let expired = volume
        .issue_token(
            Capability::read_only("main"),
            Some(std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1)),
        )
        .expect("issue expired token");
    assert!(matches!(
        volume.open_token(&expired),
        Err(Error::InvalidCapabilityToken(_))
    ));
}

#[test]
fn dag_execution_is_journaled_as_intent_metadata() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "input.txt", b"abc".to_vec()).unwrap();
    let report = banyan::execute_dag(
        &volume,
        &[
            banyan::DagOp::Read {
                id: "read".into(),
                path: "input.txt".into(),
                worldline: None,
                depends_on: vec![],
            },
            banyan::DagOp::Reverse {
                id: "reverse".into(),
                input: "read".into(),
                depends_on: vec![],
            },
            banyan::DagOp::Write {
                id: "write".into(),
                path: "output.txt".into(),
                input: Some("reverse".into()),
                worldline: None,
                text: None,
                hex: None,
                attrs: Default::default(),
                provenance: vec![],
                depends_on: vec![],
            },
        ],
        banyan::WriteOptions::default(),
    )
    .expect("execute dag");

    let history = volume.dag_history().expect("dag history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].transactions, report.transactions);
    assert!(history[0].graph_json.contains("\"op\":\"reverse\""));
    assert_eq!(
        history[0].graph_hash,
        blake3::hash(history[0].graph_json.as_bytes())
            .to_hex()
            .to_string()
    );
    assert!(history[0].tx > report.transactions[0].1);
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    assert_eq!(
        reopened.dag_history().expect("history after reopen").len(),
        1
    );
    assert_eq!(
        reopened
            .get("main", "output.txt")
            .expect("output after replay"),
        b"cba"
    );
}

const XOR_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32)
    (i32.const 1024))
  (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
    (i32.store8
      (local.get $ptr)
      (i32.xor (i32.load8_u (local.get $ptr)) (i32.const 1)))
    (i64.or
      (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
      (i64.extend_i32_u (local.get $len)))))
"#;

#[test]
fn wasm_transform_executes_metered_sandboxed_compute() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "modules/xor.wat", XOR_WAT.as_bytes().to_vec())
        .unwrap();
    volume.put("main", "input.bin", b"abc".to_vec()).unwrap();

    banyan::execute_dag(
        &volume,
        &[
            banyan::DagOp::Read {
                id: "input".into(),
                path: "input.bin".into(),
                worldline: None,
                depends_on: vec![],
            },
            banyan::DagOp::Wasm {
                id: "transform".into(),
                input: "input".into(),
                module: "modules/xor.wat".into(),
                worldline: None,
                fuel: Some(100_000),
                max_memory: Some(1024 * 1024),
                max_output: Some(1024),
                effects: vec![],
                max_file_bytes: None,
                write_effects: vec![],
                max_write_bytes: None,
                tx: false,
                depends_on: vec![],
            },
            banyan::DagOp::Write {
                id: "write".into(),
                path: "output.bin".into(),
                worldline: None,
                input: Some("transform".into()),
                text: None,
                hex: None,
                attrs: Default::default(),
                provenance: vec![],
                depends_on: vec![],
            },
        ],
        banyan::WriteOptions::default(),
    )
    .expect("wasm dag");

    assert_eq!(
        volume.get("main", "output.bin").expect("wasm output"),
        b"`bc"
    );
}

#[test]
fn wasm_transform_is_importless_and_fuel_limited() {
    let (_temp, volume) = new_volume();
    let looping = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 0))
  (func (export "transform") (param i32 i32) (result i64)
    (loop $again (br $again))
    (i64.const 0)))
"#;
    volume
        .put("main", "modules/loop.wat", looping.as_bytes().to_vec())
        .unwrap();
    volume.put("main", "input.bin", b"abc".to_vec()).unwrap();
    let error = banyan::execute_dag(
        &volume,
        &[
            banyan::DagOp::Read {
                id: "input".into(),
                path: "input.bin".into(),
                worldline: None,
                depends_on: vec![],
            },
            banyan::DagOp::Wasm {
                id: "transform".into(),
                input: "input".into(),
                module: "modules/loop.wat".into(),
                worldline: None,
                fuel: Some(1_000),
                max_memory: None,
                max_output: None,
                effects: vec![],
                max_file_bytes: None,
                write_effects: vec![],
                max_write_bytes: None,
                tx: false,
                depends_on: vec![],
            },
        ],
        banyan::WriteOptions::default(),
    )
    .expect_err("infinite loop must exhaust fuel");
    assert!(error.to_string().contains("sandboxed computation"));
}

#[test]
fn streaming_batch_commits_multiple_readers_and_deletes_atomically() {
    let (_temp, volume) = new_volume();
    volume.put("main", "delete-me", b"old".to_vec()).unwrap();
    let first = vec![b'a'; 300_000];
    let second = vec![b'b'; 700_000];
    let mut first_reader = std::io::Cursor::new(first.clone());
    let mut second_reader = std::io::Cursor::new(second.clone());
    let writes = vec![
        banyan::StreamingWrite::new("first.bin", &mut first_reader),
        banyan::StreamingWrite::new("second.bin", &mut second_reader),
    ];
    let tx = volume
        .commit_streaming_batch_with_options(
            "main",
            writes,
            vec!["delete-me".into()],
            banyan::WriteOptions::default(),
        )
        .expect("streaming batch");
    assert_eq!(
        volume.stat("main", "first.bin").expect("first").modified_tx,
        tx
    );
    assert_eq!(
        volume
            .stat("main", "second.bin")
            .expect("second")
            .modified_tx,
        tx
    );
    assert_eq!(volume.get("main", "first.bin").expect("first bytes"), first);
    assert_eq!(
        volume.get("main", "second.bin").expect("second bytes"),
        second
    );
    assert!(matches!(
        volume.get("main", "delete-me"),
        Err(Error::FileNotFound(_, _))
    ));
}

#[test]
fn writable_volume_open_uses_cross_process_advisory_lock() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    assert!(matches!(Volume::open(&root), Err(Error::VolumeLocked(_))));
    let historical = Volume::open_at(&root, 0).expect("read-only open does not need writer lock");
    assert!(historical.is_read_only());
    drop(volume);
    let reopened = Volume::open(&root).expect("open after dropping lock owner");
    assert!(!reopened.is_read_only());
}

#[test]
fn wasm_compute_memo_is_persistent_and_derived() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "modules/xor.wat", XOR_WAT.as_bytes().to_vec())
        .unwrap();
    volume.put("main", "input.bin", b"abc".to_vec()).unwrap();
    let ops = || {
        vec![
            banyan::DagOp::Read {
                id: "input".into(),
                path: "input.bin".into(),
                worldline: None,
                depends_on: vec![],
            },
            banyan::DagOp::Wasm {
                id: "transform".into(),
                input: "input".into(),
                module: "modules/xor.wat".into(),
                worldline: None,
                fuel: Some(100_000),
                max_memory: Some(1024 * 1024),
                max_output: Some(1024),
                effects: vec![],
                max_file_bytes: None,
                write_effects: vec![],
                max_write_bytes: None,
                tx: false,
                depends_on: vec![],
            },
        ]
    };
    let first = banyan::execute_dag(&volume, &ops(), banyan::WriteOptions::default())
        .expect("first wasm execution");
    assert!(first
        .operations
        .iter()
        .find(|op| op.id == "transform")
        .expect("transform report")
        .detail
        .contains("memo miss"));
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    let second = banyan::execute_dag(&reopened, &ops(), banyan::WriteOptions::default())
        .expect("second wasm execution");
    assert!(second
        .operations
        .iter()
        .find(|op| op.id == "transform")
        .expect("transform report")
        .detail
        .contains("memo hit"));
}

#[test]
fn text_merge_combines_non_overlapping_line_edits() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "doc.txt", b"alpha\nbeta\ngamma\n".to_vec())
        .unwrap();
    volume.fork("main", "branch").unwrap();
    volume
        .put("main", "doc.txt", b"ALPHA\nbeta\ngamma\n".to_vec())
        .unwrap();
    volume
        .put("branch", "doc.txt", b"alpha\nbeta\nGAMMA\n".to_vec())
        .unwrap();

    let report = volume
        .merge("branch", "main", MergePreference::Text)
        .expect("text merge");
    assert!(report.conflicts.is_empty());
    assert_eq!(report.upserts, 1);
    assert_eq!(
        volume.get("main", "doc.txt").expect("merged text"),
        b"ALPHA\nbeta\nGAMMA\n"
    );
    let provenance = volume
        .stat("main", "doc.txt")
        .expect("merged stat")
        .provenance;
    assert!(provenance
        .iter()
        .any(|entry| entry.kind == "banyan.merge" && entry.reference == "branch->main"));
}

#[test]
fn text_merge_preserves_overlapping_edit_conflicts() {
    let (_temp, volume) = new_volume();
    volume.put("main", "doc.txt", b"base\n".to_vec()).unwrap();
    volume.fork("main", "branch").unwrap();
    volume.put("main", "doc.txt", b"target\n".to_vec()).unwrap();
    volume
        .put("branch", "doc.txt", b"source\n".to_vec())
        .unwrap();

    let report = volume
        .merge("branch", "main", MergePreference::Text)
        .expect("text merge report");
    assert_eq!(report.conflicts, vec!["doc.txt"]);
    assert_eq!(report.tx, None);
    assert_eq!(
        volume.get("main", "doc.txt").expect("target unchanged"),
        b"target\n"
    );
}

#[test]
fn json_merge_combines_non_overlapping_object_edits() {
    let (_temp, volume) = new_volume();
    volume
        .put(
            "main",
            "config.json",
            br#"{"name":"svc","limits":{"cpu":1,"mem":2},"debug":false}"#.to_vec(),
        )
        .unwrap();
    volume.fork("main", "branch").unwrap();
    // Target edits mem + debug; branch edits cpu and adds a key.
    volume
        .put(
            "main",
            "config.json",
            br#"{"name":"svc","limits":{"cpu":1,"mem":8},"debug":true}"#.to_vec(),
        )
        .unwrap();
    volume
        .put(
            "branch",
            "config.json",
            br#"{"name":"svc","limits":{"cpu":4,"mem":2},"debug":false,"extra":"yes"}"#.to_vec(),
        )
        .unwrap();

    let report = volume
        .merge("branch", "main", MergePreference::Json)
        .expect("json merge");
    assert!(report.conflicts.is_empty());
    assert_eq!(report.upserts, 1);
    let merged: serde_json::Value =
        serde_json::from_slice(&volume.get("main", "config.json").unwrap()).unwrap();
    assert_eq!(merged["name"], "svc");
    assert_eq!(merged["limits"]["cpu"], 4);
    assert_eq!(merged["limits"]["mem"], 8);
    assert_eq!(merged["debug"], true);
    assert_eq!(merged["extra"], "yes");
}

#[test]
fn json_merge_preserves_scalar_and_array_conflicts() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "config.json", br#"{"cpu":1,"tags":["a"]}"#.to_vec())
        .unwrap();
    volume.fork("main", "branch").unwrap();
    volume
        .put(
            "main",
            "config.json",
            br#"{"cpu":2,"tags":["a","b"]}"#.to_vec(),
        )
        .unwrap();
    volume
        .put(
            "branch",
            "config.json",
            br#"{"cpu":9,"tags":["a","c"]}"#.to_vec(),
        )
        .unwrap();

    let report = volume
        .merge("branch", "main", MergePreference::Json)
        .expect("json merge report");
    assert_eq!(report.conflicts, vec!["config.json"]);
    assert_eq!(report.tx, None);
    let value: serde_json::Value =
        serde_json::from_slice(&volume.get("main", "config.json").unwrap()).unwrap();
    assert_eq!(value["cpu"], 2);
}

#[test]
fn repeated_merges_advance_the_common_ancestor() {
    let (_temp, volume) = new_volume();
    volume.put("main", "x", b"1".to_vec()).unwrap();
    volume.put("main", "y", b"1".to_vec()).unwrap();
    volume.fork("main", "branch").unwrap();

    // First merge: branch edits x, main edits y. Clean with Strict.
    volume.put("branch", "x", b"2".to_vec()).unwrap();
    volume.put("main", "y", b"2".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert!(report.conflicts.is_empty());
    assert_eq!(volume.get("main", "x").unwrap(), b"2");
    assert_eq!(volume.get("main", "y").unwrap(), b"2");

    // Second merge: only main edits x since the last merge. With the stale
    // fork base this would spuriously conflict on x; with the advanced
    // common ancestor (branch snapshot at first merge) it is target-only.
    volume.put("main", "x", b"3".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert!(
        report.conflicts.is_empty(),
        "conflicts: {:?}",
        report.conflicts
    );
    assert_eq!(volume.get("main", "x").unwrap(), b"3");

    // Both sides edit y since the common ancestor: a real conflict.
    volume.put("branch", "y", b"9".to_vec()).unwrap();
    volume.put("main", "y", b"8".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert_eq!(report.conflicts, vec!["y"]);
    assert_eq!(volume.get("main", "y").unwrap(), b"8");
}

#[test]
fn merge_bases_survive_reopen_via_journal_replay() {
    let (_temp, volume) = new_volume();
    volume.put("main", "x", b"1".to_vec()).unwrap();
    volume.fork("main", "branch").unwrap();
    volume.put("branch", "x", b"2".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert!(report.conflicts.is_empty());
    drop(volume);

    // Reopen replays MergeCommit events, restoring the advanced base.
    let volume = Volume::open(_temp.path().join("volume")).unwrap();
    volume.put("main", "x", b"3".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert!(
        report.conflicts.is_empty(),
        "conflicts: {:?}",
        report.conflicts
    );
    assert_eq!(volume.get("main", "x").unwrap(), b"3");
}

#[test]
fn revoked_capability_tokens_stay_revoked_after_reopen_and_checkpoint() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "secret", b"classified".to_vec())
        .unwrap();
    let token = volume
        .issue_token(Capability::read_only("main"), None)
        .expect("issue");
    assert!(volume.open_token(&token).is_ok());
    volume.revoke_token(&token).expect("revoke");
    assert!(matches!(
        volume.open_token(&token),
        Err(Error::InvalidCapabilityToken(_))
    ));
    volume.checkpoint().expect("checkpoint");
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    assert!(matches!(
        reopened.open_token(&token),
        Err(Error::InvalidCapabilityToken(_))
    ));
}

#[test]
fn identifier_index_is_persistent_and_exact() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put(
            "main",
            "src/lib.rs",
            b"fn compute_alpha() -> u64 { 41 }\n".to_vec(),
        )
        .unwrap();
    volume
        .put("main", "src/other.rs", b"fn beta() -> u64 { 1 }\n".to_vec())
        .unwrap();
    let filter = banyan::QueryFilter {
        identifier: Some("compute_alpha".into()),
        ..Default::default()
    };
    let hits = volume
        .query("main", filter.clone())
        .expect("identifier query");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "src/lib.rs");
    drop(volume);

    let reopened = Volume::open(&root).expect("reopen");
    let hits = reopened
        .query("main", filter)
        .expect("identifier query after reopen");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "src/lib.rs");
}

#[test]
fn streaming_reader_reads_large_files_incrementally() {
    let (_temp, volume) = new_volume();
    let mut data = vec![0u8; 2 * 1024 * 1024 + 77];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = (index * 31 + 7) as u8;
    }
    let mut input = std::io::Cursor::new(data.clone());
    volume
        .put_reader("main", "large.bin", &mut input)
        .expect("put large");
    let mut reader = volume
        .open_reader("main", "large.bin")
        .expect("open reader");
    assert_eq!(reader.size(), data.len() as u64);
    let mut output = Vec::new();
    let mut buffer = [0u8; 8191];
    loop {
        let read = std::io::Read::read(&mut reader, &mut buffer).expect("stream read");
        if read == 0 {
            break;
        }
        assert!(read <= buffer.len());
        output.extend_from_slice(&buffer[..read]);
    }
    assert_eq!(reader.position(), data.len() as u64);
    assert_eq!(output, data);
}

fn corrupt_second_journal_frame(root: &std::path::Path) {
    let journal = crash_newest_journal_segment(&root.join("journal")).expect("journal segment");
    let mut bytes = std::fs::read(&journal).expect("read journal");
    let first_len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let second = 8 + first_len;
    assert!(bytes.len() > second + 9, "second journal frame exists");
    let last = bytes.len() - 1;
    bytes[last] ^= 0x55;
    std::fs::write(&journal, bytes).expect("write corrupted journal");
}

#[test]
fn reopen_recovers_from_corrupt_journal_tail() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "committed.txt", b"one".to_vec())
        .unwrap();
    volume.put("main", "tail.txt", b"two".to_vec()).unwrap();
    drop(volume);
    corrupt_second_journal_frame(&root);

    let reopened = Volume::open(&root).expect("recover journal tail");
    assert_eq!(
        reopened.get("main", "committed.txt").expect("first commit"),
        b"one"
    );
    assert!(matches!(
        reopened.get("main", "tail.txt"),
        Err(Error::FileNotFound(_, _))
    ));
    reopened
        .put("main", "after.txt", b"three".to_vec())
        .expect("write after recovery");
}

#[test]
fn reopen_truncates_incomplete_slab_tail() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "stable.txt", b"stable".to_vec())
        .unwrap();
    drop(volume);
    let slab = root.join("slabs/0000000000000001.slab");
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&slab)
        .expect("open slab");
    use std::io::Write as _;
    file.write_all(&[0xde, 0xad, 0xbe]).expect("append garbage");
    drop(file);

    let reopened = Volume::open(&root).expect("recover slab tail");
    assert_eq!(
        reopened.get("main", "stable.txt").expect("stable data"),
        b"stable"
    );
    reopened
        .put("main", "after.txt", b"after".to_vec())
        .expect("write after slab recovery");
    assert_eq!(reopened.verify().expect("verify").bad_chunks, 0);
}

#[test]
fn verify_detects_committed_chunk_corruption() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "data.txt", b"corrupt me".to_vec())
        .unwrap();
    // Force the payload into a slab so the corruption below lands in a real
    // chunk entry (WAL commits keep small chunks in the journal).
    volume.backfill_journal().unwrap();
    drop(volume);
    let slab = root.join("slabs/0000000000000001.slab");
    let mut bytes = std::fs::read(&slab).expect("read slab");
    // Slab header is 16 bytes and the first entry header is 48 bytes.
    bytes[16 + 48] ^= 0x01;
    std::fs::write(&slab, bytes).expect("corrupt slab");

    let reopened = Volume::open(&root).expect("reopen");
    assert!(reopened.verify().expect("verify").bad_chunks > 0);
}

#[test]
fn high_entropy_binary_queries_fall_back_to_exact_scan() {
    let (_temp, volume) = new_volume();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"needle-token-binary");
    for index in 0..4096u32 {
        bytes.extend_from_slice(&index.wrapping_mul(16777619).to_le_bytes());
    }
    volume.put("main", "blob.bin", bytes).unwrap();
    let hits = volume
        .query(
            "main",
            QueryFilter {
                contains: Some(b"needle-token-binary".to_vec()),
                ..QueryFilter::default()
            },
        )
        .expect("query");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "blob.bin");
}

#[test]
fn garbage_collection_replaces_dead_only_active_slab_and_remains_writable() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "dead.txt", b"dead".to_vec()).unwrap();
    volume.delete_batch("main", &["dead.txt".into()]).unwrap();
    let report = volume
        .collect_garbage_with_options(banyan::GcOptions {
            reclaim_history: true,
            ..Default::default()
        })
        .expect("gc");
    assert_eq!(report.live_chunks, 0);
    assert_eq!(report.copied_chunks, 0);
    assert_eq!(report.dead_chunks, 1);
    volume.put("main", "after.txt", b"after".to_vec()).unwrap();
    drop(volume);
    let reopened = Volume::open(&root).expect("reopen");
    assert_eq!(reopened.get("main", "after.txt").unwrap(), b"after");
    assert_eq!(reopened.verify().unwrap().bad_chunks, 0);
}

#[test]
fn copy_on_write_range_overwrite_preserves_prefix_suffix_and_extends() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "random.bin", b"abcdefgh".to_vec())
        .unwrap();
    volume
        .write_range("main", "random.bin", 2, b"XYZ")
        .expect("overwrite");
    assert_eq!(volume.get("main", "random.bin").unwrap(), b"abXYZfgh");
    volume
        .write_range("main", "random.bin", 6, b"12345")
        .expect("extending overwrite");
    assert_eq!(volume.get("main", "random.bin").unwrap(), b"abXYZf12345");
}

#[test]
fn write_range_fresh_creates_and_truncates_in_one_commit() {
    let (_temp, volume) = new_volume();
    // Create: fresh write materializes a missing file with its attrs,
    // gap before the offset reading as zeros, in a single transaction.
    let mut attrs = std::collections::BTreeMap::new();
    attrs.insert("mode".to_string(), "640".to_string());
    let tx = volume
        .write_range_fresh("main", "fresh.bin", 3, b"XY", attrs)
        .expect("fresh create+write");
    let created = volume.stat("main", "fresh.bin").unwrap();
    assert_eq!(created.created_tx, tx);
    assert_eq!(created.modified_tx, tx);
    assert_eq!(created.attrs["mode"], "640");
    assert_eq!(volume.get("main", "fresh.bin").unwrap(), b"\0\0\0XY");

    // Truncate-to-zero base: prior content beyond the write is gone,
    // object identity and unrelated attrs survive the fresh write.
    let mut seeded = banyan::WriteFile::new("seeded.bin", b"hello world".to_vec());
    seeded.attrs.insert("keep".to_string(), "yes".to_string());
    let seed_tx = volume.put_batch("main", vec![seeded]).unwrap();
    let seeded_before = volume.stat("main", "seeded.bin").unwrap();
    assert!(seeded_before.created_tx <= seed_tx);
    let tx = volume
        .write_range_fresh("main", "seeded.bin", 2, b"Z", Default::default())
        .expect("fresh truncate+write");
    let after = volume.stat("main", "seeded.bin").unwrap();
    assert_eq!(after.object, seeded_before.object);
    assert_eq!(after.created_tx, seeded_before.created_tx);
    assert_eq!(after.modified_tx, tx);
    assert_eq!(after.attrs["keep"], "yes");
    assert_eq!(volume.get("main", "seeded.bin").unwrap(), b"\0\0Z");

    // Empty fresh write is a no-op, matching write_range.
    let stat_before = volume.stat("main", "seeded.bin").unwrap();
    volume
        .write_range_fresh("main", "seeded.bin", 0, b"", Default::default())
        .unwrap();
    assert_eq!(
        volume.stat("main", "seeded.bin").unwrap().modified_tx,
        stat_before.modified_tx
    );
}

#[test]
fn copy_on_write_range_crosses_chunk_boundary_and_writes_sparse_gap() {
    let (_temp, volume) = new_volume();
    let mut data = vec![0u8; 2 * 1024 * 1024 + 128];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = (index * 17 + 3) as u8;
    }
    volume.put("main", "large.bin", data.clone()).unwrap();
    let midpoint = 1024 * 1024 + 37;
    let patch = vec![0xa5u8; 300_000];
    volume
        .write_range("main", "large.bin", midpoint, &patch)
        .expect("large patch");
    for (index, byte) in patch.iter().enumerate() {
        data[midpoint as usize + index] = *byte;
    }
    assert_eq!(volume.get("main", "large.bin").unwrap(), data);

    volume
        .write_range("main", "sparse.bin", 1024 * 1024, b"end")
        .expect("sparse write");
    let meta_size = volume.open_reader("main", "sparse.bin").unwrap().size();
    assert_eq!(meta_size, 1024 * 1024 + 3);
    assert_eq!(
        volume.read_range("main", "sparse.bin", 0, 16).unwrap(),
        vec![0u8; 16]
    );
    assert_eq!(
        volume
            .read_range("main", "sparse.bin", 1024 * 1024, 3)
            .unwrap(),
        b"end"
    );
}

#[test]
fn rename_is_atomic_and_preserves_content_and_metadata() {
    let (_temp, volume) = new_volume();
    let mut write = WriteFile::new("old.txt", b"rename me".to_vec());
    write.attrs.insert("kind".into(), "test".into());
    volume.put_batch("main", vec![write]).unwrap();
    volume.rename_file("main", "old.txt", "new.txt").unwrap();
    assert!(matches!(
        volume.get("main", "old.txt"),
        Err(Error::FileNotFound(_, _))
    ));
    assert_eq!(volume.get("main", "new.txt").unwrap(), b"rename me");
    let listed = volume.list("main", "new.txt").unwrap();
    assert_eq!(listed[0].attrs.get("kind").unwrap(), "test");
}

#[test]
fn truncate_shrinks_extends_and_preserves_zero_gap() {
    let (_temp, volume) = new_volume();
    volume.put("main", "file.bin", b"abcdef".to_vec()).unwrap();
    volume
        .truncate_file_with_options("main", "file.bin", 3, WriteOptions::default())
        .unwrap();
    assert_eq!(volume.get("main", "file.bin").unwrap(), b"abc");
    volume
        .truncate_file_with_options("main", "file.bin", 8, WriteOptions::default())
        .unwrap();
    assert_eq!(volume.get("main", "file.bin").unwrap(), b"abc\0\0\0\0\0");
}

#[test]
fn rename_prefix_moves_directory_tree_atomically() {
    let (_temp, volume) = new_volume();
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("tree/one.txt", b"one".to_vec()),
                WriteFile::new("tree/nested/two.txt", b"two".to_vec()),
                WriteFile::new("outside.txt", b"outside".to_vec()),
            ],
        )
        .unwrap();
    volume.rename_prefix("main", "tree", "moved").unwrap();
    assert!(matches!(
        volume.get("main", "tree/one.txt"),
        Err(Error::FileNotFound(_, _))
    ));
    assert_eq!(volume.get("main", "moved/one.txt").unwrap(), b"one");
    assert_eq!(volume.get("main", "moved/nested/two.txt").unwrap(), b"two");
    assert_eq!(volume.get("main", "outside.txt").unwrap(), b"outside");
    assert!(volume
        .rename_prefix("main", "moved", "moved/inside")
        .is_err());
}

#[test]
fn write_range_creates_multi_mebibyte_file_on_empty_object() {
    let (_temp, volume) = new_volume();
    volume.put("main", "large.bin", Vec::new()).unwrap();
    let data: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    volume.write_range("main", "large.bin", 0, &data).unwrap();
    assert_eq!(volume.get("main", "large.bin").unwrap(), data);
}

#[test]
fn rename_preserves_replaced_target_at_orphan_atomically() {
    let (_temp, volume) = new_volume();
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("source", b"new".to_vec()),
                WriteFile::new("target", b"old".to_vec()),
            ],
        )
        .unwrap();
    volume
        .rename_prefix_with_target_orphan("main", "source", "target", Some("\u{1}banyan/orphan/1"))
        .unwrap();
    assert_eq!(volume.get("main", "target").unwrap(), b"new");
    assert_eq!(volume.get("main", "\u{1}banyan/orphan/1").unwrap(), b"old");
    assert!(matches!(
        volume.get("main", "source"),
        Err(Error::FileNotFound(_, _))
    ));
}

#[test]
fn backup_is_incremental_and_restores_exact_worldline_state() {
    let (_temp, volume) = new_volume();
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("a.txt", b"alpha".to_vec()),
                WriteFile::new("dir/b.txt", b"beta".to_vec()),
            ],
        )
        .unwrap();
    volume.fork("main", "experiment").unwrap();
    volume
        .put("experiment", "exp.txt", b"experiment".to_vec())
        .unwrap();
    volume.checkpoint().unwrap();

    let backup_root = volume.root().with_file_name("backup-volume");
    if backup_root.exists() {
        std::fs::remove_dir_all(&backup_root).unwrap();
    }
    let first = volume.backup_to(&backup_root).unwrap();
    assert!(first.files_copied > 0);
    assert_eq!(
        Volume::open_read_only(&backup_root)
            .unwrap()
            .get("experiment", "exp.txt")
            .unwrap(),
        b"experiment"
    );

    volume.put("main", "later.txt", b"later".to_vec()).unwrap();
    let second = volume.backup_to(&backup_root).unwrap();
    assert!(second.files_unchanged > 0);
    let backup = Volume::open_read_only(&backup_root).unwrap();
    assert_eq!(backup.get("main", "later.txt").unwrap(), b"later");
    assert_eq!(backup.get("main", "a.txt").unwrap(), b"alpha");
}

#[test]
fn backup_preserves_internal_rotation_next_sidecar() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put("main", "data.txt", b"backup interrupted rotation".to_vec())
        .unwrap();
    drop(volume);

    let staged = [12u8; 32];
    std::fs::write(root.join("capability.key.next"), staged).unwrap();
    let volume = Volume::open(&root).unwrap();
    let backup_root = temp.path().join("backup");
    volume.backup_to(&backup_root).unwrap();
    assert_eq!(
        std::fs::read(backup_root.join("capability.key.next")).unwrap(),
        staged
    );
    let backup = Volume::open_read_only(&backup_root).unwrap();
    assert_eq!(
        backup.get("main", "data.txt").unwrap(),
        b"backup interrupted rotation"
    );
}

#[test]
fn backup_prunes_stale_root_key_metadata_before_verification() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put("main", "data.txt", b"root metadata mirror".to_vec())
        .unwrap();
    let backup_root = temp.path().join("backup");
    volume.backup_to(&backup_root).unwrap();

    // Simulate a destination left behind by an older external/rotating
    // generation. The next internal-mode backup must remove those root files
    // before opening the destination for verification.
    write_test_key_meta(&backup_root, [1u8; 32], None);
    std::fs::write(backup_root.join("capability.key.next"), [2u8; 32]).unwrap();
    std::fs::write(backup_root.join("capability.key.prev"), [3u8; 32]).unwrap();
    volume.backup_to(&backup_root).unwrap();
    assert!(!backup_root.join("key.meta").exists());
    assert!(!backup_root.join("capability.key.next").exists());
    assert!(!backup_root.join("capability.key.prev").exists());
    let backup = Volume::open_read_only(&backup_root).unwrap();
    assert_eq!(
        backup.get("main", "data.txt").unwrap(),
        b"root metadata mirror"
    );
}

/// `Path::exists()` cannot distinguish "absent" from "cannot stat" —
/// a source root with +r but no +x lists fine yet fails every stat and
/// open inside it. A backup must refuse that state outright; treating
/// it as "no source files" would skip every copy and prune destination
/// files the source still holds.
#[test]
fn backup_refuses_source_children_that_cannot_be_statted() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put("main", "data.txt", b"stat-proof source".to_vec())
        .unwrap();
    let backup_root = temp.path().join("backup");
    volume.backup_to(&backup_root).unwrap();
    // Give the destination a stale root file the next backup would
    // prune only after proving the source no longer holds it.
    std::fs::write(backup_root.join("capability.key.prev"), [7u8; 32]).unwrap();

    // +r -x on the source root: read_dir succeeds, every stat/open on
    // children fails. Exactly the split `exists()` misreads as absent.
    // The volume stays open so the refusal is the backup's own evidence
    // check, not an earlier open-time failure.
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o444)).unwrap();
    let refused = volume.backup_to(&backup_root).is_err();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    drop(volume);
    assert!(
        refused,
        "backup must refuse a source it cannot stat, not report a gutted copy as success"
    );
    assert!(
        backup_root.join("capability.key.prev").exists(),
        "an unverifiable source must not prune destination files"
    );
}

#[test]
fn update_file_attrs_commits_without_rewriting_content() {
    let (_temp, volume) = new_volume();
    volume.put("main", "file", b"content".to_vec()).unwrap();
    let mut changes = std::collections::BTreeMap::new();
    changes.insert("banyan.posix.mode".to_string(), Some("600".to_string()));
    changes.insert("user.note".to_string(), Some("6869".to_string()));
    volume.update_file_attrs("main", "file", changes).unwrap();
    let info = volume
        .list("main", "file")
        .unwrap()
        .into_iter()
        .find(|file| file.path == "file")
        .unwrap();
    assert_eq!(info.attrs.get("banyan.posix.mode").unwrap(), "600");
    assert_eq!(volume.get("main", "file").unwrap(), b"content");
}

#[test]
fn hard_links_share_copy_on_write_object_updates_atomically() {
    let (_temp, volume) = new_volume();
    volume.put("main", "original", b"before".to_vec()).unwrap();
    volume.hard_link("main", "original", "linked").unwrap();

    volume.write_range("main", "original", 0, b"AFTER").unwrap();
    assert_eq!(volume.get("main", "original").unwrap(), b"AFTERe");
    assert_eq!(volume.get("main", "linked").unwrap(), b"AFTERe");

    volume
        .truncate_file_with_options("main", "linked", 3, WriteOptions::default())
        .unwrap();
    assert_eq!(volume.get("main", "original").unwrap(), b"AFT");
    assert_eq!(volume.get("main", "linked").unwrap(), b"AFT");

    let mut changes = std::collections::BTreeMap::new();
    changes.insert("banyan.posix.mode".to_string(), Some("600".to_string()));
    volume.update_file_attrs("main", "linked", changes).unwrap();
    for path in ["original", "linked"] {
        let info = volume
            .list("main", path)
            .unwrap()
            .into_iter()
            .find(|file| file.path == path)
            .unwrap();
        assert_eq!(info.attrs.get("banyan.posix.mode").unwrap(), "600");
    }

    drop(volume);
    let volume = Volume::open(_temp.path().join("volume")).unwrap();
    assert_eq!(volume.get("main", "linked").unwrap(), b"AFT");
    volume.write_range("main", "original", 0, b"xyz").unwrap();
    assert_eq!(volume.get("main", "linked").unwrap(), b"xyz");

    volume
        .delete_batch("main", &["original".to_string()])
        .unwrap();
    assert_eq!(volume.get("main", "linked").unwrap(), b"xyz");
}

#[test]
fn exchange_files_swaps_objects_atomically_and_replays() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"left".to_vec()).unwrap();
    volume.put("main", "b", b"right".to_vec()).unwrap();
    volume.hard_link("main", "a", "a-link").unwrap();

    volume.exchange_files("main", "a", "b").unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"right");
    assert_eq!(volume.get("main", "b").unwrap(), b"left");
    // The other hard link to a's old object follows that object.
    assert_eq!(volume.get("main", "a-link").unwrap(), b"left");

    assert!(matches!(
        volume.exchange_files("main", "a", "missing"),
        Err(banyan::Error::FileNotFound(_, _))
    ));

    drop(volume);
    let volume = Volume::open(_temp.path().join("volume")).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"right");
    assert_eq!(volume.get("main", "b").unwrap(), b"left");
    assert_eq!(volume.get("main", "a-link").unwrap(), b"left");
}

fn wait_for_soak_ready(path: &std::path::Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !path.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "soak child never became ready at {}",
            path.display()
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

fn soak_payload(generation: u64) -> Vec<u8> {
    let filler = b'a' + (generation % 26) as u8;
    let mut payload = format!("gen{generation:06}").into_bytes();
    payload.resize(10 + 64 * 1024, filler);
    payload
}

fn parse_soak_generation(payload: &[u8]) -> u64 {
    assert_eq!(payload.len(), 10 + 64 * 1024, "torn payload length");
    let header = std::str::from_utf8(&payload[..10]).expect("utf8 header");
    assert!(header.starts_with("gen"), "bad header {header:?}");
    let generation: u64 = header[3..9].parse().expect("numeric generation");
    let filler = b'a' + (generation % 26) as u8;
    assert!(
        payload[10..].iter().all(|byte| *byte == filler),
        "torn payload filler for generation {generation}"
    );
    generation
}

/// Crash-consistency soak: a child process commits atomic two-file batches
/// in a tight loop and is SIGKILLed at varied delays. After every kill the
/// volume must reopen, verify with zero bad chunks, and show both files at
/// exactly one complete generation — never a torn or split batch.
#[test]
fn sigkill_during_atomic_batches_always_reopens_consistent() {
    if let Some(child_root) = std::env::var_os("BANYAN_SOAK_VOLUME") {
        let volume = Volume::open(child_root).expect("child open");
        let mut announced = false;
        for generation in 1..100_000u64 {
            let payload = soak_payload(generation);
            let result = volume.put_batch(
                "main",
                vec![
                    WriteFile::new("gen-a", payload.clone()),
                    WriteFile::new("gen-b", payload),
                ],
            );
            if result.is_err() {
                std::process::exit(3);
            }
            if !announced {
                announced = true;
                if let Ok(ready) = std::env::var("BANYAN_SOAK_READY") {
                    let _ = std::fs::write(ready, b"ready");
                }
            }
        }
        std::process::exit(0);
    }

    let exe = std::env::current_exe().expect("current exe");
    let mut max_generation = 0u64;
    let mut round = 0u64;
    // At least 8 rounds; under heavy host load a child may not commit within
    // the short kill delays, so allow longer-delay retries before giving up.
    while round < 8 || (max_generation == 0 && round < 24) {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        {
            let volume = Volume::create(&root).expect("create volume");
            let payload = soak_payload(0);
            volume
                .put_batch(
                    "main",
                    vec![
                        WriteFile::new("gen-a", payload.clone()),
                        WriteFile::new("gen-b", payload),
                    ],
                )
                .expect("initial batch");
        }

        let mut child = std::process::Command::new(&exe)
            .args([
                "sigkill_during_atomic_batches_always_reopens_consistent",
                "--exact",
                "--nocapture",
            ])
            .env("BANYAN_SOAK_VOLUME", &root)
            .env("BANYAN_SOAK_CHILD", "1")
            .env("BANYAN_SOAK_READY", temp.path().join("ready"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn soak child");
        wait_for_soak_ready(&temp.path().join("ready"));
        let delay_ms = if round < 8 {
            5 + (round * 37 + 11) % 55
        } else if round < 16 {
            250
        } else {
            1000
        };
        std::thread::sleep(std::time::Duration::from_millis(delay_ms));
        child.kill().expect("sigkill soak child");
        let status = child.wait().expect("reap soak child");
        assert!(
            !status.success() || delay_ms == 0,
            "soak child exited on its own with {status} in round {round}"
        );

        let volume = Volume::open(&root).expect("reopen after kill");
        let report = volume.verify().expect("verify after kill");
        assert_eq!(report.bad_chunks, 0, "bad chunks in round {round}");
        let a = volume.get("main", "gen-a").expect("read gen-a");
        let b = volume.get("main", "gen-b").expect("read gen-b");
        assert_eq!(a, b, "split atomic batch in round {round}");
        let generation_a = parse_soak_generation(&a);
        let generation_b = parse_soak_generation(&b);
        assert_eq!(generation_a, generation_b);
        max_generation = max_generation.max(generation_a);
        drop(volume);

        // A second reopen replays the same recovered state.
        let volume = Volume::open(&root).expect("second reopen after kill");
        assert_eq!(
            parse_soak_generation(&volume.get("main", "gen-a").expect("read gen-a again")),
            generation_a
        );
        round += 1;
    }
    // Guard against a vacuous pass where every child died before writing.
    assert!(
        max_generation >= 1,
        "soak child never committed a generation across all rounds"
    );
}

// ---- named durable-boundary crash matrix (BANYAN_VOLUME_FAULT) ----
//
// A plain SIGKILL only models the power-cut outcome where every buffered
// write survives (the page cache lives on). This matrix adds the missing
// half: after a faulted child dies at a named durable boundary, the parent
// applies the legal power-cut transform for that boundary — truncating
// un-synced file tails back to their pre-commit length, undoing un-synced
// renames, or dropping un-synced directory entries — then reopens the
// volume and checks the crash-consistency invariants:
//
//   * every acknowledged commit's data is byte-identical;
//   * an in-flight commit is either fully present or fully absent —
//     never torn, never size-correct/wrong-bytes;
//   * verify() reports zero bad chunks;
//   * recovery is idempotent (a second open converges identically) and a
//     fresh commit lands cleanly afterwards.
//
// Boundary coverage: slab append, slab sync, journal frame write, journal
// sync (the durable acknowledgement point), journal-segment rotation dir
// sync, checkpoint manifest tmp/rename/dir-sync, key-rotation sidecar and
// activation renames, and crash-during-recovery (mid-replay, pre-tail-
// truncate).

fn crash_inflight_payload() -> Vec<u8> {
    // Incompressible 192 KiB (BLAKE3 XOF): the stored entry stays above
    // WAL_MAX_INLINE, so these crash cases keep exercising slab-first
    // ordering rather than the journal-carried path.
    let mut bytes = Vec::with_capacity(192 * 1024);
    let mut counter = 0u64;
    while bytes.len() < 192 * 1024 {
        bytes.extend_from_slice(blake3::hash(&counter.to_le_bytes()).as_bytes());
        counter += 1;
    }
    bytes.truncate(192 * 1024);
    bytes
}

fn crash_committed_payload() -> Vec<u8> {
    b"acknowledged-content-v1".to_vec()
}

fn crash_newest_file(dir: &Path, extension: &str) -> Option<PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension()
                .map(|ext| ext == extension)
                .unwrap_or(false)
        })
        .max()
}

/// Both journal streams are journal segments: the frozen v1 `.journal`
/// prefix and the N8 `.journal2` WAL stream share one id space.
fn is_journal_segment_path(path: &Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext == "journal" || ext == "journal2")
}

fn crash_newest_journal_segment(dir: &Path) -> Option<PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| is_journal_segment_path(path))
        .max()
}

/// Lengths of every journal segment (v1 and WAL) for crash transforms.
fn crash_journal_lengths(root: &Path) -> BTreeMap<PathBuf, u64> {
    let mut lengths = BTreeMap::new();
    let dir = root.join("journal");
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if is_journal_segment_path(&path) {
                if let Ok(meta) = path.metadata() {
                    lengths.insert(path, meta.len());
                }
            }
        }
    }
    lengths
}

fn crash_lengths(root: &Path, dir: &str, extension: &str) -> BTreeMap<PathBuf, u64> {
    let mut lengths = BTreeMap::new();
    let dir = root.join(dir);
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path
                .extension()
                .map(|ext| ext == extension)
                .unwrap_or(false)
            {
                if let Ok(meta) = path.metadata() {
                    lengths.insert(path, meta.len());
                }
            }
        }
    }
    lengths
}

fn crash_truncate(path: &Path, len: u64) {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap_or_else(|e| panic!("open {} for crash transform: {e}", path.display()))
        .set_len(len)
        .unwrap_or_else(|e| panic!("truncate {}: {e}", path.display()));
}

/// The legal power-cut transforms a parent can apply after the faulted
/// child dies at a boundary. Each only removes what the killed writer had
/// not yet synced at that point.
#[derive(Clone, Copy, Debug)]
enum CrashTransform {
    /// Everything written survives (the process-kill baseline).
    None,
    /// Truncate the active slab to its pre-append length — the appended
    /// chunk bytes were never synced.
    LoseSlabTail,
    /// Truncate mid-entry inside the appended region — a torn slab tail.
    TearSlabMidEntry,
    /// Truncate the active journal segment to its pre-append length.
    LoseJournalFrame,
    /// Truncate inside the appended frame — header survives, payload torn.
    TearJournalFrame,
    /// Remove the newest journal segment while the durable anchor still
    /// records it — outside the power-cut model, so open must refuse.
    DropNewestJournalSegment,
    /// Remove the newest journal segment and revert the anchor rename —
    /// both dentries lived in the same un-synced dir window, so power
    /// loss drops them together. The early-synced `journal.anchor.tmp`
    /// inode resurfaces as residue.
    DropNewestSegmentAndAnchor,
    /// Remove the checkpoint `.manifest.tmp` — its dir entry was never
    /// synced and the rename never happened.
    DropManifestTmp,
    /// Undo the manifest rename (`X.manifest` back to `X.manifest.tmp`) —
    /// the new dir entry was never synced.
    ManifestRenameBack,
    /// Remove `capability.key.next` — its dir entry was never synced.
    DropKeyNext,
    /// Undo the activation rename: canonical key back to the `.prev`
    /// contents, with the staged `.next` reappearing.
    KeyActivateUndo,
    /// Undo the prune watermark rename (`prune.watermark` back to
    /// `prune.watermark.tmp`) — the new dir entry was never synced.
    PruneWatermarkUndo,
    /// Undo the replication-prepare rename (`replication.prepare` back to
    /// `replication.prepare.tmp`) — the new dir entry was never synced.
    PrepareRenameBack,
    /// Remove the newest checkpoint manifest — recovery must fall back to
    /// journal replay.
    DropNewestManifest,
    /// Remove a middle journal segment and every manifest — replay must
    /// observe the transaction gap and refuse loudly.
    DropMiddleSegmentAndManifests,
    /// Remove every slab file absent from the pre-kill snapshot — the
    /// un-synced replacement slabs GC created.
    DropNewSlabs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrashInflight {
    /// The in-flight commit must be fully absent after recovery.
    Absent,
    /// The in-flight commit must be fully present and byte-identical.
    Present,
}

struct CrashCase {
    name: &'static str,
    point: &'static str,
    op: &'static str,
    transform: CrashTransform,
    inflight: CrashInflight,
    rotate_journal: bool,
    fault_n: u64,
    /// Acknowledged transactions the child itself commits before reaching
    /// the faulted operation (GC's dead-chunk setup puts).
    child_setup_txs: u64,
    /// Extra acknowledged commits the parent makes before spawning the
    /// child (for crash-during-recovery cases needing several events).
    setup_commits: u64,
    /// Checkpoint after every setup commit (multi-segment journal with
    /// manifest bases — for prune and middle-segment cases).
    checkpoint_setup: bool,
    /// Append a torn journal tail before spawning (crash-during-truncate).
    pre_torn_journal: bool,
    /// No child is spawned (empty point): the transform is applied directly
    /// to the parent-built state — for pure-corruption cases.
    direct: bool,
    /// Recovery must fail loudly instead of converging.
    /// `Some(needle)`: recovery open must fail with an error containing
    /// `needle` (e.g. "gap", "anchor"); `None`: open must succeed.
    expect_open_error: Option<&'static str>,
}

const CRASH_CASES: &[CrashCase] = &[
    CrashCase {
        name: "slab-written/page-cache",
        point: "commit-slab-written",
        op: "commit",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "slab-written/tail-lost",
        point: "commit-slab-written",
        op: "commit",
        transform: CrashTransform::LoseSlabTail,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "slab-written/mid-entry-tear",
        point: "commit-slab-written",
        op: "commit",
        transform: CrashTransform::TearSlabMidEntry,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "slab-synced",
        point: "commit-slab-synced",
        op: "commit",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "stream/slab-written-tail-lost",
        point: "commit-slab-written",
        op: "commit-stream",
        transform: CrashTransform::LoseSlabTail,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "stream/slab-written-mid-entry",
        point: "commit-slab-written",
        op: "commit-stream",
        transform: CrashTransform::TearSlabMidEntry,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "stream/journal-written-frame-lost",
        point: "commit-journal-written",
        op: "commit-stream",
        transform: CrashTransform::LoseJournalFrame,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "stream/journal-synced-durable-ack",
        point: "commit-journal-synced",
        op: "commit-stream",
        transform: CrashTransform::None,
        inflight: CrashInflight::Present,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "journal-written/page-cache",
        point: "commit-journal-written",
        op: "commit",
        transform: CrashTransform::None,
        // The frame landed in the page cache and survives the kill; replay
        // sees a whole frame and commits it. Presence is the legal branch.
        inflight: CrashInflight::Present,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "journal-written/frame-lost",
        point: "commit-journal-written",
        op: "commit",
        transform: CrashTransform::LoseJournalFrame,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "journal-written/mid-frame-tear",
        point: "commit-journal-written",
        op: "commit",
        transform: CrashTransform::TearJournalFrame,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "journal-synced/durable-ack",
        point: "commit-journal-synced",
        op: "commit",
        transform: CrashTransform::None,
        // The journal frame is on stable storage: a power cut cannot lose
        // it. Presence is required, not merely allowed.
        inflight: CrashInflight::Present,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "rotate/pre-dirsync",
        point: "journal-rotate-pre-dirsync",
        op: "commit",
        transform: CrashTransform::None,
        inflight: CrashInflight::Present,
        rotate_journal: true,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "rotate/segment-entry-lost",
        point: "journal-rotate-pre-dirsync",
        op: "commit",
        transform: CrashTransform::DropNewestSegmentAndAnchor,
        inflight: CrashInflight::Present,
        rotate_journal: true,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "manifest/tmp-synced",
        point: "manifest-tmp-synced",
        op: "checkpoint",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "manifest/tmp-lost",
        point: "manifest-tmp-synced",
        op: "checkpoint",
        transform: CrashTransform::DropManifestTmp,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "manifest/renamed",
        point: "manifest-renamed",
        op: "checkpoint",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "manifest/name-lost",
        point: "manifest-renamed",
        op: "checkpoint",
        transform: CrashTransform::ManifestRenameBack,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "key-stage/pre-dirsync",
        point: "key-overwrite-pre-dirsync",
        op: "rotate-key",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "key-stage/next-entry-lost",
        point: "key-overwrite-pre-dirsync",
        op: "rotate-key",
        transform: CrashTransform::DropKeyNext,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "key-activate/pre-dirsync",
        point: "key-activate-pre-dirsync",
        op: "rotate-key",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "key-activate/rename-lost",
        point: "key-activate-pre-dirsync",
        op: "rotate-key",
        transform: CrashTransform::KeyActivateUndo,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "recovery/mid-replay",
        point: "replay-apply",
        op: "open",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 3,
        child_setup_txs: 0,
        setup_commits: 5,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "recovery/pre-tail-truncate",
        point: "replay-tail-truncate",
        op: "open",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: true,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "prune/watermark-name-lost",
        point: "prune-watermark-renamed",
        op: "prune",
        transform: CrashTransform::PruneWatermarkUndo,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 2,
        checkpoint_setup: true,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "prune/watermark-persisted",
        point: "prune-watermark-renamed",
        op: "prune",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 2,
        checkpoint_setup: true,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "prune/mid-delete",
        point: "prune-mid-delete",
        op: "prune",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 2,
        child_setup_txs: 0,
        setup_commits: 2,
        checkpoint_setup: true,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "journal/middle-segment-gap-is-loud",
        point: "",
        op: "open",
        transform: CrashTransform::DropMiddleSegmentAndManifests,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 2,
        checkpoint_setup: true,
        pre_torn_journal: false,
        direct: true,
        expect_open_error: Some("gap"),
    },
    CrashCase {
        // Dentry loss is outside the power-cut model: the durable anchor
        // still records the dropped segment, so open must refuse loudly
        // rather than silently rewind head.
        name: "journal/newest-segment-loss-is-loud",
        point: "",
        op: "open",
        transform: CrashTransform::DropNewestJournalSegment,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 2,
        checkpoint_setup: true,
        pre_torn_journal: false,
        direct: true,
        expect_open_error: Some("anchor"),
    },
    CrashCase {
        name: "manifest/newest-dropped-falls-back",
        point: "",
        op: "open",
        transform: CrashTransform::DropNewestManifest,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 2,
        checkpoint_setup: true,
        pre_torn_journal: false,
        direct: true,
        expect_open_error: None,
    },
    // Replication two-phase commit: the prepare record, chunk ingest, and
    // journal commit are separate durable steps with their own recovery
    // contract (stale prepare → idempotent commit or abort).
    CrashCase {
        name: "repl-prepare/slab-tail-lost",
        point: "commit-slab-written",
        op: "repl-prepare",
        transform: CrashTransform::LoseSlabTail,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "repl-prepare/slab-tear",
        point: "commit-slab-written",
        op: "repl-prepare",
        transform: CrashTransform::TearSlabMidEntry,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "repl-prepare/tmp-residue",
        point: "repl-prepare-tmp-synced",
        op: "repl-prepare",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "repl-prepare/rename-lost",
        point: "repl-prepare-renamed",
        op: "repl-prepare",
        transform: CrashTransform::PrepareRenameBack,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        // The durable prepare record survives but commits nothing — it may
        // later be completed or aborted, never silently applied.
        name: "repl-prepare/record-durable",
        point: "repl-prepare-renamed",
        op: "repl-prepare",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "repl-commit/slab-tail-lost",
        point: "commit-slab-written",
        op: "repl-commit",
        transform: CrashTransform::LoseSlabTail,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "repl-commit/journal-frame-lost",
        point: "commit-journal-written",
        op: "repl-commit",
        transform: CrashTransform::LoseJournalFrame,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        name: "repl-commit/journal-tear",
        point: "commit-journal-written",
        op: "repl-commit",
        transform: CrashTransform::TearJournalFrame,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        // Journal commit landed but the prepare record was never removed:
        // the stale record must resolve through the duplicate-tx path.
        name: "repl-commit/pre-removal",
        point: "repl-commit-pre-prepare-removal",
        op: "repl-commit",
        transform: CrashTransform::None,
        inflight: CrashInflight::Present,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        // The prepare-record removal was not dir-synced: the record
        // resurfaces and must resolve the same idempotent way.
        name: "repl-commit/pre-dirsync",
        point: "repl-commit-pre-dirsync",
        op: "repl-commit",
        transform: CrashTransform::None,
        inflight: CrashInflight::Present,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        // Abort's record removal may resurface; a second abort must be
        // idempotent.
        name: "repl-abort/remove-uncommitted",
        point: "repl-abort-pre-dirsync",
        op: "repl-abort",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 0,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    // GC copy-forward: replacement slabs must be durable before victims
    // are deleted, and partial victim deletion may only leave duplicates.
    CrashCase {
        // All replacement slab dentries vanish: victims survive intact and
        // a later GC simply retries the same ids.
        name: "gc/new-slabs-pre-dirsync",
        point: "gc-new-slabs-pre-dirsync",
        op: "gc",
        transform: CrashTransform::DropNewSlabs,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 2,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        // Die between victim deletes: old and replacement slabs coexist as
        // duplicate chunks — converged and retryable.
        name: "gc/mid-delete",
        point: "gc-mid-delete",
        op: "gc",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 1,
        child_setup_txs: 2,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
    CrashCase {
        // All removes issued but the dir sync never landed: deletes may
        // partially revert, again only producing duplicates.
        name: "gc/deletes-pre-dirsync",
        point: "gc-deletes-pre-dirsync",
        op: "gc",
        transform: CrashTransform::None,
        inflight: CrashInflight::Absent,
        rotate_journal: false,
        fault_n: 0,
        child_setup_txs: 2,
        setup_commits: 0,
        checkpoint_setup: false,
        pre_torn_journal: false,
        direct: false,
        expect_open_error: None,
    },
];

fn crash_apply_transform(root: &Path, case: &CrashCase, pre: &BTreeMap<PathBuf, u64>) {
    match case.transform {
        CrashTransform::None => {}
        CrashTransform::LoseSlabTail | CrashTransform::LoseJournalFrame => {
            let journal_frame = matches!(case.transform, CrashTransform::LoseJournalFrame);
            let dir = if journal_frame { "journal" } else { "slabs" };
            for (path, len) in pre {
                if !path.starts_with(root.join(dir)) {
                    continue;
                }
                let matches_kind = if journal_frame {
                    is_journal_segment_path(path)
                } else {
                    path.extension().is_some_and(|e| e == "slab")
                };
                if matches_kind {
                    crash_truncate(path, *len);
                }
            }
        }
        CrashTransform::TearSlabMidEntry => {
            // Tear inside the first appended entry's payload (header is 48
            // bytes; +64 lands past it inside the encoded chunk).
            for (path, len) in pre {
                if path.starts_with(root.join("slabs")) {
                    crash_truncate(path, *len + 64);
                }
            }
        }
        CrashTransform::TearJournalFrame => {
            // Keep the 8-byte frame header, drop most of the payload.
            for (path, len) in pre {
                if path.starts_with(root.join("journal")) {
                    crash_truncate(path, *len + 40);
                }
            }
        }
        CrashTransform::DropNewestJournalSegment => {
            let path = crash_newest_journal_segment(&root.join("journal"))
                .expect("rotated journal segment exists");
            std::fs::remove_file(path).expect("drop newest journal segment");
        }
        CrashTransform::DropNewestSegmentAndAnchor => {
            let dir = root.join("journal");
            let path = crash_newest_journal_segment(&dir).expect("rotated journal segment exists");
            std::fs::remove_file(path).expect("drop un-synced journal segment");
            // The anchor rename shared the segment's un-synced dir window
            // and reverts to the newest surviving segment id; the tmp
            // inode, synced before the rename, resurfaces.
            let surviving = crash_newest_journal_segment(&dir)
                .and_then(|p| {
                    p.file_stem()
                        .and_then(|s| s.to_str())
                        .and_then(|s| u64::from_str_radix(s, 16).ok())
                })
                .expect("surviving journal segment");
            let anchor = |id: u64| {
                let digits = id.to_string();
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(digits.as_bytes());
                format!("{digits}\n{:08x}\n", hasher.finalize())
            };
            std::fs::write(dir.join("journal.anchor"), anchor(surviving))
                .expect("revert anchor rename");
            std::fs::write(dir.join("journal.anchor.tmp"), anchor(surviving + 1))
                .expect("resurface anchor tmp");
        }
        CrashTransform::DropManifestTmp => {
            let tmp = root.join("manifests").join("0000000000000001.manifest.tmp");
            if tmp.exists() {
                std::fs::remove_file(tmp).expect("drop un-synced manifest tmp");
            }
        }
        CrashTransform::ManifestRenameBack => {
            let dir = root.join("manifests");
            let final_path = crash_newest_file(&dir, "manifest").expect("renamed manifest exists");
            std::fs::rename(&final_path, final_path.with_extension("manifest.tmp"))
                .expect("undo un-synced manifest rename");
        }
        CrashTransform::DropKeyNext => {
            let next = root.join("capability.key.next");
            if next.exists() {
                std::fs::remove_file(next).expect("drop un-synced .next entry");
            }
        }
        CrashTransform::KeyActivateUndo => {
            // Restore the pre-activation layout: the canonical file reverts
            // to the `.prev` contents and `.next` reappears.
            let key = root.join("capability.key");
            let prev = root.join("capability.key.prev");
            let next = root.join("capability.key.next");
            let new_bytes = std::fs::read(&key).expect("read activated key");
            let old_bytes = std::fs::read(&prev).expect("read preserved .prev key");
            std::fs::write(&next, new_bytes).expect("restore staged .next");
            std::fs::write(&key, old_bytes).expect("restore canonical key");
        }
        CrashTransform::PruneWatermarkUndo => {
            let dir = root.to_path_buf();
            let watermark = dir.join("prune.watermark");
            if watermark.exists() {
                std::fs::rename(&watermark, dir.join("prune.watermark.tmp"))
                    .expect("undo un-synced watermark rename");
            }
        }
        CrashTransform::PrepareRenameBack => {
            let dir = root.to_path_buf();
            let record = dir.join("replication.prepare");
            if record.exists() {
                std::fs::rename(&record, dir.join("replication.prepare.tmp"))
                    .expect("undo un-synced prepare rename");
            }
        }
        CrashTransform::DropNewestManifest => {
            let dir = root.join("manifests");
            let path = crash_newest_file(&dir, "manifest").expect("checkpoint manifest exists");
            std::fs::remove_file(path).expect("drop newest manifest");
        }
        CrashTransform::DropMiddleSegmentAndManifests => {
            let dir = root.join("journal");
            let mut segments: Vec<PathBuf> = std::fs::read_dir(&dir)
                .expect("journal dir")
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| is_journal_segment_path(path))
                .collect();
            segments.sort();
            assert!(
                segments.len() >= 3,
                "middle-segment case needs at least 3 journal segments"
            );
            // `segments[1]` is a genuinely interior segment (a trailing
            // segment drop is head rewind, a different corruption class).
            std::fs::remove_file(&segments[1]).expect("drop middle journal segment");
            for entry in std::fs::read_dir(root.join("manifests"))
                .expect("manifests dir")
                .flatten()
            {
                let path = entry.path();
                if path
                    .extension()
                    .map(|ext| ext == "manifest")
                    .unwrap_or(false)
                {
                    std::fs::remove_file(&path).expect("drop manifest");
                }
            }
        }
        CrashTransform::DropNewSlabs => {
            for entry in std::fs::read_dir(root.join("slabs"))
                .expect("slabs dir")
                .flatten()
            {
                let path = entry.path();
                if path.extension().map(|ext| ext == "slab").unwrap_or(false)
                    && !pre.contains_key(&path)
                {
                    std::fs::remove_file(&path).expect("drop un-synced gc slab");
                }
            }
        }
    }
}

fn volume_fault_child_body() -> ! {
    let root = PathBuf::from(std::env::var("BANYAN_FAULT_ROOT").expect("fault root"));
    let op = std::env::var("BANYAN_FAULT_OP").expect("fault op");
    let volume = Volume::open(&root).expect("child open");
    match op.as_str() {
        "commit" => {
            // `inflight.bin` carries the verdict; the extra files only
            // inflate the journal frame so rotation cases cross the small
            // BANYAN_JOURNAL_SEGMENT_BYTES floor.
            let mut writes = vec![WriteFile::new("inflight.bin", crash_inflight_payload())];
            for index in 0..40 {
                writes.push(WriteFile::new(
                    format!("inflight-extra-{index}.bin"),
                    format!("extra-{index}").into_bytes(),
                ));
            }
            volume.put_batch("main", writes).expect("child commit");
        }
        "commit-stream" => {
            let mut payload = std::io::Cursor::new(crash_inflight_payload());
            let writes = vec![banyan::StreamingWrite::new("inflight.bin", &mut payload)];
            volume
                .commit_streaming_group_with_options(
                    vec![banyan::StreamingWorldlineBatch::new(
                        "main",
                        writes,
                        Vec::new(),
                    )],
                    WriteOptions::default(),
                )
                .expect("child streaming commit");
        }
        "checkpoint" => {
            volume.checkpoint().expect("child checkpoint");
        }
        "rotate-key" => {
            volume.rotate_encryption_key().expect("child key rotation");
        }
        "prune" => {
            volume
                .prune_journal_before(volume.head_tx())
                .expect("child prune");
        }
        "open" => {}
        "gc" => {
            // Two acknowledged puts: the v1 payload becomes dead chunks for
            // GC to reclaim; v2 stays live and must remain readable.
            volume
                .put("main", "garbage.bin", b"gc-dead-v1-payload".to_vec())
                .expect("gc v1 put");
            volume
                .put("main", "garbage.bin", b"gc-live-v2-payload".to_vec())
                .expect("gc v2 put");
            volume
                .collect_garbage_with_options(banyan::GcOptions {
                    force: true,
                    reclaim_history: true,
                    ..banyan::GcOptions::default()
                })
                .expect("child gc");
        }
        op if op.starts_with("repl-") => {
            // A replica is a byte copy of its source: clone the replica
            // root to reconstruct the source's shared history (same key,
            // lineage, and state digest), add the unseen next tx, then
            // export its frame back to the replica under test.
            let src_root = root.parent().expect("fault root parent").join("repl-src");
            copy_dir_recursive(&root, &src_root);
            let source = Volume::open(&src_root).expect("open replication source");
            source
                .put("main", "inflight.bin", crash_inflight_payload())
                .expect("source tx");
            let head = volume.head_tx();
            let frame = source
                .replication_frames_since(head, 1)
                .expect("export frame")
                .into_iter()
                .next()
                .expect("frame for next tx");
            volume
                .prepare_replication_frame(&frame)
                .expect("prepare replication frame");
            match op {
                "repl-commit" => {
                    volume
                        .commit_prepared_replication_frame()
                        .expect("commit prepared frame");
                }
                "repl-abort" => {
                    volume
                        .abort_prepared_replication_frame()
                        .expect("abort prepared frame");
                }
                _ => {}
            }
        }
        other => panic!("unknown fault op {other}"),
    }
    std::process::exit(42); // the armed fault point never fired
}

fn run_crash_case(case: &CrashCase) {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("volume");
    let committed = crash_committed_payload();
    {
        let volume = Volume::create(&root).expect("create volume");
        volume
            .put("main", "committed.bin", committed.clone())
            .expect("acknowledged commit");
        if case.checkpoint_setup {
            // Every commit gets its own journal segment + manifest so
            // interior segment drops produce a real transaction gap.
            volume.checkpoint().expect("setup checkpoint");
        }
        for index in 0..case.setup_commits {
            volume
                .put(
                    "main",
                    &format!("replay-{index}.bin"),
                    format!("replay-payload-{index}").into_bytes(),
                )
                .expect("setup commit");
            if case.checkpoint_setup {
                // Checkpoint after every commit so pruning has covered
                // manifest bases and rotated segments to delete.
                volume.checkpoint().expect("setup checkpoint");
            }
        }
        if case.checkpoint_setup {
            volume.checkpoint().expect("setup checkpoint");
        }
    }

    if case.pre_torn_journal {
        // Append a frame header + partial payload to the active segment so
        // the next open must truncate the tail — the child then dies
        // exactly before that truncate.
        let journal = crash_newest_journal_segment(&root.join("journal")).expect("journal segment");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&journal)
            .expect("open journal for tear");
        file.write_all(&(4096u32).to_le_bytes()).unwrap();
        file.write_all(&0u32.to_le_bytes()).unwrap();
        file.write_all(&[0xABu8; 100]).unwrap();
        file.sync_all().unwrap();
    }

    let pre_slab = crash_lengths(&root, "slabs", "slab");
    let pre_journal = crash_journal_lengths(&root);
    let mut pre = pre_slab;
    pre.extend(pre_journal);

    if !case.direct {
        let mut command = std::process::Command::new(std::env::current_exe().expect("current exe"));
        command
            .args(["volume_crash_boundary_matrix", "--exact", "--nocapture"])
            .env("BANYAN_FAULT_CHILD", "1")
            .env("BANYAN_FAULT_ROOT", &root)
            .env("BANYAN_FAULT_OP", case.op)
            .env("BANYAN_VOLUME_FAULT", case.point)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        if case.rotate_journal {
            command.env("BANYAN_JOURNAL_SEGMENT_BYTES", "1024");
        }
        if case.fault_n > 0 {
            command.env("BANYAN_VOLUME_FAULT_N", case.fault_n.to_string());
        }
        let output = command.output().expect("spawn faulted child");
        assert_eq!(
            output.status.code(),
            Some(137),
            "case {}: child must die at fault point {} (got {:?})",
            case.name,
            case.point,
            output.status
        );
    }

    crash_apply_transform(&root, case, &pre);

    let expected_head = 1
        + case.setup_commits
        + case.child_setup_txs
        + match case.inflight {
            CrashInflight::Present => 1,
            CrashInflight::Absent => 0,
        };

    let assert_recovered = |round: &str| {
        let opened = Volume::open(&root);
        if let Some(needle) = case.expect_open_error {
            let error = match opened {
                Ok(_) => panic!(
                    "case {}: open must refuse recovery containing '{needle}'{round}",
                    case.name
                ),
                Err(error) => error,
            };
            assert!(
                format!("{error}").contains(needle),
                "case {}: open must fail with '{needle}' specifically: {error}",
                case.name
            );
            return;
        }
        let volume = opened
            .unwrap_or_else(|e| panic!("case {}: reopen{round} must succeed: {e}", case.name));
        assert_eq!(
            volume.get("main", "committed.bin").expect("read committed"),
            committed,
            "case {}: acknowledged write damaged{round}",
            case.name
        );
        let inflight = volume.get("main", "inflight.bin");
        match case.inflight {
            CrashInflight::Absent => {
                assert!(
                    inflight.is_err(),
                    "case {}: uncommitted write must not resurrect{round}",
                    case.name
                );
                assert!(
                    volume.get("main", "inflight-extra-0.bin").is_err()
                        && volume.get("main", "inflight-extra-39.bin").is_err(),
                    "case {}: batch must be all-or-nothing{round}",
                    case.name
                );
            }
            CrashInflight::Present => {
                assert_eq!(
                    inflight.expect("inflight must be present"),
                    crash_inflight_payload(),
                    "case {}: in-flight commit torn{round}",
                    case.name
                );
                if case.op == "commit" {
                    for index in [0u64, 39] {
                        assert_eq!(
                            volume
                                .get("main", &format!("inflight-extra-{index}.bin"))
                                .expect("batch member must be present"),
                            format!("extra-{index}").into_bytes(),
                            "case {}: batch member {index} torn{round}",
                            case.name
                        );
                    }
                }
            }
        }
        for index in 0..case.setup_commits {
            assert_eq!(
                volume
                    .get("main", &format!("replay-{index}.bin"))
                    .expect("read setup commit"),
                format!("replay-payload-{index}").into_bytes(),
                "case {}: setup commit {index} damaged{round}",
                case.name
            );
        }
        assert_eq!(
            volume.head_tx(),
            expected_head,
            "case {}: recovered head tx{round}",
            case.name
        );
        if case.op == "gc" {
            // The acknowledged live version survives every GC crash; the
            // dead v1 payload may be reclaimed or duplicated, never the
            // other way around.
            assert_eq!(
                volume.get("main", "garbage.bin").expect("live gc payload"),
                b"gc-live-v2-payload",
                "case {}: GC must never lose live data{round}",
                case.name
            );
        }
        if case.op.starts_with("repl-") {
            // A stale `replication.prepare` record is never silently
            // applied: it resolves by idempotent duplicate-commit when
            // the transaction is already journaled, or by explicit abort
            // when it is not.
            if let Some(_frame) = volume
                .prepared_replication_frame()
                .expect("read prepare record")
            {
                match case.inflight {
                    CrashInflight::Present => {
                        let report = volume
                            .commit_prepared_replication_frame()
                            .expect("idempotent commit of journaled tx");
                        assert!(
                            report.duplicate_transaction,
                            "case {}: stale prepare of a journaled tx must report duplicate{round}",
                            case.name
                        );
                        assert!(
                            volume
                                .prepared_replication_frame()
                                .expect("read prepare record")
                                .is_none(),
                            "case {}: resolved prepare record must be removed{round}",
                            case.name
                        );
                    }
                    CrashInflight::Absent => {
                        volume
                            .abort_prepared_replication_frame()
                            .expect("abort surviving prepare record");
                    }
                }
            }
        }
        let report = volume.verify().expect("verify after crash");
        assert_eq!(
            report.bad_chunks, 0,
            "case {}: bad chunks after crash{round}",
            case.name
        );
    };

    assert_recovered("");
    // Idempotent: a second open replays the same recovered state.
    assert_recovered(" (second open)");
    if case.expect_open_error.is_some() {
        return;
    }

    // Post-recovery commits keep working and never resurrect the dropped
    // transaction's allocation.
    {
        let volume = Volume::open(&root).expect("post-recovery open");
        let tx = volume
            .put("main", "after-recovery.bin", b"post".to_vec())
            .expect("post-recovery commit");
        assert_eq!(
            tx,
            expected_head + 1,
            "case {}: head must advance",
            case.name
        );
        assert_eq!(
            volume.get("main", "after-recovery.bin").unwrap(),
            b"post",
            "case {}: post-recovery write",
            case.name
        );
    }
}

#[test]
fn volume_crash_boundary_matrix() {
    if std::env::var_os("BANYAN_FAULT_CHILD").is_some() {
        volume_fault_child_body();
    }
    for case in CRASH_CASES {
        run_crash_case(case);
    }
}

#[test]
fn exchange_prefixes_swaps_subtrees_atomically_and_replays() {
    let (_temp, volume) = new_volume();
    volume.put("main", "d1/top", b"one".to_vec()).unwrap();
    volume
        .put("main", "d1/sub/deep", b"deep-one".to_vec())
        .unwrap();
    volume.put("main", "d2/top", b"two".to_vec()).unwrap();
    volume.put("main", "other", b"untouched".to_vec()).unwrap();

    volume.exchange_prefixes("main", "d1", "d2").unwrap();
    assert_eq!(volume.get("main", "d1/top").unwrap(), b"two");
    assert_eq!(volume.get("main", "d2/top").unwrap(), b"one");
    assert_eq!(volume.get("main", "d2/sub/deep").unwrap(), b"deep-one");
    assert!(volume.get("main", "d1/sub/deep").is_err());
    assert_eq!(volume.get("main", "other").unwrap(), b"untouched");

    // Ancestor/descendant exchange and missing sides are rejected.
    assert!(matches!(
        volume.exchange_prefixes("main", "d1", "d1/sub"),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        volume.exchange_prefixes("main", "d1", "missing"),
        Err(Error::FileNotFound(_, _))
    ));

    drop(volume);
    let volume = Volume::open(_temp.path().join("volume")).unwrap();
    assert_eq!(volume.get("main", "d1/top").unwrap(), b"two");
    assert_eq!(volume.get("main", "d2/sub/deep").unwrap(), b"deep-one");
}

#[test]
fn streaming_group_commit_is_atomic_across_worldlines() {
    let (_temp, volume) = new_volume();
    volume.put("main", "keep", b"before".to_vec()).unwrap();
    volume.fork("main", "side").unwrap();

    let mut a = std::io::Cursor::new(b"streamed-a".to_vec());
    let mut b = std::io::Cursor::new(vec![b'z'; 300_000]);
    let tx = volume
        .commit_streaming_group_with_options(
            vec![
                banyan::StreamingWorldlineBatch::new(
                    "main",
                    vec![banyan::StreamingWrite::new("streamed", &mut a)],
                    vec![],
                ),
                banyan::StreamingWorldlineBatch::new(
                    "side",
                    vec![banyan::StreamingWrite::new("streamed", &mut b)],
                    vec!["keep".to_string()],
                ),
            ],
            WriteOptions::default(),
        )
        .unwrap();
    assert!(tx > 0);
    assert_eq!(volume.get("main", "streamed").unwrap(), b"streamed-a");
    assert_eq!(volume.get("side", "streamed").unwrap().len(), 300_000);
    assert!(volume.get("side", "keep").is_err());

    // A group with a missing delete target rejects atomically: the other
    // worldline's streamed write must not become visible.
    let mut c = std::io::Cursor::new(b"must-not-land".to_vec());
    let result = volume.commit_streaming_group_with_options(
        vec![
            banyan::StreamingWorldlineBatch::new(
                "main",
                vec![banyan::StreamingWrite::new("streamed", &mut c)],
                vec![],
            ),
            banyan::StreamingWorldlineBatch::new(
                "side",
                vec![],
                vec!["does-not-exist".to_string()],
            ),
        ],
        WriteOptions::default(),
    );
    assert!(matches!(result, Err(Error::FileNotFound(_, _))));
    assert_eq!(volume.get("main", "streamed").unwrap(), b"streamed-a");

    drop(volume);
    let volume = Volume::open(_temp.path().join("volume")).unwrap();
    assert_eq!(volume.get("main", "streamed").unwrap(), b"streamed-a");
    assert_eq!(volume.get("side", "streamed").unwrap().len(), 300_000);
}

#[test]
fn dag_large_values_spool_and_stream_to_writes() {
    let (_temp, volume) = new_volume();
    // 2 MiB pattern: above the 1 MiB DAG spool threshold on every path.
    let big: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    volume.put("main", "big", big.clone()).unwrap();

    let operations = vec![
        banyan::DagOp::Read {
            id: "read-big".into(),
            path: "big".into(),
            worldline: None,
            depends_on: Vec::new(),
        },
        banyan::DagOp::Slice {
            id: "slice".into(),
            input: "read-big".into(),
            offset: 1000,
            len: 500_000,
            depends_on: Vec::new(),
        },
        banyan::DagOp::Concat {
            id: "doubled".into(),
            inputs: vec!["slice".into(), "slice".into()],
            depends_on: Vec::new(),
        },
        banyan::DagOp::Hash {
            id: "hash".into(),
            input: "doubled".into(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-doubled".into(),
            path: "doubled".into(),
            worldline: None,
            input: Some("doubled".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
        banyan::DagOp::Write {
            id: "write-copy".into(),
            path: "copy".into(),
            worldline: None,
            input: Some("read-big".into()),
            text: None,
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        },
    ];
    banyan::execute_dag(&volume, &operations, Default::default()).expect("execute dag");

    let mut expected = big[1000..501_000].to_vec();
    expected.extend_from_slice(&big[1000..501_000]);
    assert_eq!(volume.get("main", "doubled").unwrap(), expected);
    assert_eq!(volume.get("main", "copy").unwrap(), big);
}

#[test]
fn dag_streaming_replace_hex_and_reverse_on_large_values() {
    let (_temp, volume) = new_volume();
    let text = "abcd".repeat(512 * 1024);
    volume
        .put("main", "text", text.as_bytes().to_vec())
        .unwrap();

    let write = |id: &str, path: &str, input: &str| banyan::DagOp::Write {
        id: id.into(),
        path: path.into(),
        worldline: None,
        input: Some(input.into()),
        text: None,
        hex: None,
        attrs: Default::default(),
        provenance: Vec::new(),
        depends_on: Vec::new(),
    };
    let operations = vec![
        banyan::DagOp::Read {
            id: "read-text".into(),
            path: "text".into(),
            worldline: None,
            depends_on: Vec::new(),
        },
        banyan::DagOp::Replace {
            id: "replaced".into(),
            input: "read-text".into(),
            needle: "abcd".into(),
            replacement: "xy".into(),
            depends_on: Vec::new(),
        },
        write("write-replaced", "replaced", "replaced"),
        banyan::DagOp::Slice {
            id: "slice".into(),
            input: "read-text".into(),
            offset: 3,
            len: 100_003,
            depends_on: Vec::new(),
        },
        banyan::DagOp::HexEncode {
            id: "hex".into(),
            input: "slice".into(),
            depends_on: Vec::new(),
        },
        write("write-hex", "hex", "hex"),
        banyan::DagOp::Reverse {
            id: "reversed".into(),
            input: "slice".into(),
            depends_on: Vec::new(),
        },
        write("write-reversed", "reversed", "reversed"),
        banyan::DagOp::HexDecode {
            id: "roundtrip".into(),
            input: "hex".into(),
            depends_on: Vec::new(),
        },
        write("write-roundtrip", "roundtrip", "roundtrip"),
    ];
    banyan::execute_dag(&volume, &operations, Default::default()).expect("execute dag");

    let replaced = volume.get("main", "replaced").unwrap();
    let expected_replaced = "xy".repeat(512 * 1024).into_bytes();
    assert_eq!(replaced.len(), expected_replaced.len(), "replaced length");
    if let Some(at) = replaced
        .iter()
        .zip(expected_replaced.iter())
        .position(|(a, b)| a != b)
    {
        panic!(
            "replaced first mismatch at {at}: got {:?}, want {:?}",
            &replaced[at.saturating_sub(8)..(at + 8).min(replaced.len())],
            &expected_replaced[at.saturating_sub(8)..(at + 8).min(expected_replaced.len())]
        );
    }
    let slice = &text.as_bytes()[3..3 + 100_003];
    let expected_hex: Vec<u8> = slice
        .iter()
        .flat_map(|b| format!("{b:02x}").into_bytes())
        .collect();
    assert_eq!(volume.get("main", "hex").unwrap(), expected_hex);
    let mut expected_reversed = slice.to_vec();
    expected_reversed.reverse();
    assert_eq!(volume.get("main", "reversed").unwrap(), expected_reversed);
    assert_eq!(volume.get("main", "roundtrip").unwrap(), slice);
}

#[test]
fn gc_defers_mostly_live_slabs_until_forced() {
    let (_temp, volume) = new_volume();
    let mut writes: Vec<WriteFile> = (0..9)
        .map(|i| WriteFile::new(format!("keep-{i}"), vec![b'a' + i as u8; 4096]))
        .collect();
    writes.push(WriteFile::new("dead", vec![b'z'; 4096]));
    volume.put_batch("main", writes).unwrap();
    volume.delete_batch("main", &["dead".to_string()]).unwrap();
    let chunks_before = volume.stats("main").unwrap().unique_chunks;
    assert!(chunks_before >= 10);

    // The single slab is ~90% live: default grading defers it.
    let report = volume
        .collect_garbage_with_options(banyan::GcOptions {
            reclaim_history: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(report.dead_chunks, 0);
    assert_eq!(report.deferred_chunks, 1);
    assert_eq!(report.slabs_deferred, 1);
    assert_eq!(report.copied_chunks, 0);
    assert_eq!(report.slabs_after, report.slabs_before);
    // Deferred dead chunks remain indexed for a later collection.
    assert_eq!(volume.stats("main").unwrap().unique_chunks, chunks_before);
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);

    // Forced collection reclaims regardless of grading.
    let report = volume
        .collect_garbage_with_options(banyan::GcOptions {
            force: true,
            reclaim_history: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(report.dead_chunks, 1);
    assert_eq!(report.deferred_chunks, 0);
    assert_eq!(report.copied_chunks, 9);
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    assert_eq!(volume.get("main", "keep-3").unwrap(), vec![b'a' + 3; 4096]);
    assert!(volume.get("main", "dead").is_err());
}

#[test]
fn historical_open_replays_from_nearest_checkpoint() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"1".to_vec()).unwrap();
    volume.put("main", "b", b"2".to_vec()).unwrap();
    assert_eq!(volume.checkpoint().unwrap(), 2);
    volume.put("main", "a", b"3".to_vec()).unwrap();
    volume.put("main", "c", b"4".to_vec()).unwrap();
    assert_eq!(volume.checkpoint().unwrap(), 4);
    volume.put("main", "a", b"5".to_vec()).unwrap();
    drop(volume);
    let root = _temp.path().join("volume");

    let at = |tx: u64| Volume::open_at(&root, tx).unwrap();
    assert_eq!(at(1).get("main", "a").unwrap(), b"1");
    assert!(at(1).get("main", "b").is_err());
    assert_eq!(at(2).get("main", "a").unwrap(), b"1");
    assert_eq!(at(2).get("main", "b").unwrap(), b"2");
    assert!(at(2).get("main", "c").is_err());
    assert_eq!(at(3).get("main", "a").unwrap(), b"3");
    assert_eq!(at(3).get("main", "b").unwrap(), b"2");
    assert!(at(3).get("main", "c").is_err());
    assert_eq!(at(4).get("main", "a").unwrap(), b"3");
    assert_eq!(at(4).get("main", "c").unwrap(), b"4");
    assert_eq!(at(5).get("main", "a").unwrap(), b"5");
    assert_eq!(at(5).get("main", "c").unwrap(), b"4");

    // Writable reopen still sees the head state and can write.
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"5");
    volume.put("main", "a", b"6".to_vec()).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"6");
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn chunks_compress_at_rest_and_roundtrip() {
    let (_temp, volume) = new_volume();
    // Highly compressible 256 KiB payload (one logical chunk region) plus an
    // incompressible-random file that must fall back to raw tagged storage.
    let compressible = "abcd".repeat(64 * 1024).into_bytes();
    let mut randomish: Vec<u8> = Vec::with_capacity(128 * 1024);
    let mut state = 0x1234_5678u32;
    for _ in 0..128 * 1024 {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        randomish.push((state >> 24) as u8);
    }
    volume.put("main", "text", compressible.clone()).unwrap();
    volume.put("main", "rand", randomish.clone()).unwrap();

    let stats = volume.stats("main").unwrap();
    assert!(
        stats.slab_bytes < (compressible.len() + randomish.len()) as u64,
        "compressed slabs should be smaller than logical bytes: {}",
        stats.slab_bytes
    );
    assert_eq!(volume.get("main", "text").unwrap(), compressible);
    assert_eq!(volume.get("main", "rand").unwrap(), randomish);
    // Range reads decode compressed chunks and slice logically.
    assert_eq!(
        volume.read_range("main", "text", 100, 1000).unwrap(),
        compressible[100..1100]
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    drop(volume);

    let volume = Volume::open(_temp.path().join("volume")).unwrap();
    assert_eq!(volume.get("main", "text").unwrap(), compressible);
    assert_eq!(volume.get("main", "rand").unwrap(), randomish);
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);

    // GC copies compressed chunks forward correctly.
    volume.delete_batch("main", &["rand".to_string()]).unwrap();
    volume
        .collect_garbage_with_options(banyan::GcOptions {
            force: true,
            reclaim_history: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(volume.get("main", "text").unwrap(), compressible);
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn chunks_are_encrypted_at_rest_and_tampering_detected() {
    let (_temp, volume) = new_volume();
    let secret = b"TOP-SECRET-PLAINTEXT-MARKER-0123456789".repeat(64);
    volume.put("main", "secret", secret.clone()).unwrap();
    assert_eq!(volume.get("main", "secret").unwrap(), secret);
    let root = _temp.path().join("volume");
    drop(volume);

    // No plaintext bytes appear in any slab file.
    let slab_dir = root.join("slabs");
    let mut slab_bytes = Vec::new();
    for entry in std::fs::read_dir(&slab_dir).unwrap() {
        slab_bytes.extend_from_slice(&std::fs::read(entry.unwrap().path()).unwrap());
    }
    assert!(
        !slab_bytes
            .windows(b"TOP-SECRET-PLAINTEXT-MARKER".len())
            .any(|w| w == b"TOP-SECRET-PLAINTEXT-MARKER"),
        "plaintext leaked into slab storage"
    );

    // Reopen decrypts transparently.
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "secret").unwrap(), secret);
    assert_eq!(
        volume.read_range("main", "secret", 10, 20).unwrap(),
        secret[10..30]
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    drop(volume);

    // Flip one byte inside the slab payload: authentication must fail and
    // verify must report the chunk bad rather than returning forged bytes.
    let slab_path = std::fs::read_dir(&slab_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = std::fs::read(&slab_path).unwrap();
    let flip_at = bytes.len() / 2;
    bytes[flip_at] ^= 0xff;
    std::fs::write(&slab_path, &bytes).unwrap();

    let volume = Volume::open(&root).unwrap();
    let report = volume.verify().unwrap();
    assert!(
        report.bad_chunks >= 1,
        "tampered chunk not detected: {report:?}"
    );
}

#[test]
fn replicate_to_syncs_and_verifies_destination() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"alpha".to_vec()).unwrap();
    volume.put("main", "b", vec![7u8; 100_000]).unwrap();
    let dest = _temp.path().join("replica");

    let report = volume.replicate_to(&dest).unwrap();
    assert_eq!(report.bad_chunks, 0);
    assert!(report.verified_chunks >= 2);
    assert_eq!(report.source_last_tx, report.destination_last_tx);
    assert!(report.backup.files_copied >= 3);

    let replica = Volume::open_read_only(&dest).unwrap();
    assert_eq!(replica.get("main", "a").unwrap(), b"alpha");
    assert_eq!(replica.get("main", "b").unwrap(), vec![7u8; 100_000]);
    drop(replica);

    // Incremental re-sync after more writes; replica promotes and serves.
    volume.put("main", "a", b"beta".to_vec()).unwrap();
    volume.delete_batch("main", &["b".to_string()]).unwrap();
    let report = volume.replicate_to(&dest).unwrap();
    assert_eq!(report.bad_chunks, 0);
    assert!(report.destination_last_tx > report.source_last_tx - 1);
    let replica = Volume::open(&dest).unwrap();
    assert_eq!(replica.get("main", "a").unwrap(), b"beta");
    assert!(replica.get("main", "b").is_err());
    assert_eq!(replica.verify().unwrap().bad_chunks, 0);
    replica.put("main", "c", b"promoted".to_vec()).unwrap();
    assert_eq!(replica.get("main", "c").unwrap(), b"promoted");
}

#[test]
fn corrupt_manifest_falls_back_to_journal_replay() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"1".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "a", b"2".to_vec()).unwrap();
    drop(volume);

    // Destroy every manifest: opens must fall back to journal replay (the
    // manifest is only an accelerator) rather than failing.
    let root = _temp.path().join("volume");
    for entry in std::fs::read_dir(root.join("manifests")).unwrap() {
        std::fs::write(entry.unwrap().path(), b"not a manifest").unwrap();
    }
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"2");
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);

    // A fresh checkpoint writes a readable manifest again.
    drop(volume);
    let volume = Volume::open(&root).unwrap();
    volume.checkpoint().unwrap();
    drop(volume);
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"2");
}

/// DAG variant of the kill soak: the child executes small write graphs in a
/// loop and is SIGKILLed at varied delays. After every kill the volume must
/// reopen, verify clean, show one complete generation in both files, keep
/// every journaled DAG-execution record consistent with the recovered
/// transaction head, and accept new DAG work.
#[test]
fn sigkill_during_dag_execution_keeps_history_consistent() {
    if let Some(child_root) = std::env::var_os("BANYAN_SOAK_DAG_VOLUME") {
        let volume = Volume::open(child_root).expect("child open");
        for generation in 1..100_000u64 {
            let payload = String::from_utf8(soak_payload(generation)).unwrap();
            let operations = vec![
                banyan::DagOp::Write {
                    id: "wa".into(),
                    path: "gen-a".into(),
                    worldline: None,
                    input: None,
                    text: Some(payload.clone()),
                    hex: None,
                    attrs: Default::default(),
                    provenance: Vec::new(),
                    depends_on: Vec::new(),
                },
                banyan::DagOp::Write {
                    id: "wb".into(),
                    path: "gen-b".into(),
                    worldline: None,
                    input: None,
                    text: Some(payload),
                    hex: None,
                    attrs: Default::default(),
                    provenance: Vec::new(),
                    depends_on: Vec::new(),
                },
            ];
            if banyan::execute_dag(&volume, &operations, Default::default()).is_err() {
                std::process::exit(3);
            }
            if generation == 1 {
                if let Ok(ready) = std::env::var("BANYAN_SOAK_READY") {
                    let _ = std::fs::write(ready, b"ready");
                }
            }
        }
        std::process::exit(0);
    }

    let exe = std::env::current_exe().expect("current exe");
    let mut max_generation = 0u64;
    let mut round = 0u64;
    while round < 6 || (max_generation == 0 && round < 18) {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        {
            let volume = Volume::create(&root).expect("create volume");
            let payload = soak_payload(0);
            volume
                .put_batch(
                    "main",
                    vec![
                        WriteFile::new("gen-a", payload.clone()),
                        WriteFile::new("gen-b", payload),
                    ],
                )
                .expect("initial batch");
        }

        let mut child = std::process::Command::new(&exe)
            .args([
                "sigkill_during_dag_execution_keeps_history_consistent",
                "--exact",
                "--nocapture",
            ])
            .env("BANYAN_SOAK_DAG_VOLUME", &root)
            .env("BANYAN_SOAK_CHILD", "1")
            .env("BANYAN_SOAK_READY", temp.path().join("ready"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn soak child");
        wait_for_soak_ready(&temp.path().join("ready"));
        let delay_ms = if round < 6 {
            10 + (round * 53 + 7) % 70
        } else if round < 12 {
            300
        } else {
            1000
        };
        std::thread::sleep(std::time::Duration::from_millis(delay_ms));
        child.kill().expect("sigkill soak child");
        let _ = child.wait();

        let volume = Volume::open(&root).expect("reopen after kill");
        assert_eq!(volume.verify().unwrap().bad_chunks, 0, "round {round}");
        let a = volume.get("main", "gen-a").expect("read gen-a");
        let b = volume.get("main", "gen-b").expect("read gen-b");
        assert_eq!(a, b, "split generation in round {round}");
        max_generation = max_generation.max(parse_soak_generation(&a));

        let head = volume.stats("main").unwrap().last_tx;
        for record in volume.dag_history().unwrap() {
            assert!(record.tx <= head, "history tx beyond recovered head");
            for (_, tx) in &record.transactions {
                assert!(*tx <= head, "history transaction beyond recovered head");
            }
        }

        // The recovered volume accepts new DAG work.
        let payload = String::from_utf8(soak_payload(999)).unwrap();
        let operations = vec![banyan::DagOp::Write {
            id: "after".into(),
            path: "gen-a".into(),
            worldline: None,
            input: None,
            text: Some(payload),
            hex: None,
            attrs: Default::default(),
            provenance: Vec::new(),
            depends_on: Vec::new(),
        }];
        banyan::execute_dag(&volume, &operations, Default::default()).expect("dag after kill");
        round += 1;
    }
    assert!(
        max_generation >= 1,
        "dag soak child never committed a generation"
    );
}

/// Extended endurance soak (ignored by default; run with
/// `forge test -- --ignored long_soak`): alternates the batch and DAG
/// SIGKILL harnesses for roughly two minutes, verifying full consistency
/// after every kill. Intended as a pre-deployment gate on the build host.
#[test]
#[ignore = "long-running endurance soak"]
fn long_soak_survives_repeated_sigkill_rounds() {
    let exe = std::env::current_exe().expect("current exe");
    let started = std::time::Instant::now();
    let budget = std::time::Duration::from_secs(120);
    let mut round = 0u64;
    while started.elapsed() < budget {
        round += 1;
        let use_dag = round % 2 == 0;
        let (test_name, env_key) = if use_dag {
            (
                "sigkill_during_dag_execution_keeps_history_consistent",
                "BANYAN_SOAK_DAG_VOLUME",
            )
        } else {
            (
                "sigkill_during_atomic_batches_always_reopens_consistent",
                "BANYAN_SOAK_VOLUME",
            )
        };
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("volume");
        {
            let volume = Volume::create(&root).expect("create volume");
            let payload = soak_payload(0);
            volume
                .put_batch(
                    "main",
                    vec![
                        WriteFile::new("gen-a", payload.clone()),
                        WriteFile::new("gen-b", payload),
                    ],
                )
                .expect("initial batch");
        }
        let mut child = std::process::Command::new(&exe)
            .args([test_name, "--exact", "--nocapture"])
            .env(env_key, &root)
            .env("BANYAN_SOAK_CHILD", "1")
            .env("BANYAN_SOAK_READY", temp.path().join("ready"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn soak child");
        wait_for_soak_ready(&temp.path().join("ready"));
        let delay_ms = 15 + (round * 71) % 400;
        std::thread::sleep(std::time::Duration::from_millis(delay_ms));
        child.kill().expect("sigkill soak child");
        let _ = child.wait();

        let volume = Volume::open(&root).expect("reopen after kill");
        assert_eq!(
            volume.verify().unwrap().bad_chunks,
            0,
            "bad chunks in long soak round {round}"
        );
        let a = volume.get("main", "gen-a").expect("read gen-a");
        let b = volume.get("main", "gen-b").expect("read gen-b");
        assert_eq!(a, b, "split generation in long soak round {round}");
        parse_soak_generation(&a);
        let head = volume.stats("main").unwrap().last_tx;
        for record in volume.dag_history().unwrap() {
            assert!(record.tx <= head, "history beyond head in round {round}");
        }
        eprintln!(
            "long soak round {round} ({}) ok at {:?}",
            if use_dag { "dag" } else { "batch" },
            started.elapsed()
        );
    }
    assert!(round >= 10, "long soak completed only {round} rounds");
}

#[test]
fn promote_replica_requires_quiesced_source_and_clean_replica() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"alpha".to_vec()).unwrap();
    let root = _temp.path().join("volume");
    let dest = _temp.path().join("replica");
    volume.replicate_to(&dest).unwrap();

    // Source still held open by this process (writer lock): promotion must
    // refuse rather than create a divergent second writer.
    let refused = Volume::promote_replica(&root, &dest);
    assert!(
        matches!(refused, Err(Error::InvalidInput(_))),
        "{refused:?}"
    );
    drop(volume);

    // Corrupt a replica slab byte: promotion must refuse on verification.
    let slab_path = std::fs::read_dir(dest.join("slabs"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = std::fs::read(&slab_path).unwrap();
    let at = bytes.len() / 2;
    bytes[at] ^= 0xff;
    std::fs::write(&slab_path, &bytes).unwrap();
    let refused = Volume::promote_replica(&root, &dest);
    assert!(refused.is_err(), "{refused:?}");

    // Repair by removing the corrupt replica slab (backup sync is
    // size-based, so same-size corruption is detected, not auto-healed)
    // and re-replicating from a fresh source handle, then promote.
    std::fs::remove_file(&slab_path).unwrap();
    let volume = Volume::open(&root).unwrap();
    volume.replicate_to(&dest).unwrap();
    drop(volume);
    let report = Volume::promote_replica(&root, &dest).unwrap();
    assert_eq!(report.bad_chunks, 0);
    assert!(report.tx >= 1);
    let promoted = Volume::open(&dest).unwrap();
    assert_eq!(promoted.get("main", "a").unwrap(), b"alpha");
    promoted
        .put("main", "b", b"after-promotion".to_vec())
        .unwrap();
    assert_eq!(promoted.get("main", "b").unwrap(), b"after-promotion");
}

#[test]
fn merge_uses_dag_common_ancestor_across_interleaved_merges() {
    let (_temp, volume) = new_volume();
    volume.put("main", "x", b"1".to_vec()).unwrap();
    volume.put("main", "y", b"1".to_vec()).unwrap();
    volume.fork("main", "branch").unwrap();

    // branch -> main, then main -> branch: both histories converge.
    volume.put("branch", "x", b"2".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert!(report.conflicts.is_empty());
    volume.put("main", "y", b"2".to_vec()).unwrap();
    let report = volume
        .merge("main", "branch", MergePreference::Strict)
        .unwrap();
    assert!(report.conflicts.is_empty());

    // Only branch edits y after the interleave. The stale per-pair base
    // (branch snapshot at the first merge, y=1) would conflict here; the
    // DAG common ancestor (main at the second merge, y=2) merges cleanly.
    volume.put("branch", "y", b"3".to_vec()).unwrap();
    let report = volume
        .merge("branch", "main", MergePreference::Strict)
        .unwrap();
    assert!(
        report.conflicts.is_empty(),
        "conflicts: {:?}",
        report.conflicts
    );
    assert_eq!(volume.get("main", "y").unwrap(), b"3");
    assert_eq!(volume.get("main", "x").unwrap(), b"2");
}

const READ_FILE_WAT: &str = r#"
(module
  (import "banyan" "read_file" (func $read_file (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 2048) "secret.txt")
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
    (local $n i32)
    (local.set $n
      (call $read_file (i32.const 2048) (i32.const 10) (i32.const 4096) (i32.const 8192)))
    (i64.or
      (i64.shl (i64.extend_i32_u (i32.const 4096)) (i64.const 32))
      (i64.extend_i32_u (local.get $n)))))
"#;

#[test]
fn wasm_effects_read_only_allowlisted_files() {
    let (_temp, volume) = new_volume();
    volume
        .put(
            "main",
            "modules/reader.wat",
            READ_FILE_WAT.as_bytes().to_vec(),
        )
        .unwrap();
    volume
        .put("main", "secret.txt", b"s3cr3t-guest-data".to_vec())
        .unwrap();
    volume.put("main", "input.bin", b"go".to_vec()).unwrap();

    let ops = |effects: Vec<String>| {
        vec![
            banyan::DagOp::Read {
                id: "input".into(),
                path: "input.bin".into(),
                worldline: None,
                depends_on: vec![],
            },
            banyan::DagOp::Wasm {
                id: "transform".into(),
                input: "input".into(),
                module: "modules/reader.wat".into(),
                worldline: None,
                fuel: Some(1_000_000),
                max_memory: Some(1024 * 1024),
                max_output: Some(1024 * 1024),
                effects,
                max_file_bytes: Some(4096),
                write_effects: vec![],
                max_write_bytes: None,
                tx: false,
                depends_on: vec![],
            },
            banyan::DagOp::Write {
                id: "write".into(),
                path: "output.bin".into(),
                worldline: None,
                input: Some("transform".into()),
                text: None,
                hex: None,
                attrs: Default::default(),
                provenance: Vec::new(),
                depends_on: vec![],
            },
        ]
    };

    // Allowlisted read succeeds and sees committed logical state.
    banyan::execute_dag(&volume, &ops(vec!["secret.txt".into()]), Default::default())
        .expect("effectful dag");
    assert_eq!(
        volume.get("main", "output.bin").unwrap(),
        b"s3cr3t-guest-data"
    );

    // Without the effect declaration the import cannot be satisfied.
    assert!(banyan::execute_dag(&volume, &ops(vec![]), Default::default()).is_err());

    // A different allowlist entry does not cover secret.txt.
    assert!(
        banyan::execute_dag(&volume, &ops(vec!["input.bin".into()]), Default::default()).is_err()
    );
}

#[test]
fn wasm_legacy_agentfs_import_module_remains_supported() {
    let (_temp, volume) = new_volume();
    let legacy_module = READ_FILE_WAT.replace(
        "(import \"banyan\" \"read_file\"",
        "(import \"agentfs\" \"read_file\"",
    );
    assert_ne!(legacy_module, READ_FILE_WAT);
    volume
        .put(
            "main",
            "modules/legacy-reader.wat",
            legacy_module.as_bytes().to_vec(),
        )
        .unwrap();
    volume
        .put("main", "secret.txt", b"legacy-guest-data".to_vec())
        .unwrap();
    volume.put("main", "input.bin", b"go".to_vec()).unwrap();

    banyan::execute_dag(
        &volume,
        &[
            banyan::DagOp::Read {
                id: "input".into(),
                path: "input.bin".into(),
                worldline: None,
                depends_on: vec![],
            },
            banyan::DagOp::Wasm {
                id: "transform".into(),
                input: "input".into(),
                module: "modules/legacy-reader.wat".into(),
                worldline: None,
                fuel: Some(1_000_000),
                max_memory: Some(1024 * 1024),
                max_output: Some(1024 * 1024),
                effects: vec!["secret.txt".into()],
                max_file_bytes: Some(4096),
                write_effects: vec![],
                max_write_bytes: None,
                tx: false,
                depends_on: vec![],
            },
            banyan::DagOp::Write {
                id: "write".into(),
                path: "legacy-output.bin".into(),
                worldline: None,
                input: Some("transform".into()),
                text: None,
                hex: None,
                attrs: Default::default(),
                provenance: Vec::new(),
                depends_on: vec![],
            },
        ],
        Default::default(),
    )
    .expect("legacy agentfs import executes");
    assert_eq!(
        volume.get("main", "legacy-output.bin").unwrap(),
        b"legacy-guest-data"
    );
}

const WRITE_FILE_WAT: &str = r#"
(module
  (import "banyan" "write_file" (func $write_file (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 2048) "written-by-guest.txt")
  (data (i32.const 4096) "guest-payload-123")
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
    (local $rc i32)
    (local.set $rc
      (call $write_file (i32.const 2048) (i32.const 20) (i32.const 4096) (i32.const 17)))
    (i64.or
      (i64.shl (i64.extend_i32_u (i32.const 1024)) (i64.const 32))
      (i64.extend_i32_u (local.get $rc)))))
"#;

#[test]
fn wasm_write_effects_stage_into_overlay() {
    let (_temp, volume) = new_volume();
    volume
        .put(
            "main",
            "modules/writer.wat",
            WRITE_FILE_WAT.as_bytes().to_vec(),
        )
        .unwrap();

    let ops = |write_effects: Vec<String>| {
        vec![
            banyan::DagOp::Const {
                id: "input".into(),
                text: Some("go".into()),
                hex: None,
            },
            banyan::DagOp::Wasm {
                id: "transform".into(),
                input: "input".into(),
                module: "modules/writer.wat".into(),
                worldline: None,
                fuel: Some(1_000_000),
                max_memory: Some(1024 * 1024),
                max_output: Some(1024 * 1024),
                effects: vec![],
                max_file_bytes: None,
                write_effects,
                max_write_bytes: Some(4096),
                tx: false,
                depends_on: vec![],
            },
            banyan::DagOp::Read {
                id: "read-back".into(),
                path: "written-by-guest.txt".into(),
                worldline: None,
                depends_on: vec!["transform".into()],
            },
            banyan::DagOp::Write {
                id: "write".into(),
                path: "output.txt".into(),
                worldline: None,
                input: Some("read-back".into()),
                text: None,
                hex: None,
                attrs: Default::default(),
                provenance: Vec::new(),
                depends_on: vec![],
            },
        ]
    };

    // Undeclared write effect: the import cannot be satisfied.
    assert!(banyan::execute_dag(&volume, &ops(vec![]), Default::default()).is_err());
    // Wrong allowlist entry: guest write is denied at runtime.
    assert!(banyan::execute_dag(
        &volume,
        &ops(vec!["somewhere-else.txt".into()]),
        Default::default()
    )
    .is_err());
    assert!(volume.get("main", "written-by-guest.txt").is_err());

    // Declared write effect: guest write stages into the overlay, is
    // visible to the dependent read, and commits with the graph flush.
    banyan::execute_dag(
        &volume,
        &ops(vec!["written-by-guest.txt".into()]),
        Default::default(),
    )
    .expect("write-effect dag");
    assert_eq!(
        volume.get("main", "written-by-guest.txt").unwrap(),
        b"guest-payload-123"
    );
    assert_eq!(
        volume.get("main", "output.txt").unwrap(),
        b"guest-payload-123"
    );
    let provenance = volume
        .stat("main", "written-by-guest.txt")
        .unwrap()
        .provenance;
    assert!(provenance.iter().any(
        |entry| entry.kind == "banyan.wasm_write" && entry.reference == "written-by-guest.txt"
    ));
}

#[test]
fn backup_prunes_obsolete_destination_slabs_after_verified_sync() {
    let (_temp, volume) = new_volume();
    volume.put("main", "keep", b"keep-bytes".to_vec()).unwrap();
    volume.put("main", "dead", b"dead-bytes".to_vec()).unwrap();
    let dest = _temp.path().join("backup");
    let first = volume.backup_to(&dest).unwrap();
    assert_eq!(first.files_pruned, 0);

    // GC on the source rewrites the slab, obsoleting the destination copy.
    volume.delete_batch("main", &["dead".to_string()]).unwrap();
    volume
        .collect_garbage_with_options(banyan::GcOptions {
            force: true,
            reclaim_history: true,
            ..Default::default()
        })
        .unwrap();
    let source_slabs = |root: &std::path::Path| {
        let mut names: Vec<String> = std::fs::read_dir(root.join("slabs"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    assert_ne!(
        source_slabs(&_temp.path().join("volume")),
        source_slabs(&dest),
        "fixture expects GC to change the source slab set"
    );

    let second = volume.backup_to(&dest).unwrap();
    assert!(second.files_pruned >= 1, "expected pruning: {second:?}");
    assert_eq!(
        source_slabs(&_temp.path().join("volume")),
        source_slabs(&dest)
    );
    let restored = Volume::open_read_only(&dest).unwrap();
    assert_eq!(restored.get("main", "keep").unwrap(), b"keep-bytes");
    assert_eq!(restored.verify().unwrap().bad_chunks, 0);
}

/// Corruption fuzz: flipping/truncating random bytes anywhere in a copied
/// volume must never panic and never return silently-wrong file contents.
/// Every outcome is acceptable except those two: open fails, get fails, or
/// get returns exactly one of the committed generations.
#[test]
fn random_corruption_never_panics_or_returns_wrong_bytes() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    let v1 = b"generation-one".repeat(64);
    let v2 = b"generation-two".repeat(64);
    let v3 = b"generation-three".repeat(64);
    volume.put("main", "f", v1.clone()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "f", v2.clone()).unwrap();
    volume.put("main", "g", b"other-file".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "f", v3.clone()).unwrap();
    drop(volume);

    let allowed: Vec<&[u8]> = vec![&v1, &v2, &v3];
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let copy_volume = |dst: &Path| {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(&root).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                let sub = dst.join(entry.file_name());
                std::fs::create_dir_all(&sub).unwrap();
                for inner in std::fs::read_dir(&path).unwrap() {
                    let inner = inner.unwrap();
                    std::fs::copy(inner.path(), sub.join(inner.file_name())).unwrap();
                }
            } else {
                std::fs::copy(&path, dst.join(entry.file_name())).unwrap();
            }
        }
    };

    for iteration in 0..300 {
        let scratch = tempfile::tempdir().unwrap();
        let copy_root = scratch.path().join("volume");
        copy_volume(&copy_root);

        // Collect every file, mutate a few random bytes in a random file.
        let mut files: Vec<std::path::PathBuf> = Vec::new();
        for entry in std::fs::read_dir(&copy_root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                for inner in std::fs::read_dir(&path).unwrap() {
                    files.push(inner.unwrap().path());
                }
            } else {
                files.push(path);
            }
        }
        files.sort();
        let target = files[(next() as usize) % files.len()].clone();
        let mut bytes = std::fs::read(&target).unwrap();
        if !bytes.is_empty() {
            let flips = 1 + (next() % 8) as usize;
            for _ in 0..flips {
                let at = (next() as usize) % bytes.len();
                bytes[at] ^= (next() as u8) | 1;
            }
            if next() % 4 == 0 {
                let keep = (next() as usize) % (bytes.len() + 1);
                bytes.truncate(keep);
            }
            std::fs::write(&target, &bytes).unwrap();
        }

        let opened = Volume::open(&copy_root);
        match opened {
            Err(_) => continue,
            Ok(volume) => {
                // verify must complete (report) or error cleanly — never panic.
                let _ = volume.verify();
                if let Ok(got) = volume.get("main", "f") {
                    assert!(
                        allowed.contains(&got.as_slice()),
                        "iteration {iteration}: silently wrong bytes ({} bytes): {:02x?}",
                        got.len(),
                        &got[..got.len().min(16)]
                    );
                }
            }
        }
    }
}

#[test]
fn prune_journal_before_discards_covered_segments_safely() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"1".to_vec()).unwrap();
    volume.put("main", "a", b"2".to_vec()).unwrap();
    assert_eq!(volume.checkpoint().unwrap(), 2);
    volume.put("main", "a", b"3".to_vec()).unwrap();
    volume.put("main", "a", b"4".to_vec()).unwrap();
    let root = _temp.path().join("volume");
    let journal_dir = root.join("journal");
    let segment_count = |root: &std::path::Path| {
        std::fs::read_dir(root.join("journal"))
            .unwrap()
            .filter(|entry| is_journal_segment_path(&entry.as_ref().unwrap().path()))
            .count()
    };
    assert!(segment_count(&root) >= 2);

    // Pruning beyond the newest checkpoint is refused.
    assert!(matches!(
        volume.prune_journal_before(99),
        Err(Error::InvalidInput(_))
    ));

    // WAL payloads must be materialized before their segments are prunable.
    volume.backfill_journal().unwrap();
    let removed = volume.prune_journal_before(2).unwrap();
    assert!(removed >= 1, "expected the tx<=2 segment to be removed");
    assert!(segment_count(&root) < 2);
    // Idempotent: the watermark already covers tx 2.
    assert_eq!(volume.prune_journal_before(2).unwrap(), 0);
    drop(volume);

    // Head opens and at-or-after-watermark history keep working.
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"4");
    drop(volume);
    assert_eq!(
        Volume::open_at(&root, 2).unwrap().get("main", "a").unwrap(),
        b"2"
    );
    assert_eq!(
        Volume::open_at(&root, 3).unwrap().get("main", "a").unwrap(),
        b"3"
    );
    // Below the watermark: loud refusal, never a wrong replay.
    assert!(matches!(
        Volume::open_at(&root, 1),
        Err(Error::InvalidInput(_))
    ));
    assert!(journal_dir.exists());
}

#[test]
fn prune_bounds_manifests_below_watermark_keeping_best_base() {
    let (_temp, volume) = new_volume();
    for generation in 1u8..=4 {
        volume
            .put("main", "a", generation.to_string().into_bytes())
            .unwrap();
        volume.checkpoint().unwrap(); // manifest at tx 1..=4
    }
    volume.backfill_journal().unwrap();
    let root = _temp.path().join("volume");
    let manifest_count = |root: &Path| {
        std::fs::read_dir(root.join("manifests"))
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().is_file())
            .count()
    };
    assert_eq!(manifest_count(&root), 4);

    // Prune to tx 3: manifests strictly below the watermark are M@1 and
    // M@2. Only the newest of them (M@2) may survive as a time-travel
    // base; M@1 is strictly useless and must be dropped so checkpoint
    // cadence cannot accumulate unbounded pinning manifests.
    let report = volume.prune_journal_before_report(3).unwrap();
    assert!(
        report.journal_segments_removed >= 1,
        "expected covered journal segments to be removed: {report:?}"
    );
    assert_eq!(
        report.manifests_removed, 1,
        "M@1 removal must be reported so maintenance can invalidate GC state: {report:?}"
    );
    assert!(report.changed());
    assert_eq!(
        manifest_count(&root),
        3,
        "M@1 must be pruned; M@2 (best below-watermark base), M@3, M@4 stay"
    );

    // Rolling the watermark forward must roll the cleanup with it:
    // below tx 4 the candidates are M@2 and M@3 — M@2 is dropped, M@3
    // becomes the retained best base.
    volume.prune_journal_before(4).unwrap();
    assert_eq!(
        manifest_count(&root),
        2,
        "rolling prune drops M@2; M@3 (best base) and M@4 (at watermark) stay"
    );
    drop(volume);

    // Replay at the watermark and at head still converges after the
    // cleanup, and below the watermark stays loudly refused.
    assert_eq!(
        Volume::open_at(&root, 4).unwrap().get("main", "a").unwrap(),
        b"4"
    );
    assert!(matches!(
        Volume::open_at(&root, 2),
        Err(Error::InvalidInput(_))
    ));
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"4");
}

#[test]
fn retention_watermark_lands_on_checkpoint_and_window_replays() {
    let (_temp, volume) = new_volume();
    for generation in 1u8..=6 {
        volume
            .put("main", "a", generation.to_string().into_bytes())
            .unwrap();
        if generation % 2 == 0 {
            volume.checkpoint().unwrap(); // manifests at tx 2, 4, 6
        }
    }
    volume.backfill_journal().unwrap();
    let root = _temp.path().join("volume");

    // The retention primitive picks the exact checkpoint a
    // reconstructible watermark must land on.
    assert_eq!(volume.newest_checkpoint_at_or_before(5).unwrap(), Some(4));
    assert_eq!(volume.newest_checkpoint_at_or_before(4).unwrap(), Some(4));
    assert_eq!(volume.newest_checkpoint_at_or_before(1).unwrap(), None);
    assert_eq!(volume.newest_checkpoint_tx().unwrap(), Some(6));

    // Pruning to the checkpoint-exact target must leave every
    // transaction inside the retained window replayable: the watermark
    // itself replays from its exact manifest, later transactions replay
    // from it plus the retained journal suffix.
    volume.prune_journal_before(4).unwrap();
    drop(volume);
    for tx in 4..=6u64 {
        let replayed = Volume::open_at(&root, tx).unwrap();
        assert_eq!(
            replayed.get("main", "a").unwrap(),
            tx.to_string().into_bytes().as_slice(),
            "open_at({tx}) inside the retained window must reconstruct"
        );
    }
    assert!(matches!(
        Volume::open_at(&root, 3),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn retention_checkpoint_selection_skips_unusable_manifests() {
    let (_temp, volume) = new_volume();
    for generation in 1u8..=4 {
        volume
            .put("main", "a", generation.to_string().into_bytes())
            .unwrap();
        if generation == 2 || generation == 4 {
            volume.checkpoint().unwrap(); // manifests at tx 2 and 4
        }
    }
    volume.backfill_journal().unwrap();
    let root = _temp.path().join("volume");
    let manifest4 = root.join("manifests/0000000000000004.manifest");
    assert!(manifest4.is_file());
    std::fs::write(&manifest4, b"not a usable manifest").unwrap();

    // The retention watermark chooser must use replay usability, not the
    // filename alone: tx 4 is corrupt, so the newest usable checkpoint is
    // tx 2 and pruning to the corrupt tx 4 boundary is refused fail-closed.
    assert_eq!(volume.newest_checkpoint_at_or_before(5).unwrap(), Some(2));
    assert_eq!(volume.newest_checkpoint_at_or_before(4).unwrap(), Some(2));
    assert_eq!(volume.newest_checkpoint_tx().unwrap(), Some(2));
    assert!(matches!(
        volume.prune_journal_before(4),
        Err(Error::InvalidInput(_))
    ));
    assert!(volume.prune_journal_before(2).is_ok());
}

#[test]
fn prune_retries_stranded_segments_below_the_watermark() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"1".to_vec()).unwrap();
    volume.put("main", "a", b"2".to_vec()).unwrap();
    assert_eq!(volume.checkpoint().unwrap(), 2);
    volume.put("main", "a", b"3".to_vec()).unwrap();
    let root = _temp.path().join("volume");
    let journal_dir = root.join("journal");
    let segment_count = |dir: &Path| {
        std::fs::read_dir(dir)
            .unwrap()
            .filter(|entry| is_journal_segment_path(&entry.as_ref().unwrap().path()))
            .count()
    };

    // Prune without backfilling first: the watermark durably advances to
    // 2, but journal2 segments whose payloads are still journal-resident
    // cannot delete — they strand underneath the watermark (the same
    // state a crash after the watermark rename leaves).
    let first = volume.prune_journal_before(2).unwrap();
    let count_after_first = segment_count(&journal_dir);
    // The retry is the whole point: before watermark-driven deletion, a
    // repeat prune at the same tx early-returned Ok(0) and the stranded
    // segments stayed pinned forever on an idle volume. Now the same-tx
    // retry after backfill must finish the deletion the first pass could
    // not.
    volume.backfill_journal().unwrap();
    let retry = volume.prune_journal_before(2).unwrap();
    let count_after_retry = segment_count(&journal_dir);
    assert!(
        first + retry >= 1,
        "some segment must delete across the two passes"
    );
    assert!(
        count_after_retry <= count_after_first,
        "retry must never resurrect segments"
    );
    if first == 0 {
        assert!(
            retry >= 1,
            "stranded segments must delete on the same-tx retry after backfill, got {retry}"
        );
        assert!(
            count_after_retry < count_after_first,
            "the stranded segment count must shrink"
        );
    }
    drop(volume);

    // Replay invariants are untouched: head converges, the watermark
    // transaction replays, below the watermark refuses loudly.
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "a").unwrap(), b"3");
    drop(volume);
    assert_eq!(
        Volume::open_at(&root, 2).unwrap().get("main", "a").unwrap(),
        b"2"
    );
    assert!(matches!(
        Volume::open_at(&root, 1),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn prune_watermark_skips_unusable_manifests_and_counts_manifest_cleanup() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a", b"1".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "a", b"2".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "a", b"3".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    assert_eq!(volume.head_tx(), 3);
    let root = _temp.path().join("volume");

    // Selection is usability-aware: with every manifest intact the newest
    // at-or-below 2 is tx 2; corrupting that manifest must fall back to
    // the usable tx-1 checkpoint, mirroring what replay would choose —
    // a watermark landing on the corrupt tx-2 manifest would be
    // unreconstructible after its covered segments are pruned.
    assert_eq!(volume.newest_checkpoint_at_or_before(2).unwrap(), Some(2));
    drop(volume);
    let tx2_manifest = std::fs::read_dir(root.join("manifests"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("0000000000000002")
        })
        .expect("tx-2 manifest exists");
    std::fs::write(&tx2_manifest, b"not a manifest").unwrap();
    let volume = Volume::open(&root).unwrap();
    assert_eq!(
        volume.newest_checkpoint_at_or_before(2).unwrap(),
        Some(1),
        "corrupt manifest must not anchor the prune watermark"
    );
    assert_eq!(volume.newest_checkpoint_at_or_before(3).unwrap(), Some(3));

    // Manifest cleanup unpins exactly like segment deletion. The detailed
    // report counts it separately so the daemon's collection-forcing cannot
    // miss a cleanup even when no journal segment was removable.
    let manifests_before = std::fs::read_dir(root.join("manifests")).unwrap().count();
    volume.backfill_journal().unwrap();
    let report = volume.prune_journal_before_report(3).unwrap();
    let manifests_after = std::fs::read_dir(root.join("manifests")).unwrap().count();
    let deleted_manifests = manifests_before - manifests_after;
    assert!(
        deleted_manifests >= 1,
        "below-watermark manifests must be trimmed (before={manifests_before} after={manifests_after})"
    );
    assert_eq!(
        report.manifests_removed, deleted_manifests,
        "manifest removals must be reported distinctly: {report:?}"
    );
    assert!(report.changed());
}

#[test]
fn journal_transaction_gap_fails_closed_on_replay() {
    std::env::set_var("BANYAN_JOURNAL_SEGMENT_BYTES", "4096");
    let result = journal_gap_inner();
    std::env::remove_var("BANYAN_JOURNAL_SEGMENT_BYTES");
    result.unwrap();
}

fn journal_gap_inner() -> Result<(), Box<dyn std::error::Error>> {
    let (_temp, volume) = new_volume();
    for batch in 0..20 {
        let writes: Vec<WriteFile> = (0..20)
            .map(|i| {
                WriteFile::new(
                    format!("gap/file-{batch}-{i}"),
                    vec![(batch * 20 + i) as u8; 512],
                )
            })
            .collect();
        volume.put_batch("main", writes)?;
    }
    let root = _temp.path().join("volume");
    drop(volume);

    // Remove the first tx-bearing segment (the v1 genesis segment is empty
    // after the N8 upgrade): later segments start at a transaction the
    // replayed state has never seen, so opening must fail closed rather than
    // silently fabricate a wrong state at a plausible head.
    let mut segments: Vec<_> = std::fs::read_dir(root.join("journal"))?
        .map(|entry| entry.expect("entry").path())
        .filter(|path| is_journal_segment_path(path))
        .collect();
    segments.sort();
    assert!(segments.len() >= 3, "need multiple segments for a gap");
    std::fs::remove_file(&segments[1])?;

    let error = match Volume::open(&root) {
        Ok(_) => panic!("gapped journal must not open"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("gap"),
        "unexpected error: {error}"
    );
    Ok(())
}

#[test]
fn journal_rotates_at_segment_size_threshold() {
    std::env::set_var("BANYAN_JOURNAL_SEGMENT_BYTES", "4096");
    let result = journal_rotation_inner();
    std::env::remove_var("BANYAN_JOURNAL_SEGMENT_BYTES");
    result.unwrap();
}

fn journal_rotation_inner() -> Result<(), Box<dyn std::error::Error>> {
    let (_temp, volume) = new_volume();
    for batch in 0..40 {
        let writes: Vec<WriteFile> = (0..20)
            .map(|i| {
                WriteFile::new(
                    format!("dir/file-{batch}-{i}"),
                    vec![(batch * 20 + i) as u8; 512],
                )
            })
            .collect();
        volume.put_batch("main", writes)?;
    }
    let root = _temp.path().join("volume");
    let segments = std::fs::read_dir(root.join("journal"))?
        .filter(|entry| is_journal_segment_path(&entry.as_ref().unwrap().path()))
        .count();
    assert!(
        segments >= 3,
        "expected rotation into >=3 segments, got {segments}"
    );
    drop(volume);

    let volume = Volume::open(&root)?;
    assert_eq!(volume.get("main", "dir/file-39-19")?.len(), 512);
    assert_eq!(volume.verify()?.bad_chunks, 0);
    // Checkpoint + prune still work across rotated segments.
    let tx = volume.checkpoint()?;
    let removed = volume.prune_journal_before(tx)?;
    assert!(
        removed >= 2,
        "expected rotated segments pruned, got {removed}"
    );
    drop(volume);
    let volume = Volume::open(&root)?;
    assert_eq!(volume.get("main", "dir/file-0-0")?.len(), 512);
    Ok(())
}

#[test]
fn rotate_encryption_key_reencrypts_and_preserves_data() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    let data = b"rotate-me-please-0123456789".repeat(100);
    volume.put("main", "secret", data.clone()).unwrap();
    volume.put("main", "small", b"x".to_vec()).unwrap();
    let key_before = std::fs::read(root.join("capability.key")).unwrap();
    // 32 raw key bytes + 4-byte CRC32 trailer.
    assert_eq!(key_before.len(), 36);

    volume.rotate_encryption_key().unwrap();
    let key_after = std::fs::read(root.join("capability.key")).unwrap();
    assert_ne!(key_before, key_after, "key file must change on rotation");
    assert!(!root.join("capability.key.prev").exists());
    assert!(!root.join("capability.key.next").exists());
    assert_eq!(volume.get("main", "secret").unwrap(), data);
    assert_eq!(volume.get("main", "small").unwrap(), b"x");
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    drop(volume);

    // Reopen derives the new key and reads everything; rotate again.
    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "secret").unwrap(), data);
    volume.rotate_encryption_key().unwrap();
    assert_eq!(volume.get("main", "secret").unwrap(), data);
    let key_third = std::fs::read(root.join("capability.key")).unwrap();
    assert_ne!(key_after, key_third);
    drop(volume);

    let volume = Volume::open(&root).unwrap();
    assert_eq!(volume.get("main", "secret").unwrap(), data);
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    // New writes after rotation use the new key transparently.
    volume
        .put("main", "after", b"post-rotation".to_vec())
        .unwrap();
    assert_eq!(volume.get("main", "after").unwrap(), b"post-rotation");
}

#[test]
fn streaming_query_matches_across_read_block_boundaries() {
    let (_temp, volume) = new_volume();
    // 200 KiB of filler with a needle straddling the 64 KiB streaming block
    // boundary and an identifier token split across the same boundary.
    let mut content = vec![b'x'; 200 * 1024];
    let needle_at = 64 * 1024 - 5;
    content[needle_at..needle_at + 10].copy_from_slice(b"NEEDLEMARK");
    let token = b"boundary_token_xyz";
    let token_at = 128 * 1024 - 8;
    content[token_at] = b' ';
    content[token_at + 1..token_at + 1 + token.len()].copy_from_slice(token);
    content[token_at + 1 + token.len()] = b' ';
    volume.put("main", "big", content.clone()).unwrap();
    volume.put("main", "runs", b"aaaaaa".to_vec()).unwrap();

    let hits = volume
        .query(
            "main",
            banyan::QueryFilter {
                contains: Some(b"NEEDLEMARK".to_vec()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "big");
    assert_eq!(hits[0].score, 1);
    let expected_start = needle_at - 48;
    let expected_end = needle_at + 10 + 48;
    assert_eq!(
        hits[0].snippet.as_deref(),
        Some(
            String::from_utf8_lossy(&content[expected_start..expected_end])
                .into_owned()
                .as_str()
        )
    );

    // Non-overlapping match counting is preserved (memmem find_iter semantics).
    let hits = volume
        .query(
            "main",
            banyan::QueryFilter {
                contains: Some(b"aa".to_vec()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "runs");
    assert_eq!(hits[0].score, 3);

    // Identifier tokens split across blocks still match exactly; a prefix of
    // the token does not, and single-character identifiers never match.
    let hits = volume
        .query(
            "main",
            banyan::QueryFilter {
                identifier: Some("boundary_token_xyz".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "big");

    let hits = volume
        .query(
            "main",
            banyan::QueryFilter {
                identifier: Some("boundary_token".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(hits.iter().all(|hit| hit.path != "big"));

    let hits = volume
        .query(
            "main",
            banyan::QueryFilter {
                identifier: Some("x".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(hits.is_empty());
}

#[test]
fn doctor_clean_volume_is_healthy() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put_batch(
            "main",
            vec![
                WriteFile::new("a.txt", b"hello doctor".to_vec()),
                WriteFile::new("b.txt", b"world".to_vec()),
            ],
        )
        .unwrap();
    volume.fork("main", "exp").unwrap();
    volume.checkpoint().unwrap();

    let report = volume.doctor().unwrap();
    assert!(report.healthy, "clean volume must be healthy: {report:?}");
    assert_eq!(report.bad_chunks, 0);
    assert_eq!(report.missing_chunk_refs, 0);
    assert_eq!(report.size_mismatch_files, 0);
    assert_eq!(report.missing_slab_files, 0);
    assert_eq!(report.journal_gaps, 0);
    assert_eq!(report.corrupt_manifests, 0);
    assert_eq!(report.files_checked, 4); // two in each worldline
    assert!(report.manifests >= 1);
    assert!(report.derived_indexes_ok);
    assert!(report.capability_key_ok);
    assert!(!report.previous_key_present);
}

#[test]
fn doctor_detects_missing_slab_as_dangling_chunk_refs() {
    // A v1 volume whose slab is lost: the journal/manifest still reference
    // the chunk, so doctor must report dangling refs (a WAL volume would
    // simply replay the payload out of journal2, which is not a defect).
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/volume-v1");
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    copy_dir_recursive(&fixture, &root);
    for entry in std::fs::read_dir(root.join("slabs")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "slab") {
            std::fs::remove_file(path).unwrap();
        }
    }

    let volume = Volume::open_read_only(&root).unwrap();
    let report = volume.doctor().unwrap();
    assert!(
        !report.healthy,
        "missing slab must be unhealthy: {report:?}"
    );
    assert!(report.missing_chunk_refs >= 1);
}

#[test]
fn doctor_reports_unreferenced_slab_files_without_failing() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put_batch("main", vec![WriteFile::new("a.txt", b"kept".to_vec())])
        .unwrap();
    // Put the chunk in a slab so the only unreferenced slab is the orphan.
    volume.backfill_journal().unwrap();
    let source = std::fs::read_dir(root.join("slabs"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let orphan = root.join("slabs").join("00000000deadbeef.slab");
    std::fs::copy(&source, &orphan).unwrap();

    let report = volume.doctor().unwrap();
    assert_eq!(report.unreferenced_slab_files, 1);
    assert!(report.unreferenced_slab_bytes > 0);
    assert!(report.healthy, "orphan slab is reclaimable, not corruption");
}

#[test]
fn doctor_detects_corrupt_derived_index_without_failing_truth() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    {
        let volume = Volume::create(&root).unwrap();
        volume
            .put_batch("main", vec![WriteFile::new("a.txt", b"indexed".to_vec())])
            .unwrap();
    }
    std::fs::create_dir_all(root.join("indexes")).unwrap();
    std::fs::write(root.join("indexes/trigram.bin"), b"not an index").unwrap();

    let volume = Volume::open_read_only(&root).unwrap();
    let report = volume.doctor().unwrap();
    assert!(!report.derived_indexes_ok);
    assert!(report.healthy, "derived index corruption is rebuildable");
}

#[test]
fn doctor_checks_capability_key_mode_and_previous_key() {
    use std::os::unix::fs::PermissionsExt as _;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put_batch("main", vec![WriteFile::new("a.txt", b"keyed".to_vec())])
        .unwrap();

    std::fs::set_permissions(
        root.join("capability.key"),
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    let report = volume.doctor().unwrap();
    assert!(!report.capability_key_ok);
    assert!(!report.healthy);

    std::fs::set_permissions(
        root.join("capability.key"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    std::fs::write(root.join("capability.key.prev"), [7u8; 32]).unwrap();
    let report = volume.doctor().unwrap();
    assert!(report.capability_key_ok);
    assert!(report.previous_key_present);
    assert!(
        report.healthy,
        "previous key is a transient rotation window"
    );
}

#[test]
fn gc_preserves_time_travel_history_by_default() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "doc.txt", b"version-one".to_vec())
        .unwrap();
    volume
        .put("main", "doc.txt", b"version-two".to_vec())
        .unwrap();

    volume.collect_garbage().expect("gc");

    assert_eq!(volume.get("main", "doc.txt").unwrap(), b"version-two");
    let historical = Volume::open_at(&root, 1).expect("historical open");
    assert_eq!(
        historical.get("main", "doc.txt").expect("historical read"),
        b"version-one",
        "default GC must not reclaim chunks reachable from retained history"
    );
}

#[test]
fn gc_reclaim_history_frees_slabs_but_wal_history_survives_until_pruned() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "doc.txt", b"version-one".to_vec())
        .unwrap();
    volume
        .put("main", "doc.txt", b"version-two".to_vec())
        .unwrap();

    volume
        .collect_garbage_with_options(banyan::GcOptions {
            force: true,
            reclaim_history: true,
            ..Default::default()
        })
        .expect("gc");

    assert_eq!(volume.get("main", "doc.txt").unwrap(), b"version-two");
    // `reclaim_history` drops the historical chunk's slab copy, but the WAL
    // journal is retained history: an `--at` read still replays the payload
    // until `prune_journal_before` drops the segment.
    let historical = Volume::open_at(&root, 1).expect("historical open still replays");
    assert_eq!(
        historical.get("main", "doc.txt").unwrap(),
        b"version-one",
        "journal-resident history survives slab reclamation"
    );
}

#[test]
fn gc_preserves_chunks_of_older_manifests_after_prune() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "keep", b"checkpoint-one".to_vec())
        .unwrap(); // tx1
    volume.checkpoint().unwrap(); // M1 @1
    volume
        .put("main", "later", b"checkpoint-two".to_vec())
        .unwrap(); // tx2
    volume.checkpoint().unwrap(); // M2 @2
    volume.delete_batch("main", &["keep".to_string()]).unwrap(); // tx3
    volume.checkpoint().unwrap(); // M3 @3
                                  // Prune drops tx1's journal upsert; the `--at 2` read now depends on
                                  // M2, which is no longer the newest manifest.
    volume.prune_journal_before(2).unwrap();
    volume.collect_garbage().unwrap();
    let at_two = Volume::open_at(&root, 2).expect("tx2 is at the prune watermark");
    assert_eq!(
        at_two.get("main", "keep").unwrap(),
        b"checkpoint-one",
        "GC must pin every retained manifest's chunks, not just the newest"
    );
}

#[test]
fn gc_preserves_merge_base_chunks_for_structured_merge() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "doc.txt", b"a\nb\nc\n".to_vec())
        .unwrap();
    volume.fork("main", "exp").unwrap();
    volume
        .put("main", "doc.txt", b"A\nb\nc\n".to_vec())
        .unwrap();
    volume.put("exp", "doc.txt", b"a\nb\nC\n".to_vec()).unwrap();

    volume.collect_garbage().expect("gc");

    let report = volume.merge("exp", "main", MergePreference::Text).unwrap();
    assert!(report.conflicts.is_empty(), "merge conflicts: {report:?}");
    assert_eq!(volume.get("main", "doc.txt").unwrap(), b"A\nb\nC\n");
}

#[test]
fn replicate_heals_same_size_slab_corruption() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "doc.txt", b"heal me please, replica".to_vec())
        .unwrap();
    volume.backfill_journal().unwrap();
    let dest = _temp.path().join("replica");

    let first = volume.replicate_to(&dest).unwrap();
    assert_eq!(first.healed_files, 0);
    assert_eq!(first.bad_chunks, 0);

    // Corrupt one payload byte in the replica's slab without changing its
    // size, so the size-based sync alone cannot see the damage.
    let slab_dir = dest.join("slabs");
    let slab = std::fs::read_dir(&slab_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "slab"))
        .expect("replica slab");
    let mut bytes = std::fs::read(&slab).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&slab, &bytes).unwrap();

    let healed = volume.replicate_to(&dest).unwrap();
    assert_eq!(healed.bad_chunks, 0);
    assert!(healed.healed_files >= 1, "expected self-heal: {healed:?}");

    let replica = Volume::open_read_only(&dest).unwrap();
    assert_eq!(
        replica.get("main", "doc.txt").unwrap(),
        b"heal me please, replica"
    );
    assert_eq!(replica.verify().unwrap().bad_chunks, 0);
}

#[test]
fn backup_heals_same_size_slab_corruption() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "doc.txt", b"backup heal me please".to_vec())
        .unwrap();
    volume.backfill_journal().unwrap();
    let dest = _temp.path().join("backup");

    let first = volume.backup_to(&dest).unwrap();
    assert_eq!(first.healed_files, 0);

    let slab = std::fs::read_dir(dest.join("slabs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "slab"))
        .expect("backup slab");
    let mut bytes = std::fs::read(&slab).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&slab, &bytes).unwrap();

    let healed = volume.backup_to(&dest).unwrap();
    assert!(
        healed.healed_files >= 1,
        "expected backup self-heal: {healed:?}"
    );

    let restored = Volume::open_read_only(&dest).unwrap();
    assert_eq!(
        restored.get("main", "doc.txt").unwrap(),
        b"backup heal me please"
    );
    assert_eq!(restored.verify().unwrap().bad_chunks, 0);
}

#[test]
fn create_writes_durable_volume_scaffold() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("nested").join("volume");

    let volume = Volume::create(&root).unwrap();
    assert!(root.join("VOLUME").exists());
    assert!(root.join("capability.key").exists());
    assert!(root.join("journal/0000000000000001.journal").exists());
    assert!(root.join("slabs/0000000000000001.slab").exists());
    assert!(volume.doctor().unwrap().capability_key_ok);

    volume.put("main", "a.txt", b"durable".to_vec()).unwrap();
    drop(volume);
    let reopened = Volume::open(&root).unwrap();
    assert_eq!(reopened.get("main", "a.txt").unwrap(), b"durable");
}

#[test]
fn import_export_round_trips_symlinks() {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("src");
    std::fs::create_dir_all(source.join("sub")).unwrap();
    std::fs::write(source.join("sub/real.txt"), b"real").unwrap();
    symlink("sub/real.txt", source.join("link.txt")).unwrap();
    symlink("sub", source.join("dirlink")).unwrap();

    let volume = temp.path().join("volume");
    let output = temp.path().join("out");
    let run = |args: &[&str]| {
        let status = Command::new(env!("CARGO_BIN_EXE_banyan"))
            .args(args)
            .current_dir(temp.path())
            .status()
            .expect("run banyan");
        assert!(status.success(), "banyan {args:?} failed");
    };
    run(&["init", volume.to_str().unwrap()]);
    run(&[
        "import",
        volume.to_str().unwrap(),
        source.to_str().unwrap(),
        "--prefix",
        "imp",
    ]);
    run(&[
        "export",
        volume.to_str().unwrap(),
        output.to_str().unwrap(),
        "--prefix",
        "imp",
    ]);

    assert_eq!(
        std::fs::read_link(output.join("imp/link.txt")).unwrap(),
        Path::new("sub/real.txt")
    );
    assert_eq!(std::fs::read(output.join("imp/link.txt")).unwrap(), b"real");
    assert_eq!(
        std::fs::read_link(output.join("imp/dirlink")).unwrap(),
        Path::new("sub")
    );
    assert_eq!(
        std::fs::read(output.join("imp/sub/real.txt")).unwrap(),
        b"real"
    );
}

fn set_tree_read_only(root: &Path, read_only: bool) {
    use std::os::unix::fs::PermissionsExt as _;
    let (file_mode, dir_mode) = if read_only {
        (0o400, 0o500)
    } else {
        (0o600, 0o700)
    };
    let metadata = std::fs::symlink_metadata(root).unwrap();
    if metadata.is_dir() {
        for entry in std::fs::read_dir(root).unwrap() {
            set_tree_read_only(&entry.unwrap().path(), read_only);
        }
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(dir_mode)).unwrap();
    } else {
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(file_mode)).unwrap();
    }
}

#[test]
fn read_only_open_works_on_read_only_media() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a.txt", b"one".to_vec()).unwrap();
    volume.put("main", "a.txt", b"two".to_vec()).unwrap();
    drop(volume);
    set_tree_read_only(&root, true);

    let current = Volume::open_read_only(&root).expect("ro open on readonly media");
    assert_eq!(current.get("main", "a.txt").unwrap(), b"two");
    assert!(current.doctor().unwrap().healthy);
    drop(current);

    let historical = Volume::open_at(&root, 1).expect("historical ro open");
    assert_eq!(historical.get("main", "a.txt").unwrap(), b"one");
    drop(historical);

    set_tree_read_only(&root, false);
}

#[test]
fn read_only_open_tolerates_missing_scaffold_files() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a.txt", b"data".to_vec()).unwrap();
    drop(volume);
    for dir in ["slabs", "journal"] {
        for entry in std::fs::read_dir(root.join(dir)).unwrap() {
            std::fs::remove_file(entry.unwrap().path()).unwrap();
        }
    }
    set_tree_read_only(&root, true);

    let volume = Volume::open_read_only(&root).expect("ro open without slab/journal scaffold");
    let report = volume.doctor().unwrap();
    // With every journal segment gone the replayed namespace is empty,
    // and the read-only open must not have recreated any scaffold files.
    assert_eq!(report.files_checked, 0);
    assert_eq!(report.slabs, 0);
    assert!(report.healthy);
    drop(volume);
    assert_eq!(std::fs::read_dir(root.join("slabs")).unwrap().count(), 0);
    assert_eq!(std::fs::read_dir(root.join("journal")).unwrap().count(), 0);

    set_tree_read_only(&root, false);
}

#[test]
fn cli_worldlines_and_export_overwrite_guard() {
    use std::process::Command;

    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("src");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("file.txt"), b"guarded").unwrap();

    let volume = temp.path().join("volume");
    let output = temp.path().join("out");
    let run = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_banyan"))
            .args(args)
            .current_dir(temp.path())
            .output()
            .expect("run banyan");
        assert!(
            result.status.success(),
            "banyan {args:?} failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8_lossy(&result.stdout).into_owned()
    };

    run(&["init", volume.to_str().unwrap()]);
    run(&[
        "import",
        volume.to_str().unwrap(),
        source.to_str().unwrap(),
        "--prefix",
        "imp",
    ]);
    run(&["fork", volume.to_str().unwrap(), "main", "exp"]);

    let listed = run(&["worldlines", volume.to_str().unwrap()]);
    assert!(listed.contains("main\n"), "worldlines output: {listed}");
    assert!(listed.contains("exp\n"), "worldlines output: {listed}");
    let listed_json = run(&["worldlines", volume.to_str().unwrap(), "--json"]);
    assert!(
        listed_json.contains("\"exp\""),
        "json output: {listed_json}"
    );

    run(&[
        "export",
        volume.to_str().unwrap(),
        output.to_str().unwrap(),
        "--prefix",
        "imp",
    ]);
    let again = Command::new(env!("CARGO_BIN_EXE_banyan"))
        .args([
            "export",
            volume.to_str().unwrap(),
            output.to_str().unwrap(),
            "--prefix",
            "imp",
        ])
        .current_dir(temp.path())
        .output()
        .expect("run banyan export again");
    assert!(
        !again.status.success(),
        "export must refuse to overwrite without --force"
    );
    run(&[
        "export",
        volume.to_str().unwrap(),
        output.to_str().unwrap(),
        "--prefix",
        "imp",
        "--force",
    ]);
    assert_eq!(
        std::fs::read(output.join("imp/file.txt")).unwrap(),
        b"guarded"
    );
}

#[test]
fn misnamed_manifest_is_ignored_for_replay_and_reported() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a", b"one".to_vec()).unwrap();
    volume.put("main", "a", b"two".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    let manifest = std::fs::read_dir(root.join("manifests"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "manifest"))
        .expect("manifest");
    // Rename the tx-2 manifest to tx 1: its payload still says tx 2.
    std::fs::rename(
        &manifest,
        root.join("manifests").join("0000000000000001.manifest"),
    )
    .unwrap();

    assert!(
        volume.doctor().unwrap().corrupt_manifests >= 1,
        "mismatched manifest must be reported"
    );
    drop(volume);

    // Historical replay must not trust the misnamed manifest.
    let at_one = Volume::open_at(&root, 1).unwrap();
    assert_eq!(at_one.get("main", "a").unwrap(), b"one");
    assert_eq!(at_one.head_tx(), 1);
}

/// Regression (independent review): losing the second-newest segment while
/// the newest segment is the empty post-checkpoint segment must fail open
/// loudly. The anchor alone cannot see it (the anchored segment exists),
/// and no later event exists to reveal the tx gap — without the segment
/// contiguity check, replay would silently rewind head past acknowledged
/// writes and a later put would reuse their transaction ids.
#[test]
fn missing_middle_journal_segment_fails_open_loudly() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "f", b"one".to_vec()).unwrap(); // tx1, segment 1
    volume.checkpoint().unwrap(); // rotates to empty segment 2, anchor=2
    volume.put("main", "f", b"two".to_vec()).unwrap(); // tx2, segment 2
    volume.checkpoint().unwrap(); // rotates to empty segment 3, anchor=3
    drop(volume);

    // Delete the tx-bearing middle segment and its covering manifest,
    // keeping the empty newest segment and the anchor at the newest id.
    let mut segments: Vec<_> = std::fs::read_dir(root.join("journal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| is_journal_segment_path(path))
        .collect();
    segments.sort();
    assert!(segments.len() >= 3, "need a middle segment to delete");
    std::fs::remove_file(&segments[1]).unwrap();
    std::fs::remove_file(root.join("manifests").join("0000000000000002.manifest")).unwrap();

    let error = Volume::open_read_only(&root)
        .err()
        .expect("segment hole must refuse the open");
    assert!(
        error
            .to_string()
            .contains("is missing between present segments"),
        "{error}"
    );
    // The historical/state_at_tx path applies the same contiguity rule.
    let error = Volume::open_at(&root, 1)
        .err()
        .expect("segment hole must refuse historical opens");
    assert!(error.to_string().contains("gap"), "{error}");
}

#[test]
fn historical_open_beyond_head_is_rejected() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a", b"1".to_vec()).unwrap();
    let error = Volume::open_at(&root, 99)
        .err()
        .expect("future transaction must be rejected");
    assert!(error.to_string().contains("beyond"), "{error}");
    assert_eq!(Volume::open_at(&root, 1).unwrap().head_tx(), 1);
}

#[test]
fn dag_slice_out_of_range_errors_without_panicking() {
    let (_temp, volume) = new_volume();
    for (offset, len) in [(2u64, u64::MAX), (3, 1), (u64::MAX, 1)] {
        let operations = vec![
            banyan::DagOp::Const {
                id: "src".into(),
                text: Some("abc".into()),
                hex: None,
            },
            banyan::DagOp::Slice {
                id: "bad".into(),
                input: "src".into(),
                offset,
                len,
                depends_on: Vec::new(),
            },
        ];
        assert!(
            banyan::execute_dag(&volume, &operations, Default::default()).is_err(),
            "slice [{offset}, +{len}) on a 3-byte value must error, not panic"
        );
    }
}

#[test]
fn dag_hex_literal_rejects_multibyte_without_panicking() {
    let (_temp, volume) = new_volume();
    for hex in ["€a", "éé", "zz", "abc"] {
        let operations = vec![banyan::DagOp::Const {
            id: "bad-hex".into(),
            text: None,
            hex: Some(hex.into()),
        }];
        assert!(
            banyan::execute_dag(&volume, &operations, Default::default()).is_err(),
            "hex literal {hex:?} must error, not panic"
        );
    }

    let operations = vec![banyan::DagOp::Const {
        id: "good-hex".into(),
        text: None,
        hex: Some("00ff41".into()),
    }];
    banyan::execute_dag(&volume, &operations, Default::default()).expect("valid hex executes");
}

#[test]
fn dag_rejects_oversized_graphs_before_execution() {
    let (_temp, volume) = new_volume();

    let many: Vec<banyan::DagOp> = (0..=100_000)
        .map(|i| banyan::DagOp::Const {
            id: format!("op-{i}"),
            text: Some("x".into()),
            hex: None,
        })
        .collect();
    let error = banyan::execute_dag(&volume, &many, Default::default())
        .expect_err("over-limit operation count must be rejected");
    assert!(error.to_string().contains("limit"), "{error}");

    let huge = vec![banyan::DagOp::Const {
        id: "huge".into(),
        text: Some("x".repeat(64 * 1024 * 1024 + 1)),
        hex: None,
    }];
    let error = banyan::execute_dag(&volume, &huge, Default::default())
        .expect_err("over-limit graph size must be rejected");
    assert!(error.to_string().contains("limit"), "{error}");
}

#[test]
fn wasm_tx_effect_reads_current_transaction() {
    let (_temp, volume) = new_volume();
    volume.put("main", "seed", b"s".to_vec()).unwrap(); // tx 1
    let module = br#"(module
      (import "banyan" "tx" (func $tx (result i64)))
      (memory (export "memory") 1)
      (func (export "alloc") (param i32) (result i32) (i32.const 16))
      (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
        (i64.store (local.get $ptr) (call $tx))
        (i64.or
          (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
          (i64.const 8))))"#;
    volume.put("main", "txmod.wat", module.to_vec()).unwrap(); // tx 2

    let run = |tx_enabled: bool| {
        banyan::execute_dag(
            &volume,
            &[
                banyan::DagOp::Const {
                    id: "in".into(),
                    text: Some(String::new()),
                    hex: None,
                },
                banyan::DagOp::Wasm {
                    id: "stamp".into(),
                    input: "in".into(),
                    module: "txmod.wat".into(),
                    worldline: None,
                    fuel: Some(100_000),
                    max_memory: Some(1024 * 1024),
                    max_output: Some(1024),
                    effects: vec![],
                    max_file_bytes: None,
                    write_effects: vec![],
                    max_write_bytes: None,
                    tx: tx_enabled,
                    depends_on: vec![],
                },
                banyan::DagOp::Write {
                    id: "write".into(),
                    path: "txout".into(),
                    worldline: None,
                    input: Some("stamp".into()),
                    text: None,
                    hex: None,
                    attrs: Default::default(),
                    provenance: vec![],
                    depends_on: vec![],
                },
            ],
            banyan::WriteOptions::default(),
        )
    };

    // Without the opt-in the import is unsatisfied and execution fails.
    assert!(run(false).is_err());

    run(true).expect("tx wasm dag");
    assert_eq!(volume.get("main", "txout").unwrap(), 2u64.to_le_bytes());

    // A second execution sees the newer transaction (never memoized).
    // (The first run consumed tx 3 for its write flush and tx 4 for its
    // journaled DagExecution record, so the second capture reads 4.)
    run(true).expect("tx wasm dag again");
    assert_eq!(volume.get("main", "txout").unwrap(), 4u64.to_le_bytes());
}

#[test]
fn doctor_reports_history_refs_after_reclaim_gc() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "doc.txt", b"version-one".to_vec())
        .unwrap();
    volume
        .put("main", "doc.txt", b"version-two".to_vec())
        .unwrap();

    let clean = volume.doctor().unwrap();
    assert_eq!(clean.history_missing_chunk_refs, 0);
    assert!(clean.healthy);

    volume
        .collect_garbage_with_options(banyan::GcOptions {
            force: true,
            reclaim_history: true,
            ..Default::default()
        })
        .unwrap();

    let report = volume.doctor().unwrap();
    assert!(
        report.history_missing_chunk_refs >= 1,
        "reclaimed historical chunk must be reported: {report:?}"
    );
    assert!(report.healthy, "head state remains healthy: {report:?}");
    assert_eq!(report.missing_chunk_refs, 0);
}

#[test]
fn corrupt_journal_bytes_never_panic_replay() {
    fn copy_tree(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let target = dst.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_tree(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a.txt", b"one".to_vec()).unwrap();
    volume.put("main", "b.txt", b"two".to_vec()).unwrap();
    drop(volume);

    let journal_dir = root.join("journal");
    let segment = std::fs::read_dir(&journal_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| is_journal_segment_path(path))
        .max()
        .expect("journal segment");
    let original = std::fs::read(&segment).unwrap();
    assert!(original.len() > 32);

    for offset in (0..original.len()).step_by(13) {
        let copy_root = temp.path().join(format!("mutant-{offset}"));
        copy_tree(&root, &copy_root);
        let target = copy_root.join("journal").join(segment.file_name().unwrap());
        let mut bytes = std::fs::read(&target).unwrap();
        bytes[offset] ^= 0xff;
        std::fs::write(&target, &bytes).unwrap();

        // Any outcome except a panic is acceptable: clean prefix replay,
        // a loud open error, or a doctor report of the damage.
        if let Ok(opened) = Volume::open_read_only(&copy_root) {
            let _ = opened.get("main", "a.txt");
            let _ = opened.doctor();
        }
        std::fs::remove_dir_all(&copy_root).unwrap();
    }
}

#[test]
fn manifest_corruption_falls_back_to_journal_replay() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a.txt", b"one".to_vec()).unwrap();
    volume.put("main", "b.txt", b"two".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "a.txt", b"three".to_vec()).unwrap();
    drop(volume);

    let manifest = std::fs::read_dir(root.join("manifests"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "manifest"))
        .expect("checkpoint manifest");
    let original = std::fs::read(&manifest).unwrap();
    assert!(original.len() > 32);

    for offset in [0, 8, 16, original.len() / 2, original.len() - 1] {
        let mut bytes = original.clone();
        bytes[offset] ^= 0xff;
        std::fs::write(&manifest, &bytes).unwrap();

        let opened = Volume::open_read_only(&root).expect("open falls back past corrupt manifest");
        assert_eq!(
            opened.get("main", "a.txt").unwrap(),
            b"three",
            "offset {offset}: head state must come from journal replay"
        );
        assert_eq!(opened.get("main", "b.txt").unwrap(), b"two");
        drop(opened);
    }

    std::fs::write(&manifest, &original).unwrap();
    let opened = Volume::open_read_only(&root).unwrap();
    assert_eq!(opened.get("main", "a.txt").unwrap(), b"three");
}

#[test]
fn repair_removes_corrupt_derived_index_and_rebuilds() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    volume
        .put("main", "a.txt", b"indexed content here".to_vec())
        .unwrap();
    std::fs::create_dir_all(root.join("indexes")).unwrap();
    std::fs::write(root.join("indexes/trigram.bin"), b"not an index").unwrap();
    assert!(!volume.doctor().unwrap().derived_indexes_ok);

    let report = volume
        .repair_derived_state(banyan::RepairOptions::default())
        .unwrap();
    assert_eq!(report.removed_index_files, vec!["indexes/trigram.bin"]);
    assert!(volume.doctor().unwrap().derived_indexes_ok);
    assert_eq!(
        volume
            .query(
                "main",
                banyan::QueryFilter {
                    contains: Some(b"indexed content".to_vec()),
                    ..Default::default()
                },
            )
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn repair_replaces_corrupt_manifest_with_fresh_checkpoint() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    volume.put("main", "a.txt", b"one".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    let manifest = std::fs::read_dir(root.join("manifests"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "manifest"))
        .expect("manifest");
    let mut bytes = std::fs::read(&manifest).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xff;
    std::fs::write(&manifest, &bytes).unwrap();
    assert!(volume.doctor().unwrap().corrupt_manifests >= 1);

    let report = volume
        .repair_derived_state(banyan::RepairOptions::default())
        .unwrap();
    // The fresh checkpoint replaces the corrupt head manifest in place
    // (same transaction filename), so nothing is left to remove.
    assert!(report.checkpoint_tx.is_some());
    assert_eq!(volume.doctor().unwrap().corrupt_manifests, 0);
    assert_eq!(volume.get("main", "a.txt").unwrap(), b"one");

    // A future-dated stray manifest cannot be replaced in place and is
    // removed after the checkpoint.
    std::fs::copy(
        &manifest,
        root.join("manifests")
            .join(format!("{:016x}.manifest", 9999)),
    )
    .unwrap();
    assert!(volume.doctor().unwrap().corrupt_manifests >= 1);
    let report = volume
        .repair_derived_state(banyan::RepairOptions::default())
        .unwrap();
    assert!(report.removed_manifests >= 1);
    assert_eq!(volume.doctor().unwrap().corrupt_manifests, 0);
    assert_eq!(volume.get("main", "a.txt").unwrap(), b"one");
}

#[test]
fn repair_reclaims_unreferenced_slabs_only_with_flag() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    volume.put("main", "a.txt", b"kept".to_vec()).unwrap();
    let source = std::fs::read_dir(root.join("slabs"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::copy(&source, root.join("slabs").join("00000000deadbeef.slab")).unwrap();

    let report = volume
        .repair_derived_state(banyan::RepairOptions::default())
        .unwrap();
    assert_eq!(report.removed_slabs, 0);
    assert!(root.join("slabs/00000000deadbeef.slab").exists());

    let report = volume
        .repair_derived_state(banyan::RepairOptions {
            reclaim_slabs: true,
        })
        .unwrap();
    assert_eq!(report.removed_slabs, 1);
    assert!(report.reclaimed_bytes > 0);
    assert!(!root.join("slabs/00000000deadbeef.slab").exists());
    assert_eq!(volume.get("main", "a.txt").unwrap(), b"kept");
}

#[test]
fn corrupt_prune_watermark_is_rejected_loudly() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    volume.put("main", "a.txt", b"data".to_vec()).unwrap();
    drop(volume);

    let watermark = root.join("prune.watermark");
    // Legacy single-line form still parses.
    std::fs::write(&watermark, "0\n").unwrap();
    assert!(Volume::open_read_only(&root).is_ok());

    // CRC line that does not match the digits: rejected, not silently
    // relaxing the prune guard.
    std::fs::write(&watermark, "999999\ndeadbeef\n").unwrap();
    assert!(
        Volume::open_read_only(&root).is_err(),
        "corrupt watermark must fail the open loudly"
    );

    // Garbage is rejected too.
    std::fs::write(&watermark, "not-a-number\n").unwrap();
    assert!(Volume::open_read_only(&root).is_err());

    std::fs::remove_file(&watermark).unwrap();
    assert!(Volume::open_read_only(&root).is_ok());
}

#[test]
fn backup_heals_same_size_journal_and_manifest_corruption() {
    let (_temp, volume) = new_volume();
    volume.put("main", "a.txt", b"one".to_vec()).unwrap();
    volume.put("main", "b.txt", b"two".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    let dest = _temp.path().join("backup");
    volume.backup_to(&dest).unwrap();

    // Corrupt one journal payload byte in the replica (same size).
    let journal = std::fs::read_dir(dest.join("journal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| is_journal_segment_path(path))
        .max_by_key(|path| std::fs::metadata(path).map(|m| m.len()).unwrap_or(0))
        .expect("replica journal segment");
    let mut bytes = std::fs::read(&journal).unwrap();
    bytes[10] ^= 0xff;
    std::fs::write(&journal, &bytes).unwrap();

    let healed = volume.backup_to(&dest).unwrap();
    assert!(
        healed.files_copied >= 1,
        "expected journal recopy: {healed:?}"
    );
    let restored = Volume::open_read_only(&dest).unwrap();
    assert_eq!(restored.get("main", "a.txt").unwrap(), b"one");
    assert_eq!(restored.get("main", "b.txt").unwrap(), b"two");
    drop(restored);

    // Corrupt the replica manifest payload (same size): the next backup
    // must recopy it rather than leaving a permanently bypassed manifest.
    let manifest = std::fs::read_dir(dest.join("manifests"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "manifest"))
        .expect("replica manifest");
    let mut bytes = std::fs::read(&manifest).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xff;
    std::fs::write(&manifest, &bytes).unwrap();

    volume.backup_to(&dest).unwrap();
    let restored = Volume::open_read_only(&dest).unwrap();
    assert_eq!(
        restored.doctor().unwrap().corrupt_manifests,
        0,
        "healed backup must carry a valid manifest"
    );
    assert_eq!(restored.get("main", "a.txt").unwrap(), b"one");
    drop(restored);

    // Corrupting the replica VOLUME marker (same size) must also heal:
    // without the recopy the destination stops opening as a volume at all.
    let marker = dest.join("VOLUME");
    let mut bytes = std::fs::read(&marker).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(&marker, &bytes).unwrap();
    assert!(Volume::open_read_only(&dest).is_err());

    volume.backup_to(&dest).unwrap();
    let restored = Volume::open_read_only(&dest).unwrap();
    assert_eq!(restored.get("main", "a.txt").unwrap(), b"one");
}

#[test]
fn clone_file_content_shares_chunks_without_aliasing_future_writes() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "source", b"shared immutable content".to_vec())
        .unwrap();
    let before = volume.stats("main").unwrap().unique_chunks;
    volume
        .clone_file_content("main", "source", "copy", banyan::Durability::DataAndJournal)
        .unwrap();
    assert_eq!(volume.stats("main").unwrap().unique_chunks, before);
    assert_eq!(
        volume.get("main", "copy").unwrap(),
        b"shared immutable content"
    );

    volume.write_range("main", "copy", 0, b"changed").unwrap();
    assert_eq!(
        volume.get("main", "copy").unwrap(),
        b"changedimmutable content"
    );
    assert_eq!(
        volume.get("main", "source").unwrap(),
        b"shared immutable content"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn promote_replica_rejects_stale_replica_until_final_sync() {
    let (_temp, volume) = new_volume();
    let root = _temp.path().join("volume");
    let dest = _temp.path().join("replica");
    volume.put("main", "a", b"one".to_vec()).unwrap();
    volume.replicate_to(&dest).unwrap();

    // The replica verifies cleanly but is stale after this source write;
    // verification alone must not be enough to promote it.
    volume.put("main", "a", b"two".to_vec()).unwrap();
    drop(volume);
    let refused = Volume::promote_replica(&root, &dest);
    assert!(
        matches!(refused, Err(Error::InvalidInput(ref message)) if message.contains("does not match")),
        "{refused:?}"
    );

    let volume = Volume::open(&root).unwrap();
    volume.replicate_to(&dest).unwrap();
    drop(volume);
    let report = Volume::promote_replica(&root, &dest).unwrap();
    assert_eq!(report.bad_chunks, 0);
    let promoted = Volume::open(&dest).unwrap();
    assert_eq!(promoted.get("main", "a").unwrap(), b"two");
}

#[test]
fn state_digest_matches_exact_replica_and_detects_same_height_divergence() {
    let temp = tempfile::tempdir().unwrap();
    let source_root = temp.path().join("source");
    let replica_root = temp.path().join("replica");
    let source = Volume::create(&source_root).unwrap();
    source
        .put("main", "shared.txt", b"shared base".to_vec())
        .unwrap();
    source.backup_to(&replica_root).unwrap();
    drop(source);

    let source = Volume::open(&source_root).unwrap();
    let replica_before = Volume::open_read_only(&replica_root).unwrap();
    assert_eq!(source.head_tx(), replica_before.head_tx());
    assert_eq!(source.state_digest(), replica_before.state_digest());
    drop(replica_before);

    // Simulate split-brain after a failover: both copies independently commit
    // one transaction from the same base, reaching the same height with
    // different logical state.
    source
        .put("main", "choice.txt", b"source survived".to_vec())
        .unwrap();
    let replica = Volume::open(&replica_root).unwrap();
    replica
        .put("main", "choice.txt", b"replica survived".to_vec())
        .unwrap();
    assert_eq!(source.head_tx(), replica.head_tx());
    assert_ne!(source.state_digest(), replica.state_digest());

    let report = replica.doctor().unwrap();
    assert_eq!(report.state_digest, replica.state_digest());
    assert_eq!(report.last_tx, replica.head_tx());
}

#[test]
fn state_digest_is_stable_across_fork_merge_checkpoint_prune_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume.put("main", "base.txt", b"base".to_vec()).unwrap();
    volume.fork("main", "branch").unwrap();
    volume
        .put("branch", "base.txt", b"branch".to_vec())
        .unwrap();
    volume
        .merge("branch", "main", MergePreference::Source)
        .unwrap();
    let token = volume
        .issue_token(Capability::read_only("main"), None)
        .unwrap();
    volume.revoke_token(&token).unwrap();
    let before = volume.state_digest();
    let tx = volume.checkpoint().unwrap();
    drop(volume);

    let reopened = Volume::open_read_only(&root).unwrap();
    assert_eq!(reopened.state_digest(), before);
    let writable = Volume::open(&root).unwrap();
    let removed = writable.prune_journal_before(tx).unwrap();
    assert!(removed > 0 || tx == 0);
    drop(writable);

    let replayed = Volume::open_read_only(&root).unwrap();
    assert_eq!(replayed.state_digest(), before);
}

#[test]
fn logical_replication_frames_reproduce_exact_state() {
    let temp = tempfile::tempdir().unwrap();
    let replica_root = temp.path().join("replica");
    let (source, replica) = cloned_empty_volumes(&temp);

    source.put("main", "base.txt", b"base".to_vec()).unwrap();
    source.put("main", "large.bin", vec![7u8; 300_000]).unwrap();
    source.fork("main", "branch").unwrap();
    source
        .put("branch", "base.txt", b"branch".to_vec())
        .unwrap();
    source
        .merge("branch", "main", MergePreference::Source)
        .unwrap();
    let token = source
        .issue_token(Capability::read_only("main"), None)
        .unwrap();
    source.revoke_token(&token).unwrap();

    let frames = source.replication_frames_since(0, 100).unwrap();
    assert_eq!(frames.len(), source.head_tx() as usize);
    for frame in &frames {
        let report = replica.apply_replication_frame(frame).unwrap();
        assert_eq!(report.tx, frame.tx);
        assert!(!report.duplicate_transaction);
    }
    assert_eq!(replica.head_tx(), source.head_tx());
    assert_eq!(replica.state_digest(), source.state_digest());
    assert_eq!(
        replica.get("main", "base.txt").unwrap(),
        source.get("main", "base.txt").unwrap()
    );
    assert_eq!(replica.verify().unwrap().bad_chunks, 0);
    drop(replica);

    let reopened = Volume::open_read_only(&replica_root).unwrap();
    assert_eq!(reopened.state_digest(), source.state_digest());
    assert_eq!(reopened.verify().unwrap().bad_chunks, 0);
}

#[test]
fn logical_replication_duplicate_is_idempotent_and_divergence_fails() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.put("main", "file", b"source".to_vec()).unwrap();
    let frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    replica.apply_replication_frame(&frame).unwrap();
    let duplicate = replica.apply_replication_frame(&frame).unwrap();
    assert!(duplicate.duplicate_transaction);
    assert_eq!(replica.head_tx(), 1);

    let divergent = Volume::create(temp.path().join("divergent")).unwrap();
    divergent
        .put("main", "file", b"divergent".to_vec())
        .unwrap();
    let error = divergent.apply_replication_frame(&frame).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("conflicts with replica journal history"),
        "unexpected error: {error}"
    );
}

#[test]
fn logical_replication_requires_exact_base_digest() {
    let temp = tempfile::tempdir().unwrap();
    let (source, _exact_replica) = cloned_empty_volumes(&temp);
    source.put("main", "file", b"one".to_vec()).unwrap();
    source.put("main", "file", b"two".to_vec()).unwrap();
    let frames = source.replication_frames_since(0, 2).unwrap();

    let replica = Volume::create(temp.path().join("divergent-replica")).unwrap();
    replica.put("main", "file", b"divergent".to_vec()).unwrap();
    let error = replica.apply_replication_frame(&frames[1]).unwrap_err();
    assert!(
        error.to_string().contains("base digest mismatch"),
        "unexpected error: {error}"
    );
    assert_eq!(replica.head_tx(), 1);
}

#[test]
fn logical_replication_authenticates_chunks_before_writing() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.put("main", "file", b"authentic".to_vec()).unwrap();
    let mut frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    assert!(!frame.chunks.is_empty());
    frame.chunks[0].payload[0] ^= 1;

    assert!(replica.apply_replication_frame(&frame).is_err());
    assert_eq!(replica.head_tx(), 0);
    assert!(replica.get("main", "file").is_err());
}

#[test]
fn prepared_replication_commits_exactly_once_after_recovery_retry() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.put("main", "file", b"prepared".to_vec()).unwrap();
    let frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let prepared = replica.prepare_replication_frame(&frame).unwrap();
    assert_eq!(prepared.tx, 1);
    assert!(!prepared.duplicate_transaction);
    assert_eq!(replica.head_tx(), 0);
    assert!(replica.get("main", "file").is_err());
    assert!(replica.root().join("replication.prepare").exists());

    let duplicate_prepare = replica.prepare_replication_frame(&frame).unwrap();
    assert!(duplicate_prepare.duplicate_transaction);
    let report = replica.commit_prepared_replication_frame().unwrap();
    assert_eq!(report.tx, 1);
    assert_eq!(replica.head_tx(), 1);
    assert_eq!(replica.state_digest(), source.state_digest());
    assert!(!replica.root().join("replication.prepare").exists());
    assert_eq!(replica.get("main", "file").unwrap(), b"prepared");
    assert!(replica.commit_prepared_replication_frame().is_err());
}

#[test]
fn abort_prepared_replication_removes_uncommitted_transaction() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.put("main", "file", b"prepared".to_vec()).unwrap();
    let frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    replica.prepare_replication_frame(&frame).unwrap();
    assert!(replica.root().join("replication.prepare").exists());
    let aborted = replica.abort_prepared_replication_frame().unwrap();
    assert_eq!(aborted.tx, frame.tx);
    assert_eq!(replica.head_tx(), 0);
    assert!(replica.get("main", "file").is_err());
    assert!(!replica.root().join("replication.prepare").exists());
    assert!(replica.abort_prepared_replication_frame().is_err());

    replica.prepare_replication_frame(&frame).unwrap();
    replica.commit_prepared_replication_frame().unwrap();
    assert_eq!(replica.state_digest(), source.state_digest());
}

#[test]
fn conflicting_prepared_replication_fails_before_commit() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.put("main", "file", b"one".to_vec()).unwrap();
    let frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    replica.prepare_replication_frame(&frame).unwrap();

    let mut conflicting = frame.clone();
    conflicting.state_digest = "0".repeat(64);
    let error = replica.prepare_replication_frame(&conflicting).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("conflicting prepared replication transaction"),
        "unexpected error: {error}"
    );
    assert_eq!(replica.head_tx(), 0);
    let committed = replica.commit_prepared_replication_frame().unwrap();
    assert_eq!(committed.tx, 1);
    assert_eq!(replica.get("main", "file").unwrap(), b"one");
}

struct LocalReplicaCoordinator {
    replica: std::sync::Arc<Volume>,
}

impl ReplicationCoordinator for LocalReplicaCoordinator {
    fn prepare(&self, frame: &banyan::ReplicationFrame) -> banyan::Result<()> {
        self.replica.prepare_replication_frame(frame).map(|_| ())
    }

    fn commit(&self, _tx: u64) -> banyan::Result<()> {
        self.replica.commit_prepared_replication_frame().map(|_| ())
    }
}

#[test]
fn synchronous_replication_blocks_online_key_rotation() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.set_replication_coordinator(Some(std::sync::Arc::new(LocalReplicaCoordinator {
        replica: std::sync::Arc::new(replica),
    })));
    let error = source.rotate_encryption_key().unwrap_err();
    assert!(
        error.to_string().contains("rotation is unavailable"),
        "unexpected error: {error}"
    );
}

#[test]
fn synchronous_coordinator_replicates_commit_before_returning() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    let replica = std::sync::Arc::new(replica);
    source.set_replication_coordinator(Some(std::sync::Arc::new(LocalReplicaCoordinator {
        replica: replica.clone(),
    })));

    let tx = source.put("main", "file", b"sync".to_vec()).unwrap();
    assert_eq!(tx, 1);
    assert_eq!(replica.head_tx(), 1);
    assert_eq!(replica.state_digest(), source.state_digest());
    assert_eq!(replica.get("main", "file").unwrap(), b"sync");
    assert!(replica.prepared_replication_frame().unwrap().is_none());

    source.fork("main", "branch").unwrap();
    source.put("branch", "file", b"branch".to_vec()).unwrap();
    assert_eq!(replica.head_tx(), source.head_tx());
    assert_eq!(replica.state_digest(), source.state_digest());
    assert_eq!(replica.get("branch", "file").unwrap(), b"branch");
}

struct FailingPrepareCoordinator;

impl ReplicationCoordinator for FailingPrepareCoordinator {
    fn prepare(&self, _frame: &banyan::ReplicationFrame) -> banyan::Result<()> {
        Err(Error::InvalidInput("injected prepare failure".into()))
    }

    fn commit(&self, _tx: u64) -> banyan::Result<()> {
        panic!("commit must not run when prepare fails")
    }
}

#[test]
fn synchronous_prepare_failure_precedes_local_journal_commit() {
    let temp = tempfile::tempdir().unwrap();
    let volume = Volume::create(temp.path().join("volume")).unwrap();
    volume.set_replication_coordinator(Some(std::sync::Arc::new(FailingPrepareCoordinator)));

    let error = volume.put("main", "file", b"data".to_vec()).unwrap_err();
    assert!(
        error.to_string().contains("injected prepare failure"),
        "unexpected error: {error}"
    );
    assert_eq!(volume.head_tx(), 0);
    assert!(volume.get("main", "file").is_err());
    drop(volume);

    let reopened = Volume::open_read_only(temp.path().join("volume")).unwrap();
    assert_eq!(reopened.head_tx(), 0);
    assert!(reopened.get("main", "file").is_err());
}

struct FailingCommitCoordinator;

impl ReplicationCoordinator for FailingCommitCoordinator {
    fn prepare(&self, _frame: &banyan::ReplicationFrame) -> banyan::Result<()> {
        Ok(())
    }

    fn commit(&self, _tx: u64) -> banyan::Result<()> {
        Err(Error::InvalidInput("injected commit failure".into()))
    }
}

#[test]
fn synchronous_commit_failure_keeps_local_handle_at_committed_head() {
    let temp = tempfile::tempdir().unwrap();
    let volume = Volume::create(temp.path().join("volume")).unwrap();
    volume.set_replication_coordinator(Some(std::sync::Arc::new(FailingCommitCoordinator)));

    let error = volume.put("main", "file", b"data".to_vec()).unwrap_err();
    assert!(
        error.to_string().contains("injected commit failure"),
        "unexpected error: {error}"
    );
    assert_eq!(volume.head_tx(), 1);
    assert_eq!(volume.get("main", "file").unwrap(), b"data");

    // The handle's head may diverge from the quorum-acknowledged head, so
    // it is fenced: further replicated writes refuse locally instead of
    // building on the diverged transaction.
    let error = volume.put("main", "file2", b"more".to_vec()).unwrap_err();
    assert!(
        error.to_string().contains("fenced"),
        "unexpected error: {error}"
    );
    assert_eq!(volume.head_tx(), 1);
    drop(volume);

    let reopened = Volume::open_read_only(temp.path().join("volume")).unwrap();
    assert_eq!(reopened.head_tx(), 1);
    assert_eq!(reopened.get("main", "file").unwrap(), b"data");
}

#[test]
fn prune_refused_while_replication_coordinator_installed() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source.set_replication_coordinator(Some(std::sync::Arc::new(LocalReplicaCoordinator {
        replica: std::sync::Arc::new(replica),
    })));
    let error = source.prune_journal_before(1).unwrap_err();
    assert!(
        error.to_string().contains("pruning is unavailable"),
        "unexpected error: {error}"
    );
}

#[test]
fn failover_fence_marker_refuses_writable_open() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "f", b"data".to_vec()).unwrap();
    drop(volume);

    std::fs::write(root.join("replication.fenced"), "fenced by failover-ssh\n").unwrap();
    let error = Volume::open(&root)
        .err()
        .expect("fenced volume must refuse writable open");
    assert!(
        error.to_string().contains("fenced by a completed failover"),
        "unexpected error: {error}"
    );
    // Read-only inspection of the superseded copy stays available.
    let read_only = Volume::open_read_only(&root).unwrap();
    assert_eq!(read_only.get("main", "f").unwrap(), b"data");
    drop(read_only);

    // Removing the marker is the explicit operator path back to service.
    std::fs::remove_file(root.join("replication.fenced")).unwrap();
    let reopened = Volume::open(&root).unwrap();
    assert_eq!(reopened.get("main", "f").unwrap(), b"data");
}

#[test]
fn corrupt_journal_anchor_is_rejected_loudly() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "f", b"data".to_vec()).unwrap();
    drop(volume);

    std::fs::write(
        root.join("journal").join("journal.anchor"),
        "9999999999999999\n00000000\n",
    )
    .unwrap();
    let error = Volume::open_read_only(&root)
        .err()
        .expect("corrupt anchor must refuse the open");
    assert!(
        error.to_string().contains("anchor"),
        "unexpected error: {error}"
    );
}

#[test]
fn journal_anchor_adopted_only_on_writable_open() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "f", b"data".to_vec()).unwrap();
    drop(volume);

    let anchor = root.join("journal").join("journal.anchor");
    std::fs::remove_file(&anchor).unwrap();
    // Read-only opens never write the anchor.
    let read_only = Volume::open_read_only(&root).unwrap();
    assert_eq!(read_only.get("main", "f").unwrap(), b"data");
    drop(read_only);
    assert!(!anchor.exists(), "read-only open must not adopt the anchor");

    let writable = Volume::open(&root).unwrap();
    assert!(anchor.exists(), "writable open adopts the anchor");
    writable.put("main", "g", b"more".to_vec()).unwrap();
    assert_eq!(writable.get("main", "g").unwrap(), b"more");
}

#[test]
fn live_backup_coordinates_with_open_writer_and_concurrent_commits() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "base.txt", b"base".to_vec())
        .expect("base write");
    let source_root = volume.root().to_path_buf();
    let destination = source_root.with_file_name("live-backup");
    let volume = std::sync::Arc::new(volume);

    std::thread::scope(|scope| {
        let writer_volume = std::sync::Arc::clone(&volume);
        let writer = scope.spawn(move || {
            for index in 0..32u32 {
                writer_volume
                    .put(
                        "main",
                        &format!("live/{index}.txt"),
                        format!("value-{index}").into_bytes(),
                    )
                    .expect("concurrent write");
            }
        });
        let report = Volume::backup_live_to(&source_root, &destination).expect("live backup");
        writer.join().expect("writer thread");

        let backup = Volume::open_read_only(&destination).expect("open live backup");
        assert_eq!(backup.head_tx(), report.last_tx);
        assert_eq!(backup.get("main", "base.txt").unwrap(), b"base");
        assert_eq!(backup.verify().unwrap().bad_chunks, 0);
    });
}

#[test]
fn legacy_marker_live_backup_and_replication_preserve_marker() {
    const PAYLOAD: &[u8] = b"AgentFS format v1 compatibility fixture.\n";
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/volume-v1");
    let temp = tempfile::tempdir().expect("tempdir");
    let source = temp.path().join("legacy-source");
    copy_dir_recursive(&fixture, &source);
    std::fs::set_permissions(
        source.join("capability.key"),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .expect("chmod fixture capability.key");
    let source_volume = Volume::open(&source).expect("open legacy source");
    assert_eq!(source_volume.head_tx(), 1);

    let backup = temp.path().join("legacy-backup");
    Volume::backup_live_to(&source, &backup).expect("live backup legacy source");
    let backup_volume = Volume::open_read_only(&backup).expect("open legacy backup");
    assert_eq!(
        backup_volume.get("main", "compatibility/v1.txt").unwrap(),
        PAYLOAD
    );
    assert_eq!(
        std::fs::read(backup.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n",
        "live backup must copy the legacy marker verbatim"
    );

    let replica = temp.path().join("legacy-replica");
    Volume::replicate_live_to(&source, &replica).expect("live replication legacy source");
    let replica_volume = Volume::open_read_only(&replica).expect("open legacy replica");
    assert_eq!(
        replica_volume.get("main", "compatibility/v1.txt").unwrap(),
        PAYLOAD
    );
    assert_eq!(
        std::fs::read(replica.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n",
        "live replication must copy the legacy marker verbatim"
    );
}

#[test]
fn live_replication_uses_open_writer_snapshot_lock() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "replicated.txt", b"replicated".to_vec())
        .expect("write");
    let destination = volume.root().with_file_name("live-replica");
    let report = Volume::replicate_live_to(volume.root(), &destination).expect("live replication");
    assert_eq!(report.source_last_tx, report.destination_last_tx);
    assert_eq!(report.bad_chunks, 0);
    let replica = Volume::open_read_only(&destination).expect("open replica");
    assert_eq!(replica.head_tx(), volume.head_tx());
    assert_eq!(
        replica.get("main", "replicated.txt").unwrap(),
        b"replicated"
    );
}

#[test]
fn writable_open_refuses_to_regenerate_missing_key_for_encrypted_volume() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "encrypted.txt", b"encrypted".to_vec())
        .unwrap();
    let root = volume.root().to_path_buf();
    drop(volume);
    std::fs::remove_file(root.join("capability.key")).unwrap();

    let error = match Volume::open(&root) {
        Ok(_) => panic!("missing key must not be regenerated"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("encrypted chunks exist"),
        "unexpected error: {error}"
    );
}

#[test]
fn writable_open_refuses_corrupt_capability_key() {
    let (_temp, volume) = new_volume();
    volume.put("main", "data", b"data".to_vec()).unwrap();
    let root = volume.root().to_path_buf();
    drop(volume);
    std::fs::write(root.join("capability.key"), b"corrupt").unwrap();

    let error = match Volume::open(&root) {
        Ok(_) => panic!("corrupt key must fail writable open"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("capability key") && error.to_string().contains("corrupt"),
        "unexpected error: {error}"
    );
}

#[test]
fn rotate_encryption_key_preserves_retained_time_travel_history() {
    let (_temp, volume) = new_volume();
    let first_tx = volume
        .put("main", "history.txt", b"old version".to_vec())
        .unwrap();
    volume
        .put("main", "history.txt", b"new version".to_vec())
        .unwrap();
    volume.rotate_encryption_key().unwrap();

    assert_eq!(volume.get("main", "history.txt").unwrap(), b"new version");
    let historical = Volume::open_at(volume.root(), first_tx).unwrap();
    assert_eq!(
        historical.get("main", "history.txt").unwrap(),
        b"old version"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn rotate_encryption_key_accepts_immediate_post_rotation_writes() {
    let (_temp, volume) = new_volume();
    volume.put("main", "before", b"before".to_vec()).unwrap();
    volume.rotate_encryption_key().unwrap();
    volume
        .put("main", "after", b"after".to_vec())
        .expect("write immediately after rotation");
    assert_eq!(volume.get("main", "after").unwrap(), b"after");
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

fn external_options(path: &Path) -> banyan::VolumeOpenOptions {
    banyan::VolumeOpenOptions::external_key_file(path.to_path_buf())
}

#[test]
fn external_key_create_open_and_wrong_key_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("keys").join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    assert!(!root.join("capability.key").exists());
    assert!(root.join("key.meta").exists());
    assert!(key_path.exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            key_path.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    volume
        .put("main", "secret.txt", b"external secret".to_vec())
        .unwrap();
    drop(volume);

    let missing = match Volume::open(&root) {
        Ok(_) => panic!("external-bound volume opened without its key"),
        Err(error) => error,
    };
    assert!(missing.to_string().contains("external key"));
    let opened = Volume::open_with_options(&root, &options).unwrap();
    assert_eq!(
        opened.get("main", "secret.txt").unwrap(),
        b"external secret"
    );
    drop(opened);

    let wrong_path = temp.path().join("wrong.key");
    std::fs::write(&wrong_path, [9u8; 32]).unwrap();
    let wrong = match Volume::open_with_options(&root, &external_options(&wrong_path)) {
        Ok(_) => panic!("wrong external key opened volume"),
        Err(error) => error,
    };
    assert!(
        wrong.to_string().contains("does not match"),
        "unexpected wrong-key error: {wrong}"
    );
}

#[test]
fn external_backup_is_ciphertext_only_and_reopens_with_external_key() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "backup.txt", b"ciphertext backup".to_vec())
        .unwrap();
    let destination = temp.path().join("backup");
    volume.backup_to(&destination).unwrap();

    assert!(destination.join("key.meta").exists());
    assert!(!destination.join("capability.key").exists());
    assert!(!destination.join("capability.key.prev").exists());
    let without_key = match Volume::open_read_only(&destination) {
        Ok(_) => panic!("ciphertext backup opened without external key"),
        Err(error) => error,
    };
    assert!(without_key.to_string().contains("external key"));
    let backup = Volume::open_read_only_with_options(&destination, &options).unwrap();
    assert_eq!(
        backup.get("main", "backup.txt").unwrap(),
        b"ciphertext backup"
    );
    assert_eq!(backup.verify().unwrap().bad_chunks, 0);
}

#[test]
fn external_live_replication_verifies_with_operator_supplied_key() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "replicated.txt", b"external replica".to_vec())
        .unwrap();
    let destination = temp.path().join("replica");
    let report = Volume::replicate_live_to_with_options(&root, &destination, &options).unwrap();
    assert_eq!(report.source_last_tx, report.destination_last_tx);
    assert_eq!(report.bad_chunks, 0);
    assert!(!destination.join("capability.key").exists());
    let replica = Volume::open_read_only_with_options(&destination, &options).unwrap();
    assert_eq!(
        replica.get("main", "replicated.txt").unwrap(),
        b"external replica"
    );
}

#[test]
fn key_migration_roundtrip_preserves_data_and_tokens() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("migrated.key");
    let volume = Volume::create(&root).unwrap();
    volume
        .put("main", "data.txt", b"migration data".to_vec())
        .unwrap();
    let token = volume
        .issue_token(Capability::read_only("main"), None)
        .unwrap();
    volume.migrate_key_to_external(&key_path).unwrap();
    assert!(!root.join("capability.key").exists());
    assert!(root.join("key.meta").exists());
    volume.open_token(&token).unwrap();
    drop(volume);

    let options = external_options(&key_path);
    let external = Volume::open_with_options(&root, &options).unwrap();
    assert_eq!(external.get("main", "data.txt").unwrap(), b"migration data");
    external.open_token(&token).unwrap();
    external.migrate_key_to_internal().unwrap();
    assert!(root.join("capability.key").exists());
    drop(external);

    assert!(!root.join("key.meta").exists());
    let internal = Volume::open(&root).unwrap();
    assert_eq!(internal.get("main", "data.txt").unwrap(), b"migration data");
    internal.open_token(&token).unwrap();
    // Moving back to internal custody must not poison the existing internal
    // rotation path with stale binding metadata.
    internal.rotate_encryption_key().unwrap();
    assert_eq!(internal.get("main", "data.txt").unwrap(), b"migration data");
}

#[test]
fn external_key_rotation_preserves_history_and_activates_new_key() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "before.txt", b"before rotation".to_vec())
        .unwrap();
    let before_tx = volume.head_tx();
    let old_key_bytes = std::fs::read(&key_path).unwrap();
    let old_token = volume
        .issue_token(Capability::read_only("main"), None)
        .unwrap();

    volume.rotate_encryption_key().unwrap();
    let rotated_key_bytes = std::fs::read(&key_path).unwrap();
    assert_ne!(old_key_bytes, rotated_key_bytes);
    assert!(!key_path.with_file_name("volume.key.next").exists());
    assert!(!key_path.with_file_name("volume.key.prev").exists());
    assert_eq!(
        volume.get("main", "before.txt").unwrap(),
        b"before rotation"
    );
    assert!(volume.open_token(&old_token).is_err());

    volume
        .put("main", "after.txt", b"after rotation".to_vec())
        .unwrap();
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    drop(volume);

    let reopened = Volume::open_with_options(&root, &options).unwrap();
    assert_eq!(
        reopened.get("main", "before.txt").unwrap(),
        b"before rotation"
    );
    assert_eq!(
        reopened.get("main", "after.txt").unwrap(),
        b"after rotation"
    );
    let historical = Volume::open_at_with_options(&root, before_tx, &options).unwrap();
    assert_eq!(
        historical.get("main", "before.txt").unwrap(),
        b"before rotation"
    );
    assert!(historical.get("main", "after.txt").is_err());

    let backup = temp.path().join("backup");
    reopened.backup_to(&backup).unwrap();
    let backup = Volume::open_read_only_with_options(&backup, &options).unwrap();
    assert_eq!(backup.get("main", "after.txt").unwrap(), b"after rotation");
    assert_eq!(backup.verify().unwrap().bad_chunks, 0);
}

fn test_key_fingerprint(key: &[u8; 32]) -> [u8; 32] {
    blake3::derive_key("banyan external key fingerprint v1", key)
}

fn hex32(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn write_test_key_meta(root: &Path, current: [u8; 32], previous: Option<[u8; 32]>) {
    let mut body = format!(
        "banyan-key-binding-v1\nmode=external\ncurrent={}\n",
        hex32(&current)
    );
    if let Some(previous) = previous {
        body.push_str(&format!("previous={}\n", hex32(&previous)));
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(body.as_bytes());
    std::fs::write(
        root.join("key.meta"),
        format!("{body}crc={:08x}\n", hasher.finalize()),
    )
    .unwrap();
}

fn raw_key_bytes(path: &Path) -> [u8; 32] {
    std::fs::read(path).unwrap()[..32].try_into().unwrap()
}

#[test]
fn external_rotation_reuses_interrupted_preactivation_next_key() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "data.txt", b"interrupted preactivation".to_vec())
        .unwrap();
    drop(volume);

    let old_key = raw_key_bytes(&key_path);
    let new_key = [7u8; 32];
    let next_path = key_path.with_file_name("volume.key.next");
    std::fs::write(&next_path, new_key).unwrap();
    write_test_key_meta(
        &root,
        test_key_fingerprint(&old_key),
        Some(test_key_fingerprint(&new_key)),
    );
    // The staged sidecar is decryption-only recovery material. Supplying it
    // as the canonical operator key must not make it the primary encryption
    // or token-signing domain before activation.
    assert!(Volume::open_with_options(&root, &external_options(&next_path)).is_err());

    let volume = Volume::open_with_options(&root, &options).unwrap();
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"interrupted preactivation"
    );
    volume.rotate_encryption_key().unwrap();
    assert_eq!(raw_key_bytes(&key_path), new_key);
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"interrupted preactivation"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn external_rotation_resumes_postactivation_cleanup_with_stale_binding() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "data.txt", b"interrupted postactivation".to_vec())
        .unwrap();
    drop(volume);

    let old_key = raw_key_bytes(&key_path);
    let new_key = [8u8; 32];
    std::fs::write(key_path.with_file_name("volume.key.prev"), old_key).unwrap();
    std::fs::write(&key_path, new_key).unwrap();
    // Simulate a crash after the canonical key file became new but before
    // key.meta caught up: current still names old, previous names new.
    write_test_key_meta(
        &root,
        test_key_fingerprint(&old_key),
        Some(test_key_fingerprint(&new_key)),
    );

    let volume = Volume::open_with_options(&root, &options).unwrap();
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"interrupted postactivation"
    );
    assert!(
        volume.migrate_key_to_internal().is_err(),
        "migration must not detach an in-progress rotation from its external sidecars"
    );
    volume.rotate_encryption_key().unwrap();
    assert_eq!(raw_key_bytes(&key_path), new_key);
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"interrupted postactivation"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    assert!(!key_path.with_file_name("volume.key.prev").exists());
}

#[test]
fn external_rotation_recovers_duplicate_next_after_activation() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "data.txt", b"duplicate activation sidecar".to_vec())
        .unwrap();
    drop(volume);

    let old_key = raw_key_bytes(&key_path);
    let new_key = [11u8; 32];
    std::fs::write(key_path.with_file_name("volume.key.prev"), old_key).unwrap();
    std::fs::write(&key_path, new_key).unwrap();
    std::fs::write(key_path.with_file_name("volume.key.next"), new_key).unwrap();
    write_test_key_meta(
        &root,
        test_key_fingerprint(&old_key),
        Some(test_key_fingerprint(&new_key)),
    );

    let volume = Volume::open_with_options(&root, &options).unwrap();
    volume.rotate_encryption_key().unwrap();
    assert_eq!(raw_key_bytes(&key_path), new_key);
    assert!(!key_path.with_file_name("volume.key.next").exists());
    assert!(!key_path.with_file_name("volume.key.prev").exists());
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"duplicate activation sidecar"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn corrupt_external_rotation_sidecar_fails_writable_open() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let options = external_options(&key_path);
    let volume = Volume::create_with_options(&root, &options).unwrap();
    volume
        .put("main", "data.txt", b"external sidecar strictness".to_vec())
        .unwrap();
    drop(volume);

    std::fs::write(key_path.with_file_name("volume.key.prev"), b"torn").unwrap();
    assert!(Volume::open_with_options(&root, &options).is_err());
    let read_only = Volume::open_read_only_with_options(&root, &options).unwrap();
    assert_eq!(
        read_only.get("main", "data.txt").unwrap(),
        b"external sidecar strictness"
    );
}

#[test]
fn internal_rotation_reuses_interrupted_preactivation_next_key() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put(
            "main",
            "data.txt",
            b"internal interrupted preactivation".to_vec(),
        )
        .unwrap();
    drop(volume);

    let staged = [9u8; 32];
    std::fs::write(root.join("capability.key.next"), staged).unwrap();
    let volume = Volume::open(&root).unwrap();
    volume.rotate_encryption_key().unwrap();
    assert_eq!(
        std::fs::read(root.join("capability.key")).unwrap()[..32],
        staged
    );
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"internal interrupted preactivation"
    );
    assert!(!root.join("capability.key.next").exists());
    assert!(!root.join("capability.key.prev").exists());
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

#[test]
fn internal_rotation_resumes_postactivation_without_replacing_loadbearing_prev() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put(
            "main",
            "data.txt",
            b"internal interrupted postactivation".to_vec(),
        )
        .unwrap();
    let old_key_file = std::fs::read(root.join("capability.key")).unwrap();
    let saved_slabs = temp.path().join("saved-slabs");
    std::fs::create_dir(&saved_slabs).unwrap();
    for entry in std::fs::read_dir(root.join("slabs")).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), saved_slabs.join(entry.file_name())).unwrap();
    }

    volume.rotate_encryption_key().unwrap();
    let new_key_file = std::fs::read(root.join("capability.key")).unwrap();
    assert_ne!(old_key_file, new_key_file);
    drop(volume);

    // Recreate the post-activation/pre-retire crash state: scan-preferred
    // low-id slabs still need `.prev`, while the canonical key is already new.
    for entry in std::fs::read_dir(&saved_slabs).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), root.join("slabs").join(entry.file_name())).unwrap();
    }
    std::fs::write(root.join("capability.key.prev"), &old_key_file).unwrap();

    let volume = Volume::open(&root).unwrap();
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"internal interrupted postactivation"
    );
    volume.rotate_encryption_key().unwrap();
    assert_eq!(
        std::fs::read(root.join("capability.key")).unwrap(),
        new_key_file,
        "post-activation resume must finish cleanup, not rotate again"
    );
    assert!(!root.join("capability.key.next").exists());
    assert!(!root.join("capability.key.prev").exists());
    assert_eq!(
        volume.get("main", "data.txt").unwrap(),
        b"internal interrupted postactivation"
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
    drop(volume);

    let reopened = Volume::open(&root).unwrap();
    assert_eq!(
        reopened.get("main", "data.txt").unwrap(),
        b"internal interrupted postactivation"
    );
    assert_eq!(reopened.verify().unwrap().bad_chunks, 0);
}

#[test]
fn corrupt_internal_rotation_sidecar_fails_writable_open() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put("main", "data.txt", b"sidecar strictness".to_vec())
        .unwrap();
    drop(volume);

    std::fs::write(root.join("capability.key.prev"), b"torn").unwrap();
    assert!(Volume::open(&root).is_err());
    let read_only = Volume::open_read_only(&root).unwrap();
    assert_eq!(
        read_only.get("main", "data.txt").unwrap(),
        b"sidecar strictness"
    );
}

#[test]
fn internal_rotation_updates_cached_capability_master() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let volume = Volume::create(&root).unwrap();
    volume
        .put("main", "data.txt", b"internal token rotation".to_vec())
        .unwrap();
    let old_token = volume
        .issue_token(Capability::read_only("main"), None)
        .unwrap();
    volume.rotate_encryption_key().unwrap();
    assert!(volume.open_token(&old_token).is_err());
    let new_token = volume
        .issue_token(Capability::read_only("main"), None)
        .unwrap();
    volume.open_token(&new_token).unwrap();
    drop(volume);

    let reopened = Volume::open(&root).unwrap();
    assert!(reopened.open_token(&old_token).is_err());
    reopened.open_token(&new_token).unwrap();
    assert_eq!(
        reopened.get("main", "data.txt").unwrap(),
        b"internal token rotation"
    );
}

#[test]
fn external_create_refuses_to_adopt_existing_key_file() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("existing.key");
    std::fs::write(&key_path, [3u8; 32]).unwrap();
    let error = match Volume::create_with_options(&root, &external_options(&key_path)) {
        Ok(_) => panic!("create silently adopted an existing external key"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("already exists"));
    assert!(!root.exists());
}

#[test]
fn doctor_reports_external_key_source_and_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("volume");
    let key_path = temp.path().join("volume.key");
    let volume = Volume::create_with_options(&root, &external_options(&key_path)).unwrap();
    volume
        .put("main", "data.txt", b"doctor external".to_vec())
        .unwrap();
    let report = volume.doctor().unwrap();
    assert!(report.healthy);
    assert_eq!(report.key_source, "external");
    assert!(report.capability_key_ok);

    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let report = volume.doctor().unwrap();
    assert!(!report.capability_key_ok);
    assert!(!report.healthy);
}

// ---- group-commit sync batching ----

/// N concurrent durable committers all complete through the sync-group
/// flusher, and every acknowledged commit is durable after reopen.
#[test]
fn concurrent_durable_commits_all_land_after_reopen() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("volume");
    let volume = std::sync::Arc::new(Volume::create(&root).expect("create volume"));
    const WRITERS: usize = 4;
    const OPS: usize = 64;
    for w in 0..WRITERS {
        volume
            .fork("main", &format!("writer-{w}"))
            .expect("fork writer worldline");
    }
    std::thread::scope(|scope| {
        for w in 0..WRITERS {
            let volume = std::sync::Arc::clone(&volume);
            scope.spawn(move || {
                let worldline = format!("writer-{w}");
                for i in 0..OPS {
                    volume
                        .put_batch_with_options(
                            &worldline,
                            vec![WriteFile::new(
                                format!("f{i:03}.bin"),
                                format!("payload-{w}-{i}").into_bytes(),
                            )],
                            WriteOptions::default(),
                        )
                        .expect("concurrent durable commit");
                }
            });
        }
    });
    let head = volume.head_tx();
    drop(volume);

    let volume = Volume::open(&root).expect("reopen");
    assert_eq!(volume.head_tx(), head);
    for w in 0..WRITERS {
        let worldline = format!("writer-{w}");
        for i in 0..OPS {
            assert_eq!(
                volume
                    .get(&worldline, &format!("f{i:03}.bin"))
                    .expect("committed file readable"),
                format!("payload-{w}-{i}").into_bytes().as_slice()
            );
        }
    }
    assert_eq!(volume.verify().expect("verify").bad_chunks, 0);
}

/// A Relaxed commit never joins the sync group: while durable traffic
/// keeps flush rounds pending, relaxed commits return without paying or
/// awaiting any fsync. The bound is deliberately loose — a relaxed commit
/// waits at most one mutation section (µs-scale), never a flush round.
#[test]
fn relaxed_commit_not_blocked_by_durable_sync_group() {
    let (_temp, volume) = new_volume();
    let volume = std::sync::Arc::new(volume);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let background = {
        let volume = std::sync::Arc::clone(&volume);
        let stop = std::sync::Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                volume
                    .put(
                        "main",
                        &format!("durable-bg-{i}"),
                        format!("durable-{i}").into_bytes(),
                    )
                    .expect("background durable commit");
                i += 1;
            }
            i
        })
    };
    for i in 0..32u64 {
        let start = std::time::Instant::now();
        volume
            .put_batch_with_options(
                "main",
                vec![WriteFile::new(
                    format!("relaxed-{i}"),
                    format!("relaxed-{i}").into_bytes(),
                )],
                WriteOptions {
                    durability: Durability::Relaxed,
                },
            )
            .expect("relaxed commit");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "relaxed commit {i} stalled behind a pending sync-group flush"
        );
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let committed = background.join().expect("background writer");
    assert!(committed > 0);
}

/// Fault-injection: an fsync failure inside a flush round fails every
/// pending waiter (their bytes are not provably durable), re-queues the
/// dirty slabs, and later durable commits still proceed. Runs the
/// faulted commit in a child process because the injection is armed via
/// environment.
fn sync_group_fsync_failure_case(test_name: &'static str, kind: &'static str) {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("volume");

    if std::env::var_os("BANYAN_SYNC_FAULT_CHILD").is_none() {
        {
            let volume = Volume::create(&root).expect("create volume");
            volume
                .put("main", "baseline.bin", b"baseline".to_vec())
                .expect("baseline commit");
            // Drain the baseline WAL payload now: the child arms a sync fault,
            // and a writable open that still had pending payloads would spend
            // the injected failure on its recovery backfill instead of the
            // commit under test.
            volume.backfill_journal().expect("baseline backfill");
        }
        let output = std::process::Command::new(std::env::current_exe().expect("current exe"))
            .args([test_name, "--exact", "--nocapture"])
            .env("BANYAN_SYNC_FAULT_CHILD", "1")
            .env("BANYAN_SYNC_FAULT", kind)
            .env("BANYAN_SYNC_FAULT_N", "1")
            .env("BANYAN_SYNC_FAULT_ROOT", &root)
            .output()
            .expect("spawn sync-fault child");
        assert_eq!(
            output.status.code(),
            Some(0),
            "child must survive the injected {kind} fsync failure and finish: {:?}",
            output.status
        );

        // The process exited cleanly, so the faulted commit's journal
        // frame and slab bytes did reach storage; replay keeps it, and
        // the post-failure durable commit landed too.
        let volume = Volume::open(&root).expect("reopen");
        assert_eq!(volume.head_tx(), 3);
        assert_eq!(
            volume
                .get("main", "after.bin")
                .expect("post-failure commit"),
            b"recovered"
        );
        assert_eq!(volume.verify().expect("verify").bad_chunks, 0);
        return;
    }

    let root = PathBuf::from(std::env::var("BANYAN_SYNC_FAULT_ROOT").expect("fault root"));
    let volume = Volume::open(&root).expect("child open");
    // Slab syncs only happen for entries above WAL_MAX_INLINE; small payloads
    // ride the journal and are covered by the journal2 sync instead.
    let payload = if kind == "slab" {
        crash_inflight_payload()
    } else {
        b"unlucky".to_vec()
    };
    let failed = volume.put("main", "failed.bin", payload);
    assert!(
        failed.is_err(),
        "injected {kind} fsync failure must fail the durable commit"
    );
    // The dirty slab ids were re-queued, the journal still accepts
    // appends, and a later commit joins a fresh flush round that succeeds.
    volume
        .put("main", "after.bin", b"recovered".to_vec())
        .expect("commit after fsync failure");
    std::process::exit(0);
}

#[test]
fn sync_group_slab_fsync_failure_fails_commit_and_recovers() {
    sync_group_fsync_failure_case(
        "sync_group_slab_fsync_failure_fails_commit_and_recovers",
        "slab",
    );
}

#[test]
fn sync_group_journal2_fsync_failure_fails_commit_and_recovers() {
    sync_group_fsync_failure_case(
        "sync_group_journal2_fsync_failure_fails_commit_and_recovers",
        "journal2",
    );
}

// ---- N8 journal-carried payloads (WAL) ----

fn journal2_segment_count(root: &Path) -> usize {
    std::fs::read_dir(root.join("journal"))
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "journal2"))
        .count()
}

fn newest_v1_journal_id(root: &Path) -> u64 {
    std::fs::read_dir(root.join("journal"))
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "journal"))
        .filter_map(|path| {
            path.file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| u64::from_str_radix(stem, 16).ok())
        })
        .max()
        .unwrap_or(0)
}

fn slab_bytes(root: &Path) -> u64 {
    std::fs::read_dir(root.join("slabs"))
        .unwrap()
        .flatten()
        .map(|entry| entry.metadata().unwrap().len())
        .sum()
}

/// The one-sync claim, asserted behaviorally: a small chunk commit leaves the
/// slab set byte-identical (nothing to fdatasync) while the payload is
/// immediately readable from the journal-resident index, and `verify` covers
/// it. Backfill then materializes it and the second drain is a no-op.
#[test]
fn wal_small_commit_skips_slab_write_and_reads_from_journal() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    assert!(
        journal2_segment_count(&root) >= 1,
        "writable open must upgrade to the WAL stream"
    );
    let slab_before = slab_bytes(&root);
    volume
        .put("main", "small.txt", b"journal-resident".to_vec())
        .unwrap();
    assert_eq!(
        slab_bytes(&root),
        slab_before,
        "a WAL-routed chunk must not be written to a slab in the commit path"
    );
    assert_eq!(
        volume.get("main", "small.txt").unwrap(),
        b"journal-resident"
    );
    let report = volume.verify().unwrap();
    assert_eq!(report.bad_chunks, 0);
    assert!(report.chunks_checked >= 1, "verify must cover WAL payloads");

    let frontier = volume.backfill_journal().unwrap();
    assert!(frontier >= 1);
    assert!(
        slab_bytes(&root) > slab_before,
        "backfill must materialize the payload in a slab"
    );
    assert_eq!(
        volume.backfill_journal().unwrap(),
        frontier,
        "second drain is a no-op"
    );
    assert_eq!(
        volume.get("main", "small.txt").unwrap(),
        b"journal-resident"
    );
    volume.collect_garbage().unwrap();
    assert_eq!(
        volume.get("main", "small.txt").unwrap(),
        b"journal-resident"
    );
}

/// An un-backfilled WAL commit survives a close/reopen (payload replayed from
/// journal2), and the old-binary view refuses it: the anchor records the
/// combined newest id while the v1 scan cannot see `.journal2` names.
#[test]
fn wal_replays_across_reopen_and_old_binary_anchor_refuses() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a", b"one".to_vec()).unwrap();
    drop(volume);

    let v1_newest = newest_v1_journal_id(&root);
    let anchor_text = std::fs::read_to_string(root.join("journal").join("journal.anchor")).unwrap();
    let anchor: u64 = anchor_text.lines().next().unwrap().trim().parse().unwrap();
    assert!(
        anchor > v1_newest,
        "anchor {anchor} must exceed the newest v1 segment {v1_newest}"
    );
    assert!(journal2_segment_count(&root) >= 1);

    // The N8 binary replays the WAL stream and drains it on writable open.
    let reopened = Volume::open(&root).unwrap();
    assert_eq!(reopened.get("main", "a").unwrap(), b"one");
    assert_eq!(reopened.verify().unwrap().bad_chunks, 0);
}

/// Upgrade from a pure-v1 volume (the frozen fixture): writable open freezes
/// `.journal`, continues the id space in `.journal2`, and both pre-upgrade
/// and post-upgrade data read back after a reopen.
#[test]
fn wal_upgrades_pure_v1_volume_in_place() {
    // Frozen compatibility fixtures predate the Banyan rename: their stored
    // plaintext is historical and must not be regenerated, so the expected
    // payload keeps the original AgentFS text.
    const PAYLOAD: &[u8] = b"AgentFS format v1 compatibility fixture.\n";
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/volume-v1");
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path().join("upgraded");
    copy_dir_recursive(&fixture, &root);
    assert_eq!(
        journal2_segment_count(&root),
        0,
        "fixture must start as a pure v1 volume"
    );
    assert_eq!(
        std::fs::read(root.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n"
    );

    let volume = Volume::open(&root).expect("writable open upgrades");
    assert!(
        journal2_segment_count(&root) >= 1,
        "upgrade must allocate the next id in the WAL stream"
    );
    assert_eq!(volume.get("main", "compatibility/v1.txt").unwrap(), PAYLOAD);
    volume
        .put("main", "new/file.txt", b"post-upgrade".to_vec())
        .unwrap();
    assert_eq!(volume.get("main", "new/file.txt").unwrap(), b"post-upgrade");
    drop(volume);

    let reopened = Volume::open_read_only(&root).unwrap();
    assert_eq!(
        reopened.get("main", "compatibility/v1.txt").unwrap(),
        PAYLOAD
    );
    assert_eq!(
        reopened.get("main", "new/file.txt").unwrap(),
        b"post-upgrade"
    );
    assert_eq!(reopened.verify().unwrap().bad_chunks, 0);
    assert_eq!(
        std::fs::read(root.join("VOLUME")).unwrap(),
        b"agentfs-volume-v1\n",
        "WAL upgrade, write, and reopen must not rewrite the legacy volume marker"
    );
}

/// GC pin: a `.journal2` segment holding not-yet-backfilled payloads is not
/// prunable even when its transactions are below the prune target; after an
/// explicit drain (durable `Backfill` marker) the same prune removes it.
#[test]
fn wal_prune_pins_unbackfilled_journal2_segments() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "a", b"one".to_vec()).unwrap();
    volume.checkpoint().unwrap();
    volume.put("main", "a", b"two".to_vec()).unwrap();
    volume.checkpoint().unwrap();

    let before = journal2_segment_count(&root);
    assert!(before >= 3);
    volume.prune_journal_before(1).unwrap();
    assert_eq!(
        journal2_segment_count(&root),
        before,
        "journal2 segment with a journal-resident payload must be pinned"
    );
    assert_eq!(volume.get("main", "a").unwrap(), b"two");

    volume.backfill_journal().unwrap();
    volume.prune_journal_before(2).unwrap();
    assert!(
        journal2_segment_count(&root) < before,
        "drained journal2 segments are prunable"
    );
    drop(volume);

    let reopened = Volume::open(&root).unwrap();
    assert_eq!(reopened.get("main", "a").unwrap(), b"two");
    assert_eq!(reopened.verify().unwrap().bad_chunks, 0);
}

/// `list_children` groups by immediate name in sorted-by-name order even
/// when path order interleaves runs (`a`, `a.txt`, `a/b` — `.` sorts
/// before `/`): split runs merge descendant counts and the unique exact
/// entry survives.
#[test]
fn list_children_groups_interleaved_prefix_names() {
    let (_temp, v) = new_volume();
    v.put_batch(
        "main",
        vec![
            WriteFile::new("a", b"leaf".to_vec()),
            WriteFile::new("a.txt", b"text".to_vec()),
            WriteFile::new("a/b", b"under".to_vec()),
            WriteFile::new("a/c", b"under2".to_vec()),
            WriteFile::new("b", b"bee".to_vec()),
        ],
    )
    .unwrap();
    let (self_file, children) = v.list_children("main", "").unwrap();
    assert!(self_file.is_none());
    let summary: Vec<(&str, bool, usize)> = children
        .iter()
        .map(|c| (c.name.as_str(), c.file.is_some(), c.descendants))
        .collect();
    assert_eq!(
        summary,
        vec![("a", true, 2), ("a.txt", true, 0), ("b", true, 0)]
    );
    assert_eq!(children[0].file.as_ref().unwrap().path, "a");

    let (self_file, children) = v.list_children("main", "a").unwrap();
    assert_eq!(self_file.unwrap().path, "a");
    let names: Vec<&str> = children.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["b", "c"]);
    assert!(children
        .iter()
        .all(|c| c.file.is_some() && c.descendants == 0));
}

#[test]
fn cli_posix_namespace_operations() {
    use std::process::Command;

    let temp = tempfile::tempdir().unwrap();
    let volume_path = temp.path().join("volume");
    let host_payload = temp.path().join("payload.txt");
    std::fs::write(&host_payload, b"payload").unwrap();
    let volume_arg = volume_path.to_str().unwrap();
    let run = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_banyan"))
            .args(args)
            .current_dir(temp.path())
            .output()
            .expect("run banyan");
        assert!(
            result.status.success(),
            "banyan {args:?} failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8_lossy(&result.stdout).into_owned()
    };

    run(&["init", volume_arg]);
    run(&[
        "put",
        volume_arg,
        "file.txt",
        "--file",
        host_payload.to_str().unwrap(),
    ]);
    run(&["mkdir", volume_arg, "dir", "--mode", "750"]);
    run(&["symlink", volume_arg, "dir/link", "../moved.txt"]);
    run(&["hard-link", volume_arg, "file.txt", "copy.txt"]);
    run(&["rename", volume_arg, "file.txt", "moved.txt"]);
    run(&["tag", volume_arg, "moved.txt", "kind", "note"]);
    run(&["untag", volume_arg, "moved.txt", "kind"]);
    run(&["truncate", volume_arg, "moved.txt", "4"]);
    run(&["rename", volume_arg, "dir", "dir2"]);

    let volume = Volume::open_read_only(&volume_path).unwrap();
    assert_eq!(volume.get("main", "moved.txt").unwrap(), b"payl");
    assert!(volume.stat("main", "file.txt").is_err());
    assert_eq!(
        volume.stat("main", "copy.txt").unwrap().object,
        volume.stat("main", "moved.txt").unwrap().object
    );
    assert!(!volume
        .stat("main", "moved.txt")
        .unwrap()
        .attrs
        .contains_key("kind"));

    let dir = volume.stat("main", "dir2").unwrap();
    assert_eq!(
        dir.attrs.get("banyan.posix.type").map(String::as_str),
        Some("dir")
    );
    assert_eq!(
        dir.attrs.get("banyan.posix.mode").map(String::as_str),
        Some("750")
    );
    assert!(volume.stat("main", "dir").is_err());
    let link = volume.stat("main", "dir2/link").unwrap();
    assert_eq!(
        link.attrs.get("banyan.posix.type").map(String::as_str),
        Some("symlink")
    );
    assert_eq!(volume.get("main", "dir2/link").unwrap(), b"../moved.txt");

    let occupied = Command::new(env!("CARGO_BIN_EXE_banyan"))
        .args(["mkdir", volume_arg, "dir2"])
        .output()
        .expect("run duplicate mkdir");
    assert!(!occupied.status.success(), "duplicate mkdir must fail");
}

/// Race network/IPC isolation seam (docs/AGENT-RACES.md): the Python race
/// coordinator resolves `host`/`off`/`loopback` + SysV IPC modes from
/// CLI > provider > providers.json `isolation` > default, and enforces
/// non-host modes with unprivileged user+network(+IPC) namespaces entered
/// by its own helper process. Landlock alone never isolates networking.
/// This test pins the resolution/validation rules and, when this host
/// permits user namespaces, proves the probe really lands in a different
/// network/IPC namespace with working loopback. Skipped gracefully (like
/// the bind-mount dedup probe in banyan.rs) when namespaces or python3 are
/// unavailable; the policy assertions always run when python3 exists.
#[test]
fn race_isolation_policy_and_namespace_probe() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = manifest.join("scripts/wl_race.py");
    assert!(
        script.exists(),
        "race coordinator missing: {}",
        script.display()
    );
    let python = "python3";
    if std::process::Command::new(python)
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipping race isolation test: python3 unavailable");
        return;
    }
    let scripts = manifest.join("scripts");
    let home = std::env::temp_dir().join("banyan-race-isolation-home");
    let policy_code = r#"
import wl_race as w
cases = [
    (w.resolve_isolation(), ("host", "default", "host", "default")),
    (w.resolve_isolation(config_isolation={"network": "off"}),
     ("off", "config", "host", "default")),
    (w.resolve_isolation(spec={"network": "loopback", "ipc": "private"},
                         config_isolation={"network": "off", "ipc": "host"}),
     ("loopback", "provider", "private", "provider")),
    (w.resolve_isolation(spec={"network": "loopback"},
                         config_isolation={"network": "off", "ipc": "private"},
                         cli={"network": "host"}),
     ("host", "cli", "private", "config")),
]
for got, want in cases:
    tup = (got["network"], got["network_source"], got["ipc"], got["ipc_source"])
    assert tup == want, (tup, want)
assert not w.isolation_enforced(w.resolve_isolation())
assert w.isolation_enforced(w.resolve_isolation(cli={"network": "off"}))
for bad in (lambda: w.resolve_isolation(config_isolation={"net": "off"}),
            lambda: w.resolve_isolation(config_isolation={"network": "none"}),
            lambda: w.resolve_isolation(spec={"ipc": "off"}),
            lambda: w.resolve_isolation(spec={"netwrk": "off"}),
            lambda: w.resolve_isolation(spec={"Network": "loopback"}),
            lambda: w.provider({"p": {"argv": ["/bin/true"],
                                      "network": "airgap"}}, "p"),
            lambda: w.provider({"p": {"argv": ["/bin/true"],
                                      "unrelated": True}}, "p")):
    try:
        bad()
    except ValueError:
        pass
    else:
        raise AssertionError("invalid isolation config accepted")
print("policy-ok")
"#;
    let policy = std::process::Command::new(python)
        .arg("-c")
        .arg(policy_code)
        .env("PYTHONPATH", &scripts)
        .env("WORLDLINE_HOME", &home)
        .current_dir(manifest)
        .output()
        .expect("run wl_race policy checks");
    assert!(
        policy.status.success(),
        "wl_race isolation policy checks failed: {}",
        String::from_utf8_lossy(&policy.stderr)
    );
    assert!(String::from_utf8_lossy(&policy.stdout).contains("policy-ok"));

    let probe = std::process::Command::new(python)
        .arg(&script)
        .args(["--isolation-probe", "loopback", "private"])
        .env("WORLDLINE_HOME", &home)
        .output()
        .expect("run wl_race isolation probe");
    let stdout = String::from_utf8_lossy(&probe.stdout).into_owned();
    if !probe.status.success() || !stdout.contains("\"ok\": true") {
        let stderr = String::from_utf8_lossy(&probe.stderr);
        let combined = format!("{stdout}{stderr}");
        // Skip only when this host denies unprivileged user namespaces
        // (EPERM/EACCES from unshare or the setgroups/uid_map writes). Every
        // other failure — import errors, EINVAL from a broken helper, probe
        // crashes, or enforcement regressions — must make this test red.
        if combined.contains("[Errno 1]") || combined.contains("[Errno 13]") {
            eprintln!("skipping namespace probe assertions (userns denied here): {combined}");
            return;
        }
        panic!("race isolation probe failed for a non-permission reason: {combined}");
    }
    assert!(
        stdout.contains("\"loopback_connect\": true"),
        "loopback probe did not connect inside its namespace: {stdout}"
    );
    let field = |name: &str| -> String {
        let needle = format!("\"{name}\": \"");
        let start = stdout.find(&needle).expect(name) + needle.len();
        stdout[start..].split('"').next().unwrap().to_string()
    };
    let host_net = std::fs::read_link("/proc/self/ns/net")
        .expect("host net ns link")
        .display()
        .to_string();
    let host_ipc = std::fs::read_link("/proc/self/ns/ipc")
        .expect("host ipc ns link")
        .display()
        .to_string();
    assert_ne!(
        field("net"),
        host_net,
        "probe must use a new net ns: {stdout}"
    );
    assert_ne!(
        field("ipc"),
        host_ipc,
        "probe must use a new ipc ns: {stdout}"
    );
}

/// Deterministic incompressible bytes (xorshift), so chunk payloads
/// stay WAL/slab-sized rather than compressing away.
fn physical_test_bytes(seed: u32, len: usize) -> Vec<u8> {
    let mut state = seed.max(1);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            (state >> 24) as u8
        })
        .collect()
}

fn physical_dir_bytes(dir: &Path, suffixes: &[&str]) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if suffixes
                .iter()
                .any(|suffix| path.to_string_lossy().ends_with(suffix))
            {
                total += entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            }
        }
    }
    total
}

/// Physical accounting must see slabs, journal, manifests, and root
/// metadata on disk — categories logical branch quotas never charge —
/// and agree with an independent directory walk.
#[test]
fn physical_usage_accounts_volume_owned_disk_categories() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    // Slab writes need a single ingested chunk larger than WAL_MAX_INLINE
    // (128 KiB): anything smaller rides the journal WAL stream inline and
    // never reaches a slab until backfill. Two full CHUNK_SIZE payloads
    // guarantee direct slab entries under the current write path.
    let mut cursor = std::io::Cursor::new(physical_test_bytes(7, 512 * 1024));
    volume.put_reader("main", "blob", &mut cursor).unwrap();
    volume.checkpoint().unwrap();

    let usage = volume.physical_usage().unwrap();
    let stats = volume.stats("main").unwrap();
    assert_eq!(stats.physical, usage);
    assert_eq!(stats.physical_limit_bytes, None);
    assert_eq!(volume.physical_limit(), None);

    assert!(usage.slab_bytes > 0, "slabs counted: {usage:?}");
    assert!(usage.journal_bytes > 0, "journal counted: {usage:?}");
    assert!(usage.journal_anchor_bytes > 0, "anchor counted: {usage:?}");
    assert!(usage.manifest_bytes > 0, "manifests counted: {usage:?}");
    assert!(
        usage.metadata_bytes > 0,
        "root metadata (VOLUME/key) counted: {usage:?}"
    );
    assert_eq!(
        usage.indexed_slab_bytes + usage.unindexed_slab_bytes,
        usage.slab_bytes
    );
    assert!(usage.indexed_slab_bytes > 0);
    assert_eq!(usage.unrecognized_entries, 0, "{usage:?}");
    assert_eq!(
        usage.total_bytes,
        usage.slab_bytes
            + usage.journal_bytes
            + usage.journal_anchor_bytes
            + usage.manifest_bytes
            + usage.index_bytes
            + usage.metadata_bytes
    );

    // Independent walk: category totals must match the files on disk.
    assert_eq!(
        usage.slab_bytes,
        physical_dir_bytes(&root.join("slabs"), &[".slab"])
    );
    assert_eq!(
        usage.journal_bytes,
        physical_dir_bytes(&root.join("journal"), &[".journal", ".journal2"])
    );
    assert_eq!(
        usage.manifest_bytes,
        physical_dir_bytes(&root.join("manifests"), &[".manifest"])
    );
    assert_eq!(
        usage.journal_anchor_bytes,
        std::fs::metadata(root.join("journal/journal.anchor"))
            .map(|meta| meta.len())
            .unwrap_or(0)
    );
    // Logical accounting still describes the namespace, not the disk:
    // compression/dedup/history make the two diverge in general.
    assert_eq!(stats.logical_bytes_in_worldline, 512 * 1024);
}

/// A slab file with no chunk-index entry is real disk use: physical
/// accounting charges it (as unindexed), while the legacy open-map
/// `slab_bytes` stat does not. Unrecognized files are counted as
/// entries only and never charged bytes.
#[test]
fn physical_usage_charges_unindexed_slabs_but_not_unknown_files() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .put("main", "seed", physical_test_bytes(11, 4096))
        .unwrap();

    let before = volume.physical_usage().unwrap();
    std::fs::write(root.join("slabs/00000000000000ff.slab"), vec![0x5au8; 5000]).unwrap();
    std::fs::write(root.join("mystery.bin"), vec![1u8; 123]).unwrap();

    let after = volume.physical_usage().unwrap();
    assert_eq!(after.slab_bytes, before.slab_bytes + 5000);
    assert_eq!(
        after.unindexed_slab_bytes,
        before.unindexed_slab_bytes + 5000
    );
    assert_eq!(after.indexed_slab_bytes, before.indexed_slab_bytes);
    assert_eq!(after.total_bytes, before.total_bytes + 5000);
    assert_eq!(after.unrecognized_entries, before.unrecognized_entries + 1);
    // The unknown root file's bytes are not claimed as volume-owned.
    assert_eq!(after.metadata_bytes, before.metadata_bytes);
}

/// The volume-wide ceiling refuses new growth with a typed ENOSPC
/// error before journal publication, leaves the namespace untouched,
/// and still lets pure deletes shrink it. Clearing the ceiling
/// restores writes exactly.
#[test]
fn physical_ceiling_refuses_growth_but_allows_pure_deletes() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "seed", physical_test_bytes(3, 4096))
        .unwrap();
    let at_seed = volume.physical_usage().unwrap().total_bytes;

    volume.set_physical_limit(Some(at_seed)).unwrap();
    assert_eq!(volume.physical_limit(), Some(at_seed));
    assert_eq!(
        volume.stats("main").unwrap().physical_limit_bytes,
        Some(at_seed)
    );

    // Pure-delete journal frames are exempt: shrinking stays possible
    // at the ceiling, and the frame growth is honestly re-counted.
    volume.delete_batch("main", &["seed".to_string()]).unwrap();
    assert!(volume.get("main", "seed").is_err());
    let after_delete = volume.physical_usage().unwrap().total_bytes;
    assert!(
        after_delete > at_seed,
        "delete frame must be counted: {after_delete} > {at_seed}"
    );

    // Growth refuses before publication: the file never appears.
    let error = volume
        .put("main", "growth", physical_test_bytes(5, 8192))
        .unwrap_err();
    assert!(
        format!("{error}").contains("physical storage limit exceeded"),
        "{error}"
    );
    assert!(volume.get("main", "growth").is_err());
    // Forks journal too, so they refuse at the ceiling as well.
    assert!(volume.fork("main", "branch").is_err());
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);

    volume.set_physical_limit(None).unwrap();
    assert_eq!(volume.physical_limit(), None);
    volume
        .put("main", "growth", physical_test_bytes(5, 8192))
        .unwrap();
    assert_eq!(
        volume.get("main", "growth").unwrap(),
        physical_test_bytes(5, 8192)
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

/// Streaming ingest enforces the ceiling before writing the chunk that
/// would cross it; with the ceiling cleared the same stream commits
/// and reads back exactly (no half-written file ever publishes).
#[test]
fn physical_ceiling_gates_streaming_ingest() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "seed", physical_test_bytes(13, 2048))
        .unwrap();
    let at_seed = volume.physical_usage().unwrap().total_bytes;
    volume.set_physical_limit(Some(at_seed + 16)).unwrap();

    let mut cursor = std::io::Cursor::new(physical_test_bytes(17, 32 * 1024));
    assert!(volume.put_reader("main", "streamed", &mut cursor).is_err());
    assert!(volume.get("main", "streamed").is_err());

    volume.set_physical_limit(None).unwrap();
    let mut cursor = std::io::Cursor::new(physical_test_bytes(17, 32 * 1024));
    volume.put_reader("main", "streamed", &mut cursor).unwrap();
    assert_eq!(
        volume.get("main", "streamed").unwrap(),
        physical_test_bytes(17, 32 * 1024)
    );
    assert_eq!(volume.verify().unwrap().bad_chunks, 0);
}

/// Checkpointing a transaction with no manifest yet allocates a new
/// manifest file, so it is gated; re-checkpointing the same head adds
/// no net bytes and stays allowed at the ceiling.
#[test]
fn physical_ceiling_gates_new_checkpoint_manifests() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "seed", physical_test_bytes(19, 2048))
        .unwrap();
    let before = volume.physical_usage().unwrap();
    assert_eq!(before.manifest_files, 0);

    volume.set_physical_limit(Some(before.total_bytes)).unwrap();
    assert!(volume.checkpoint().is_err());
    assert_eq!(
        volume.physical_usage().unwrap().manifest_bytes,
        before.manifest_bytes
    );

    volume.set_physical_limit(None).unwrap();
    volume.checkpoint().unwrap();
    let after = volume.physical_usage().unwrap();
    assert!(after.manifest_files >= 1);
    assert!(after.manifest_bytes > before.manifest_bytes);

    // Same head, manifest exists: idempotent re-checkpoint is allowed
    // even with the ceiling exactly at the current total.
    volume.set_physical_limit(Some(after.total_bytes)).unwrap();
    volume.checkpoint().unwrap();
}

fn assert_physical_enospc(error: &Error) {
    assert!(
        matches!(error, Error::BranchPolicy(_, _, errno) if *errno == libc::ENOSPC),
        "expected physical ENOSPC BranchPolicy, got {error:?}"
    );
}

/// A replication frame that needs new chunk bytes must not grow the replica
/// slab files or publish its journal event when the replica is already at
/// its physical ceiling.
#[test]
fn physical_ceiling_gates_replication_chunk_ingest_and_publication() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source
        .put("main", "replicated", physical_test_bytes(23, 32 * 1024))
        .unwrap();
    let frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let before = replica.physical_usage().unwrap();
    replica
        .set_physical_limit(Some(before.total_bytes))
        .unwrap();
    let error = replica.apply_replication_frame(&frame).unwrap_err();
    assert_physical_enospc(&error);
    assert_eq!(replica.head_tx(), 0);
    assert!(replica.get("main", "replicated").is_err());
    let after = replica.physical_usage().unwrap();
    assert_eq!(after.total_bytes, before.total_bytes);
    assert_eq!(after.slab_bytes, before.slab_bytes);
    assert_eq!(after.journal_bytes, before.journal_bytes);

    replica.set_physical_limit(None).unwrap();
    replica.apply_replication_frame(&frame).unwrap();
    assert_eq!(replica.head_tx(), 1);
    assert_eq!(replica.state_digest(), source.state_digest());
}

/// When replication chunks are already indexed (here left as counted
/// unreferenced chunks by a prepare/abort cycle), prepare and apply must
/// still gate their own durable prepare-file and journal-frame growth.
#[test]
fn physical_ceiling_gates_replication_prepare_record_and_journal_frame() {
    let temp = tempfile::tempdir().unwrap();
    let (source, replica) = cloned_empty_volumes(&temp);
    source
        .put("main", "replicated", physical_test_bytes(29, 32 * 1024))
        .unwrap();
    let frame = source
        .replication_frames_since(0, 1)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    replica.prepare_replication_frame(&frame).unwrap();
    replica.abort_prepared_replication_frame().unwrap();
    assert_eq!(replica.head_tx(), 0);
    assert!(!replica.root().join("replication.prepare").exists());

    let before = replica.physical_usage().unwrap();
    replica
        .set_physical_limit(Some(before.total_bytes))
        .unwrap();

    let error = replica.prepare_replication_frame(&frame).unwrap_err();
    assert_physical_enospc(&error);
    assert!(!replica.root().join("replication.prepare").exists());
    assert_eq!(replica.head_tx(), 0);

    let journal_before = replica.physical_usage().unwrap().journal_bytes;
    let error = replica.apply_replication_frame(&frame).unwrap_err();
    assert_physical_enospc(&error);
    assert_eq!(replica.head_tx(), 0);
    assert!(replica.get("main", "replicated").is_err());
    assert_eq!(
        replica.physical_usage().unwrap().journal_bytes,
        journal_before
    );

    replica.set_physical_limit(None).unwrap();
    replica.apply_replication_frame(&frame).unwrap();
    assert_eq!(replica.head_tx(), 1);
    assert_eq!(replica.state_digest(), source.state_digest());
}

/// Gated writers on one handle are serialized through the mutation guard:
/// with room for approximately one commit, two racing commits cannot both
/// publish or push the scanned total beyond the ceiling.
#[test]
fn physical_ceiling_serializes_concurrent_writers() {
    let (_temp, volume) = new_volume();
    volume.put("main", "seed", b"seed".to_vec()).unwrap();
    let before_measure = volume.physical_usage().unwrap().total_bytes;
    volume.put("main", "measure", vec![7u8; 1024]).unwrap();
    let one_commit_delta = volume
        .physical_usage()
        .unwrap()
        .total_bytes
        .saturating_sub(before_measure);
    volume.delete_batch("main", &["measure".into()]).unwrap();
    let base = volume.physical_usage().unwrap().total_bytes;
    let ceiling = base + one_commit_delta;
    volume.set_physical_limit(Some(ceiling)).unwrap();

    let volume = std::sync::Arc::new(volume);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
    let mut handles = Vec::new();
    for path in ["a", "b"] {
        let volume = volume.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            volume.put("main", path, vec![7u8; 1024])
        }));
    }
    barrier.wait();
    let results: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    let successes = results.iter().filter(|result| result.is_ok()).count();
    assert_eq!(successes, 1, "results: {results:?}");
    for result in results.iter().filter_map(|result| result.as_ref().err()) {
        assert_physical_enospc(result);
    }
    assert!(volume.physical_usage().unwrap().total_bytes <= ceiling);
    let present = ["a", "b"]
        .iter()
        .filter(|path| volume.get("main", path).is_ok())
        .count();
    assert_eq!(present, 1);
}

/// Installing/clearing a ceiling is itself serialized with commits. Each
/// racing operation must be atomic: a successful commit is readable, while
/// a refused commit leaves no partial namespace entry.
#[test]
fn physical_limit_installation_is_serialized_with_commits() {
    let (_temp, volume) = new_volume();
    volume.put("main", "seed", b"seed".to_vec()).unwrap();
    let volume = std::sync::Arc::new(volume);

    for round in 0..20 {
        let current = volume.physical_usage().unwrap().total_bytes;
        let path = format!("race-{round}");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let setter = {
            let volume = volume.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                volume.set_physical_limit(Some(current + 128))
            })
        };
        let writer = {
            let volume = volume.clone();
            let barrier = barrier.clone();
            let path = path.clone();
            std::thread::spawn(move || {
                barrier.wait();
                volume.put("main", &path, vec![9u8; 4096])
            })
        };
        barrier.wait();
        setter.join().unwrap().unwrap();
        let write_result = writer.join().unwrap();
        if write_result.is_ok() {
            assert_eq!(volume.get("main", &path).unwrap(), vec![9u8; 4096]);
        } else {
            assert!(volume.get("main", &path).is_err());
        }
        volume.set_physical_limit(None).unwrap();
    }
}

/// Small WAL-routed payloads are visible as pending journal payload bytes,
/// overlap the journal total rather than adding to it, and move into slab
/// bytes when explicitly backfilled.
#[test]
fn physical_accounting_tracks_wal_pending_and_backfill() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "small", physical_test_bytes(31, 8 * 1024))
        .unwrap();
    let pending = volume.physical_usage().unwrap();
    assert!(pending.pending_wal_payload_bytes > 0);
    assert_eq!(
        pending.total_bytes,
        pending.slab_bytes
            + pending.journal_bytes
            + pending.journal_anchor_bytes
            + pending.manifest_bytes
            + pending.index_bytes
            + pending.metadata_bytes
    );

    let slab_before = pending.slab_bytes;
    volume.backfill_journal().unwrap();
    let backfilled = volume.physical_usage().unwrap();
    assert_eq!(backfilled.pending_wal_payload_bytes, 0);
    assert!(backfilled.slab_bytes > slab_before);
}

/// The ceiling is deliberately session-only: reopening the volume starts
/// unlimited even if the prior handle installed a ceiling.
#[test]
fn physical_limit_does_not_persist_across_reopen() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume
        .set_physical_limit(Some(volume.physical_usage().unwrap().total_bytes))
        .unwrap();
    assert!(volume.physical_limit().is_some());
    drop(volume);

    let reopened = Volume::open(&root).unwrap();
    assert_eq!(reopened.physical_limit(), None);
    reopened
        .put("main", "after-reopen", b"allowed".to_vec())
        .unwrap();
}

/// A batch large enough to route through slabs must refuse before writing
/// any slab bytes when the ceiling has no room for it.
#[test]
fn physical_ceiling_batch_refusal_writes_no_slab_bytes() {
    let (_temp, volume) = new_volume();
    volume.put("main", "seed", b"seed".to_vec()).unwrap();
    let before = volume.physical_usage().unwrap();
    volume
        .set_physical_limit(Some(before.total_bytes + 1))
        .unwrap();
    let files = vec![WriteFile::new("large", physical_test_bytes(37, 160 * 1024))];
    let error = volume.put_batch("main", files).unwrap_err();
    assert_physical_enospc(&error);
    assert!(volume.get("main", "large").is_err());
    let after = volume.physical_usage().unwrap();
    assert_eq!(after.slab_bytes, before.slab_bytes);
}

/// Symlinks are never byte-charged as slab files, and unknown huge files
/// inside an owned directory remain unrecognized entries rather than being
/// attributed to volume-owned slab growth.
#[test]
fn physical_accounting_ignores_slab_symlinks_and_unknown_files() {
    let (temp, volume) = new_volume();
    let root = temp.path().join("volume");
    volume.put("main", "seed", b"seed".to_vec()).unwrap();
    let before = volume.physical_usage().unwrap();

    #[cfg(unix)]
    std::os::unix::fs::symlink("/etc/passwd", root.join("slabs/evil.slab")).unwrap();
    std::fs::write(root.join("slabs/unknown.bin"), vec![1u8; 4096]).unwrap();
    let after = volume.physical_usage().unwrap();
    assert_eq!(after.slab_bytes, before.slab_bytes);
    assert!(after.unrecognized_entries > before.unrecognized_entries);
}

/// Pure deletes remain available at the ceiling in commit-group form, but
/// mixed upsert/delete groups and shrink/overwrite operations are not
/// pseudo-deletes: their journal frames still grow the journal and must be
/// gated before publication.
#[test]
fn physical_ceiling_group_delete_and_shrink_boundaries() {
    let (_temp, volume) = new_volume();
    volume
        .put("main", "victim", physical_test_bytes(41, 4096))
        .unwrap();
    volume
        .put("main", "shrink", physical_test_bytes(43, 4096))
        .unwrap();
    let at_ceiling = volume.physical_usage().unwrap().total_bytes;
    volume.set_physical_limit(Some(at_ceiling)).unwrap();

    volume
        .commit_group(vec![banyan::WorldlineBatch::new(
            "main",
            Vec::new(),
            vec!["victim".to_string()],
        )])
        .unwrap();
    assert!(volume.get("main", "victim").is_err());

    let mixed_error = volume
        .commit_group(vec![banyan::WorldlineBatch::new(
            "main",
            vec![WriteFile::new("replacement", b"new".to_vec())],
            vec!["shrink".to_string()],
        )])
        .unwrap_err();
    assert_physical_enospc(&mixed_error);
    assert!(volume.get("main", "replacement").is_err());
    assert!(volume.get("main", "shrink").is_ok());

    let original = volume.get("main", "shrink").unwrap();
    let truncate_error = volume
        .truncate_file_with_options("main", "shrink", 1, WriteOptions::default())
        .unwrap_err();
    assert_physical_enospc(&truncate_error);
    assert_eq!(volume.get("main", "shrink").unwrap(), original);

    let overwrite_error = volume.write_range("main", "shrink", 0, b"x").unwrap_err();
    assert_physical_enospc(&overwrite_error);
    assert_eq!(volume.get("main", "shrink").unwrap(), original);
}

#[test]
fn create_entry_serializes_competing_creators_and_preserves_children() {
    let (_dir, volume) = new_volume();
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let create = |size| {
            start.wait();
            volume.create_entry("main", WriteFile::new("dir/child", vec![1; size]))
        };
        let first = scope.spawn(move || create(1));
        let second = scope.spawn(move || create(2));
        assert_ne!(
            first.join().unwrap().is_ok(),
            second.join().unwrap().is_ok()
        );
    });
    let child = volume.list("main", "dir/child").unwrap().remove(0);
    let mut marker = WriteFile::new("dir", Vec::new());
    marker
        .attrs
        .insert("banyan.posix.type".into(), "fifo".into());
    assert!(volume.create_entry("main", marker.clone()).is_err());
    marker
        .attrs
        .insert("banyan.posix.type".into(), "dir".into());
    volume.create_entry("main", marker.clone()).unwrap();
    assert!(volume.create_entry("main", marker).is_err());
    let after = volume.list("main", "dir/child").unwrap().remove(0);
    assert_eq!(after.object, child.object);
    assert_eq!(after.size, child.size);
}
