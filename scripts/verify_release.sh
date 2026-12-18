#!/usr/bin/env bash
# Verify a Banyan release manifest and the artifacts it attests.
#
# Signed mode (default; required for anything obtained from a release):
#   verify_release.sh MANIFEST --allowed-signers FILE --identity PRINCIPAL
#                     [--binary PATH] [--bundle PATH]
#   Verifies the OpenSSH signature over MANIFEST, refuses manifests whose
#   mode is `unsigned-local`, re-hashes --binary against `binary_sha256`,
#   and with --bundle re-hashes the whole bundle (tarball SHA-256 against
#   `artifact.sha256`, then every entry against `bundle.contents`,
#   including required Banyan commands, alias symlinks and the internal
#   BUNDLE-MANIFEST.json). Legacy manifests without a `mode`/`bundle` are
#   accepted for --binary checks only; --bundle requires a bundle manifest.
#
# Unsigned-local mode (local archives only, never a release):
#   verify_release.sh MANIFEST --unsigned-local [--bundle PATH]
#   Skips signature checks entirely and requires the manifest itself to
#   declare mode=unsigned-local. Bundle contents are still hash-checked.
set -euo pipefail

manifest=
signers=
identity=
binary=
bundle=
unsigned_local=0
usage() {
  echo "usage: verify_release.sh MANIFEST --allowed-signers FILE --identity PRINCIPAL [--binary PATH] [--bundle PATH]" >&2
  echo "   or: verify_release.sh MANIFEST --unsigned-local [--bundle PATH]" >&2
}
need_value() { [[ $# -ge 2 && -n $2 ]] || { echo "error: $1 requires a value" >&2; usage; exit 2; }; }
while [[ $# -gt 0 ]]; do
  case $1 in
    --allowed-signers) need_value "$1" "${2:-}"; signers=$2; shift 2 ;;
    --identity) need_value "$1" "${2:-}"; identity=$2; shift 2 ;;
    --binary) need_value "$1" "${2:-}"; binary=$2; shift 2 ;;
    --bundle) need_value "$1" "${2:-}"; bundle=$2; shift 2 ;;
    --unsigned-local) unsigned_local=1; shift ;;
    -*) echo "unknown option: $1" >&2; usage; exit 2 ;;
    *) [[ -z $manifest ]] || { echo "error: multiple manifests given" >&2; usage; exit 2; }
       manifest=$1; shift ;;
  esac
done

if (( unsigned_local )); then
  [[ -n $signers || -n $identity ]] && {
    echo "error: --unsigned-local cannot be combined with --allowed-signers/--identity" >&2
    usage; exit 2
  }
  [[ -n $manifest ]] || { usage; exit 2; }
  [[ -f $manifest ]] || { echo "missing manifest: $manifest" >&2; exit 2; }
else
  [[ -n $manifest && -n $signers && -n $identity ]] || { usage; exit 2; }
  [[ -f $manifest && -f $manifest.sig && -f $signers ]] || {
    echo "missing manifest, manifest.sig, or allowed-signers file" >&2
    exit 2
  }
  ssh-keygen -Y verify -f "$signers" -I "$identity" -n banyan-release \
    -s "$manifest.sig" <"$manifest" >/dev/null
  echo "signature: VALID ($identity)"
fi

python3 - "$manifest" "$binary" "$bundle" "$unsigned_local" <<'PY'
import atexit
import hashlib
import json
import os
import posixpath
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

manifest_path, binary_path, bundle_path, unsigned_local = sys.argv[1:5]
unsigned_local = unsigned_local == "1"


def fail(message):
    print(message, file=sys.stderr)
    sys.exit(1)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


try:
    manifest = json.loads(Path(manifest_path).read_text())
except (OSError, json.JSONDecodeError) as exc:
    fail(f"manifest: cannot parse {manifest_path}: {exc}")

mode = manifest.get("mode")
if unsigned_local:
    if mode != "unsigned-local":
        fail("error: --unsigned-local requires a manifest with "
             "mode=unsigned-local; this manifest is not an unsigned-local "
             "artifact (refusing to downgrade a signed release)")
else:
    if mode == "unsigned-local":
        fail("error: manifest mode=unsigned-local; refusing signed-release "
             "verification. Regenerate the bundle/manifest in signed-release "
             "mode via release_gate.sh, or use --unsigned-local for "
             "local-only checking.")
    if mode not in (None, "signed-release"):
        fail(f"error: unknown manifest mode {mode!r}")

print(f"manifest: build_id={manifest.get('build_id', 'unknown')} "
      f"source_revision={manifest.get('source_revision', 'unknown')}")
print(f"manifest: source_tree_sha256={manifest.get('source_tree_sha256', 'unknown')}")
print(f"manifest: binary_sha256={manifest.get('binary_sha256', 'unknown')}")
if mode:
    print(f"manifest: mode={mode}")

if binary_path:
    expected = manifest.get("binary_sha256")
    if not expected:
        fail("binary: manifest has no binary_sha256 to compare against")
    if not Path(binary_path).is_file():
        fail(f"binary: missing file {binary_path}")
    actual = sha256_file(binary_path)
    if actual != expected:
        fail(f"binary: MISMATCH actual={actual} manifest={expected}")
    print("binary: sha256 matches manifest")


def normalize(entry):
    return {
        "path": entry.get("path"),
        "type": entry.get("type"),
        "size": entry.get("size"),
        "sha256": entry.get("sha256"),
        "executable": bool(entry.get("executable", False)),
        "target": entry.get("target"),
    }


def contents_map(entries, label):
    """Build path -> normalized entry, rejecting ambiguous duplicates.

    Python dicts silently collapse duplicate JSON object/list entries. A
    signed contents inventory is an attestation, so duplicate paths are not a
    harmless encoding quirk: different consumers can choose first- or
    last-wins semantics and disagree about what was signed.
    """
    if not isinstance(entries, list):
        fail(f"bundle: {label} contents must be a list")
    result = {}
    for entry in entries:
        if not isinstance(entry, dict) or not entry.get("path"):
            fail(f"bundle: {label} contents has a malformed entry")
        path = entry["path"]
        if not isinstance(path, str):
            fail(f"bundle: {label} contents has a non-string path")
        if path in result:
            fail(f"bundle: {label} contents has duplicate path {path!r}")
        result[path] = normalize(entry)
    return result


def app_payloads_outside_declared(paths, declared_app):
    """Return (declared-present, app payload roots outside the declared app).

    macOS application bundles are directories whose component ends in `.app`.
    Case is insignificant on the platforms where these payloads execute, so
    discovery is case-insensitive. Components beneath the declared top-level
    app are covered by `codesign --deep` and are not separate payloads.
    """
    declared_present = False
    outside = set()
    for path in paths:
        parts = path.split("/")
        if declared_app and parts[0] == declared_app:
            if parts[0].lower().endswith(".app"):
                declared_present = True
            continue
        for index, part in enumerate(parts):
            if part.lower().endswith(".app"):
                outside.add("/".join(parts[:index + 1]))
                break
    return declared_present, sorted(outside)


def compute_contents(root):
    contents = {}
    for path in sorted(root.rglob("*")):
        rel_parts = path.relative_to(root).parts
        if "__pycache__" in rel_parts:
            fail(f"bundle: __pycache__ content is not allowed in release "
                 f"bundles: {path.relative_to(root).as_posix()}")
        rel = path.relative_to(root).as_posix()
        if rel == "BUNDLE-MANIFEST.json":
            continue
        if path.is_symlink():
            entry = {"path": rel, "type": "symlink", "target": os.readlink(path)}
        elif path.is_dir():
            entry = {"path": rel, "type": "directory"}
        elif path.is_file():
            entry = {"path": rel, "type": "file", "size": path.stat().st_size,
                     "sha256": sha256_file(path),
                     "executable": os.access(path, os.X_OK)}
        else:
            fail(f"bundle: unsupported special file in bundle: {rel}")
        contents[rel] = normalize(entry)
    return contents


REQUIRED_FILES = (
    "banyan", "banyan-engine", "worldlined", "banyan-mcp", "banyan-remote",
    ".worldline-bundle", "BUNDLE-MANIFEST.json", "dashboard/index.html",
    "wl_install.py", "wl_project.py", "wl_race.py", "wl_sandbox.py",
    "wl_dashboard.py", "wl_backup.py", "wl_recovery.py",
)
REQUIRED_LINKS = {
    "worldline": "banyan",
    "worldline-mcp": "banyan-mcp",
    "worldline-remote": "banyan-remote",
}
REQUIRED_EXECUTABLES = ("banyan", "banyan-engine", "worldlined", "banyan-mcp",
                       "banyan-remote")


def canonical_tar_name(raw_name):
    """Return a safe normalized relative tar name, or None if unsafe."""
    name = raw_name
    while name.startswith("./"):
        name = name[2:]
    parts = [part for part in name.split("/") if part not in ("", ".")]
    if name.startswith("/") or ".." in parts or not parts:
        return None
    return "/".join(parts)


def extract_bundle_archive_safely(archive, destination):
    """Extract a validated bundle without following tar symlink components.

    tarfile.extractall resolves file paths through symlink members as they are
    encountered. Lexical validation alone is therefore insufficient: a chain
    of otherwise relative links can redirect a later file outside the bundle.
    This extractor rejects hard links, duplicate/conflicting members, and any
    member beneath a symlinked directory, then creates real directories,
    regular files, and symlinks in separate deterministic phases. It never
    writes through a symlink component. Symlinks themselves must resolve
    lexically inside the single bundle root.
    """
    entries = {}
    roots = set()
    total_size = 0
    members = archive.getmembers()
    if len(members) > 20000:
        fail(f"bundle: too many tar members ({len(members)} > 20000)")
    for member in members:
        name = canonical_tar_name(member.name)
        if name is None:
            fail(f"bundle: unsafe tar member {member.name!r}")
        if name in entries:
            fail(f"bundle: duplicate tar member {name!r}")
        if member.issym():
            kind = "symlink"
        elif member.islnk():
            fail(f"bundle: hard links are not supported in release bundles: {name}")
        elif member.isfile():
            kind = "file"
            total_size += member.size
        elif member.isdir():
            kind = "directory"
        else:
            fail(f"bundle: unsupported tar member type: {member.name}")
        entries[name] = (member, kind)
        roots.add(name.split("/", 1)[0])
    if len(roots) != 1:
        fail(f"bundle: tarball must contain exactly one top-level directory, "
             f"found {sorted(roots)}")
    if total_size > 2 * 1024 * 1024 * 1024:
        fail(f"bundle: uncompressed content too large ({total_size} bytes)")
    root_name = roots.pop()

    # No non-directory member may be a path prefix of another member. This
    # rejects regular files beneath symlinked directories regardless of tar
    # ordering, which is what makes the extraction phases below safe.
    kinds = {name: kind for name, (member, kind) in entries.items()}
    for name, (member, kind) in entries.items():
        parts = name.split("/")
        for index in range(1, len(parts)):
            parent = "/".join(parts[:index])
            parent_kind = kinds.get(parent)
            if parent_kind in ("file", "symlink"):
                fail(f"bundle: member {name!r} is beneath non-directory "
                     f"{parent!r} ({parent_kind})")
        if kind == "symlink":
            target = member.linkname
            if target.startswith("/"):
                fail(f"bundle: link escapes bundle: {name} -> {target}")
            resolved = posixpath.normpath(posixpath.join(
                posixpath.dirname(name), target))
            if (resolved == ".." or resolved.startswith("../")
                    or resolved.split("/", 1)[0] != root_name):
                fail(f"bundle: link escapes bundle: {name} -> {target}")

    base = Path(destination)
    for name, (member, kind) in sorted(entries.items()):
        if kind != "directory":
            continue
        target = base / name
        target.mkdir(parents=True, exist_ok=True)
        os.chmod(target, member.mode & 0o777, follow_symlinks=False)

    for name, (member, kind) in sorted(entries.items()):
        if kind != "file":
            continue
        target = base / name
        target.parent.mkdir(parents=True, exist_ok=True)
        source = archive.extractfile(member)
        if source is None:
            fail(f"bundle: cannot read tar member {name!r}")
        with source, target.open("xb") as output:
            shutil.copyfileobj(source, output, length=1024 * 1024)
        os.chmod(target, member.mode & 0o777, follow_symlinks=False)

    for name, (member, kind) in sorted(entries.items()):
        if kind != "symlink":
            continue
        target = base / name
        target.parent.mkdir(parents=True, exist_ok=True)
        os.symlink(member.linkname, target)
    return root_name

if bundle_path:
    bundle_info = manifest.get("bundle")
    if not isinstance(bundle_info, dict) or not bundle_info.get("contents"):
        fail("bundle: manifest does not describe bundle contents "
             "(bundle.contents missing); regenerate the release manifest "
             "with release_gate.sh")
    artifact = manifest.get("artifact") if isinstance(manifest.get("artifact"), dict) else {}
    expected_contents = contents_map(bundle_info["contents"], "signed manifest bundle")

    bundle_file = Path(bundle_path)
    tmpdir = None
    if bundle_file.is_dir():
        tree = bundle_file
        root_name = bundle_file.name
    elif bundle_file.is_file():
        if not artifact.get("sha256"):
            fail("bundle: manifest has no artifact.sha256; cannot verify a "
                 "bundle tarball against it (regenerate with release_gate.sh)")
        actual_tar = sha256_file(bundle_file)
        if actual_tar != artifact["sha256"]:
            fail(f"bundle: tarball sha256 MISMATCH actual={actual_tar} "
                 f"manifest={artifact['sha256']}")
        tmpdir = tempfile.mkdtemp(prefix="banyan-verify-bundle-")
        atexit.register(shutil.rmtree, tmpdir, ignore_errors=True)
        try:
            with tarfile.open(bundle_file, "r:gz") as archive:
                root_name = extract_bundle_archive_safely(archive, tmpdir)
        except (tarfile.TarError, OSError) as exc:
            fail(f"bundle: cannot safely extract tarball {bundle_path}: {exc}")
        tree = Path(tmpdir) / root_name
    else:
        fail(f"bundle: missing bundle path {bundle_path}")

    expected_root = bundle_info.get("root") or artifact.get("root")
    if expected_root and expected_root != root_name:
        fail(f"bundle: root mismatch actual={root_name} manifest={expected_root}")
    if bundle_info.get("platform") not in (None, "linux"):
        fail(f"bundle: unsupported bundle platform "
             f"{bundle_info.get('platform')!r} for this verifier")

    internal_path = tree / "BUNDLE-MANIFEST.json"
    if not internal_path.is_file():
        fail("bundle: missing BUNDLE-MANIFEST.json at bundle root")
    try:
        internal = json.loads(internal_path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        fail(f"bundle: cannot parse BUNDLE-MANIFEST.json: {exc}")
    internal_contents = contents_map(internal.get("contents"), "internal bundle")
    if internal_contents != expected_contents:
        fail("bundle: internal BUNDLE-MANIFEST.json contents differ from the "
             "signed manifest bundle.contents")
    if internal.get("mode") != mode:
        fail(f"bundle: internal mode {internal.get('mode')!r} != manifest mode {mode!r}")
    if internal.get("root") != root_name:
        fail(f"bundle: internal root {internal.get('root')!r} != {root_name!r}")

    # The signed release manifest duplicates some fields for compatibility.
    # Those fields are attestations too: do not let them disagree with the
    # bundle contents merely because publish/fetch normally uses --bundle.
    engine_entry = expected_contents.get("banyan-engine") or {}
    worldlined_entry = expected_contents.get("worldlined") or {}
    if manifest.get("binary_sha256") != engine_entry.get("sha256"):
        fail("bundle: manifest binary_sha256 disagrees with bundle contents[banyan-engine]")
    binaries = manifest.get("binaries")
    if not isinstance(binaries, dict):
        fail("bundle: manifest is missing the binaries cross-check block")
    if binaries.get("banyan") != engine_entry.get("sha256"):
        fail("bundle: manifest binaries.banyan disagrees with bundle contents[banyan-engine]")
    if binaries.get("worldlined") != worldlined_entry.get("sha256"):
        fail("bundle: manifest binaries.worldlined disagrees with bundle contents[worldlined]")

    internal_macos = internal.get("macos")
    external_macos = manifest.get("macos")
    if not isinstance(internal_macos, dict):
        fail("bundle: internal BUNDLE-MANIFEST.json is missing macOS attestation")
    if external_macos != internal_macos:
        fail("bundle: signed manifest macOS attestation differs from the "
             "internal bundle attestation")
    declared_app = internal_macos.get("app")
    if declared_app is not None and not isinstance(declared_app, str):
        fail("bundle: macOS attestation app must be a string or null")
    declared_present, extra_apps = app_payloads_outside_declared(
        expected_contents, declared_app)
    app_names = [declared_app] if declared_app else []
    if declared_app:
        if not declared_present:
            fail(f"bundle: macOS attestation names {declared_app!r}, but that "
                 "app is absent from bundle contents")
        if extra_apps:
            fail(f"bundle: additional macOS app payload(s) {extra_apps} are "
                 "present but not covered by the singular macOS attestation")
        if mode == "signed-release" and internal_macos.get("codesigned") is not True:
            fail("bundle: signed-release macOS app payload is not attested as codesigned")
    elif extra_apps:
        fail(f"bundle: macOS app payload(s) {extra_apps} present but attestation "
             "declares no app")

    actual_contents = compute_contents(tree)
    problems = []
    for path in sorted(set(expected_contents) - set(actual_contents)):
        problems.append(f"missing: {path}")
    for path in sorted(set(actual_contents) - set(expected_contents)):
        problems.append(f"unexpected: {path}")
    for path in sorted(set(actual_contents) & set(expected_contents)):
        if actual_contents[path] != expected_contents[path]:
            problems.append(f"content mismatch: {path}")
    if problems:
        for problem in problems[:20]:
            print(f"bundle: {problem}", file=sys.stderr)
        fail(f"bundle: {len(problems)} content problem(s) against signed manifest")

    for required in REQUIRED_FILES:
        target = tree / required
        if target.is_symlink() or not target.is_file():
            fail(f"bundle: required file missing from bundle: {required}")
    for link, target_name in REQUIRED_LINKS.items():
        link_path = tree / link
        if not link_path.is_symlink() or os.readlink(link_path) != target_name:
            fail(f"bundle: required alias symlink {link} -> {target_name} missing or wrong")
    for name in REQUIRED_EXECUTABLES:
        entry = actual_contents.get(name) or {}
        if not entry.get("executable"):
            fail(f"bundle: required command is not executable: {name}")

    macos = manifest.get("macos") or internal.get("macos") or {}
    if app_names:
        attested_app = macos.get("app") if isinstance(macos, dict) else None
        if set(app_names) != ({attested_app} if attested_app else set()):
            fail(f"bundle: macOS app payload set {app_names} is not exactly "
                 f"the attested app {attested_app!r}")
        if mode == "signed-release" and macos.get("codesigned") is not True:
            fail("bundle: signed-release bundle carries a macOS .app without "
                 "codesign attestation in the signed manifest")
        codesign = shutil.which("codesign")
        for app_name in app_names:
            app_entry = actual_contents.get(app_name) or {}
            if app_entry.get("type") != "directory":
                fail(f"bundle: macOS payload {app_name} attested in manifest but "
                     "absent from bundle")
            if codesign:
                result = subprocess.run(
                    [codesign, "--verify", "--deep", "--strict",
                     str(tree / app_name)])
                if result.returncode != 0:
                    fail(f"bundle: codesign --verify failed for {app_name}")
                print(f"bundle: macos app {app_name} codesign verified "
                      f"(codesigned={macos.get('codesigned')} "
                      f"notarized={macos.get('notarized')})")
            else:
                print(f"bundle: macos app {app_name} present "
                      f"(codesigned={macos.get('codesigned')} "
                      f"notarized={macos.get('notarized')}; codesign not available "
                  "on this host, relying on signed manifest attestation)")

    print(f"bundle: contents verified ({len(actual_contents)} entries, "
          f"root={root_name})")
    if tmpdir:
        shutil.rmtree(tmpdir, ignore_errors=True)

if unsigned_local:
    print("mode: unsigned-local (NO signature checked; local use only, "
          "not a verified release)")
else:
    print("mode: signed-release verification passed")
PY
