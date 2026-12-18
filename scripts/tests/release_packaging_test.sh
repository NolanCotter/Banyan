#!/usr/bin/env bash
# Focused tests for Banyan release packaging: complete bundle
# composition, unsigned-local vs signed-release modes, codesign/notarization
# fail-closed hooks, signed bundle verification, and publish refusal paths.
#
# Self-contained and offline: stub `banyan`/`worldlined` binaries, a fake
# .app payload, stub codesign/xcrun/ditto/gh tools, and a throwaway OpenSSH
# signing key. No Rust build and no real credentials are involved.
# Run: scripts/tests/release_packaging_test.sh
set -uo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
orig_path=$PATH
work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-release-packaging-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT

passed=0
failed=0
ok() { echo "PASS: $1"; passed=$((passed + 1)); }
bad() { echo "FAIL: $1" >&2; failed=$((failed + 1)); }
skip() { echo "SKIP: $1"; }

expect_success() {
  local name=$1; shift
  if "$@" >"$work/last.out" 2>&1; then ok "$name";
  else bad "$name"; sed 's/^/    /' "$work/last.out" >&2; fi
}
expect_failure() {
  local name=$1; shift
  if "$@" >"$work/last.out" 2>&1; then bad "$name (expected failure)"; sed 's/^/    /' "$work/last.out" >&2;
  else ok "$name"; fi
}
check_grep() {
  local name=$1 file=$2 needle=$3
  if grep -qF -- "$needle" "$file" 2>/dev/null; then ok "$name"; else bad "$name (missing '$needle' in $file)"; fi
}
check_no_grep() {
  local name=$1 file=$2 needle=$3
  if grep -qF -- "$needle" "$file" 2>/dev/null; then bad "$name (unexpected '$needle' in $file)"; else ok "$name"; fi
}
check_absent() {
  if [[ -e $1 ]]; then bad "$2 (unexpected file exists: $1)"; else ok "$2"; fi
}
check_present() {
  if [[ -e $1 ]]; then ok "$2"; else bad "$2 (missing: $1)"; fi
}

# ---------------------------------------------------------------- fixtures
bins="$work/bins"; mkdir -p "$bins"
printf '#!/bin/sh\necho "banyan 0.0.0-test"\n' >"$bins/banyan"
printf '#!/bin/sh\nexit 0\n' >"$bins/worldlined"
chmod +x "$bins/banyan" "$bins/worldlined"

# Gate fail-fast tests only need an executable placeholder: mode validation
# must exit before any forge step runs.
forge_stub="$work/forge-stub"
printf '#!/bin/sh\necho "forge stub must not run in mode-validation tests" >&2\nexit 99\n' \
  >"$forge_stub"
chmod +x "$forge_stub"

app="$work/Banyan.app"
mkdir -p "$app/Contents/MacOS"
printf '#!/bin/sh\nexit 0\n' >"$app/Contents/MacOS/banyan-mac"
printf '<plist><string>test</string></plist>\n' >"$app/Contents/Info.plist"
chmod +x "$app/Contents/MacOS/banyan-mac"

stubbin="$work/stubbin"; mkdir -p "$stubbin"
cat >"$stubbin/codesign" <<'EOF'
#!/bin/sh
echo "codesign $*" >> "${TOOL_LOG:-/dev/null}"
exit 0
EOF
cat >"$stubbin/xcrun" <<'EOF'
#!/bin/sh
echo "xcrun $*" >> "${TOOL_LOG:-/dev/null}"
exit 0
EOF
cat >"$stubbin/ditto" <<'EOF'
#!/bin/sh
echo "ditto $*" >> "${TOOL_LOG:-/dev/null}"
for last; do :; done
printf 'fake-notarization-zip' > "$last"
EOF
cat >"$stubbin/gh" <<'EOF'
#!/bin/sh
echo "gh $*" >> "${GH_LOG:-/dev/null}"
case "${1:-} ${2:-}" in
  "release view") exit 1 ;;
  *) exit 0 ;;
esac
EOF
chmod +x "$stubbin/"*
export TOOL_LOG="$work/tools.log" GH_LOG="$work/gh.log"
: >"$TOOL_LOG"; : >"$GH_LOG"

# Mirrors release_gate.sh: wraps a bundle tarball + its internal manifest
# into an external release manifest in the given mode.
cat >"$work/externalize.py" <<'PY'
import hashlib
import json
import sys
import tarfile
from pathlib import Path

bundle = Path(sys.argv[1])
output = Path(sys.argv[2])
mode = sys.argv[3]

def sha(data):
    return hashlib.sha256(data).hexdigest()

with tarfile.open(bundle, "r:gz") as archive:
    members = {m.name: m for m in archive.getmembers()}
    internal_name = next(n for n in members if n.endswith("/BUNDLE-MANIFEST.json"))
    internal = json.loads(archive.extractfile(members[internal_name]).read())
    root = internal["root"]
    banyan_sha = sha(archive.extractfile(members[f"{root}/banyan-engine"]).read())
    worldlined_sha = sha(archive.extractfile(members[f"{root}/worldlined"]).read())

manifest = {
    "build_id": "test-build",
    "source_revision": "test-revision",
    "source_tree_sha256": "0" * 64,
    "cargo_package_version": "0.0.0-test",
    "cargo_lock_sha256": "0" * 64,
    "binary_sha256": banyan_sha,
    "binary_version": "banyan 0.0.0-test",
    "rustc_version": "test",
    "built_at_utc": "2026-01-01T00:00:00+00:00",
    "mode": mode,
    "artifact": {
        "name": bundle.name,
        "kind": "banyan-bundle-tarball",
        "root": root,
        "sha256": sha(bundle.read_bytes()),
    },
    "bundle": {
        "format_version": internal["format_version"],
        "platform": internal["platform"],
        "root": root,
        "contents": internal["contents"],
    },
    "binaries": {"banyan": banyan_sha, "worldlined": worldlined_sha},
    "macos": internal.get("macos"),
    "signature_file": "banyan-build-manifest.json.sig" if mode == "signed-release" else None,
}
output.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
PY

internal_manifest() {
  # $1 = tarball, $2 = destination file for BUNDLE-MANIFEST.json
  python3 - "$1" "$2" <<'PY'
import sys
import tarfile

tarball, dest = sys.argv[1:3]
with tarfile.open(tarball, "r:gz") as archive:
    for member in archive.getmembers():
        if member.name.endswith("/BUNDLE-MANIFEST.json"):
            with open(dest, "wb") as handle:
                handle.write(archive.extractfile(member).read())
            break
PY
}

assert_internal() {
  # $1 = internal manifest file, $2 = expected mode, $3 = name
  if python3 - "$1" "$2" <<'PY'
import json
import sys

manifest = json.load(open(sys.argv[1]))
expected_mode = sys.argv[2]
assert manifest["mode"] == expected_mode, manifest["mode"]
assert manifest["format_version"] == 2
paths = {entry["path"] for entry in manifest["contents"]}
required = {
    "banyan", "banyan-engine", "worldlined", "banyan-mcp", "banyan-remote",
    "worldline", "worldline-mcp", "worldline-remote", ".worldline-bundle",
    "dashboard/index.html", "INSTALL.md", "LICENSE-MIT", "LICENSE-APACHE",
    "wl_install.py", "wl_project.py", "wl_race.py", "wl_sandbox.py",
    "wl_dashboard.py", "wl_backup.py", "wl_recovery.py",
}
missing = required - paths
assert not missing, f"missing bundle contents: {sorted(missing)}"
assert "BUNDLE-MANIFEST.json" not in paths, "manifest must exclude itself"
assert "__pycache__" not in " ".join(paths)
by_path = {entry["path"]: entry for entry in manifest["contents"]}
assert by_path["banyan"]["type"] == "file" and by_path["banyan"]["sha256"]
assert by_path["banyan-engine"]["type"] == "file" and by_path["banyan-engine"]["sha256"]
assert by_path["banyan"]["sha256"] != by_path["banyan-engine"]["sha256"]
assert by_path["worldline"] == {"path": "worldline", "type": "symlink",
                                "target": "banyan"}
PY
  then ok "$3"; else bad "$3"; fi
}

# ------------------------------------------------------------------- syntax
for script in publish_release.sh sign_release.sh verify_release.sh release_gate.sh; do
  expect_success "bash -n scripts/$script" bash -n "$repo/scripts/$script"
done
expect_success "package-banyan python syntax" \
  python3 -c 'import pathlib,sys; compile(pathlib.Path(sys.argv[1]).read_text(), sys.argv[1], "exec")' \
  "$repo/scripts/package-banyan"

# ------------------------------------------------------- unsigned-local pack
unsigned_tar="$work/banyan-linux.tar.gz"
expect_success "package unsigned-local (default mode)" \
  "$repo/scripts/package-banyan" "$unsigned_tar" --bin-dir "$bins"
check_grep "unsigned-local mode is printed" "$work/last.out" "mode=unsigned-local"
check_grep "unsigned-local warning is printed" "$work/last.out" \
  "unsigned-local bundle is NOT signed"
internal_manifest "$unsigned_tar" "$work/unsigned-internal.json"
assert_internal "$work/unsigned-internal.json" unsigned-local \
  "unsigned bundle contents are complete (engine+CLI+daemon+modules+dashboard)"

sentinel_out="$work/pre-existing-output.tar.gz"
printf 'operator-data\n' >"$sentinel_out"
expect_failure "packager refuses to overwrite a pre-existing output" \
  "$repo/scripts/package-banyan" "$sentinel_out" --bin-dir "$bins"
if [[ $(cat "$sentinel_out") == operator-data ]]; then
  ok "failed packaging preserves a pre-existing output file"
else
  bad "failed packaging preserves a pre-existing output file"
fi

# -------------------------------------------------------- signed, no mac app
signed_tar="$work/signed-linux.tar.gz"
expect_success "package signed-release without macOS payload" \
  "$repo/scripts/package-banyan" "$signed_tar" --bin-dir "$bins" \
  --mode signed-release
internal_manifest "$signed_tar" "$work/signed-internal.json"
assert_internal "$work/signed-internal.json" signed-release \
  "signed bundle contents are complete"
check_grep "signed bundle records no macOS payload" \
  "$work/signed-internal.json" '"app": null'

# ---------------------------------------------- macOS hooks fail closed, etc.
mac_out="$work/mac.tar.gz"
expect_failure "signed macOS payload without identity is refused" \
  env -u BANYAN_MACOS_SIGN_IDENTITY \
  "$repo/scripts/package-banyan" "$mac_out" --bin-dir "$bins" \
  --mode signed-release --macos-app "$app"
check_absent "$mac_out" "no archive written when codesign identity is absent"

if PATH="$orig_path" command -v codesign >/dev/null 2>&1; then
  skip "signed macOS payload without codesign tool (host has a real codesign)"
else
  expect_failure "signed macOS payload without codesign tool is refused" \
    env PATH="$orig_path" BANYAN_MACOS_SIGN_IDENTITY="Developer ID Application: Test (TEAMID)" \
    "$repo/scripts/package-banyan" "$mac_out" --bin-dir "$bins" \
    --mode signed-release --macos-app "$app"
  check_absent "$mac_out" "no archive written when codesign tool is absent"
fi

: >"$TOOL_LOG"
mac_tar="$work/mac-signed.tar.gz"
expect_success "signed macOS payload with stub codesign is packaged" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  BANYAN_MACOS_SIGN_IDENTITY="Developer ID Application: Test (TEAMID)" \
  "$repo/scripts/package-banyan" "$mac_tar" --bin-dir "$bins" \
  --mode signed-release --macos-app "$app"
check_grep "codesign invoked with the configured identity" "$TOOL_LOG" \
  "codesign --force --deep --sign Developer ID Application: Test (TEAMID)"
check_grep "codesign verify invoked" "$TOOL_LOG" "codesign --verify --deep --strict"
internal_manifest "$mac_tar" "$work/mac-internal.json"
assert_internal "$work/mac-internal.json" signed-release \
  "macOS bundle contents are complete"
if python3 - "$work/mac-internal.json" <<'PY'
import json, sys
manifest = json.load(open(sys.argv[1]))
assert manifest["macos"]["app"] == "Banyan.app"
assert manifest["macos"]["codesigned"] is True
assert manifest["macos"]["notarized"] is False
paths = {entry["path"] for entry in manifest["contents"]}
assert "Banyan.app/Contents/MacOS/banyan-mac" in paths
PY
then ok "macOS payload recorded as codesigned (not notarized)"; else bad "macOS payload recorded as codesigned (not notarized)"; fi

expect_failure "notarization without credentials is refused" \
  env -u BANYAN_NOTARY_PROFILE -u APPLE_ID \
  -u APPLE_APP_PASSWORD -u APPLE_TEAM_ID \
  PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  BANYAN_MACOS_SIGN_IDENTITY="Developer ID Application: Test (TEAMID)" \
  BANYAN_NOTARIZE=1 \
  "$repo/scripts/package-banyan" "$work/mac-notarized.tar.gz" \
  --bin-dir "$bins" --mode signed-release --macos-app "$app"
check_absent "$work/mac-notarized.tar.gz" \
  "no archive written when notarization credentials are absent"

expect_failure "notarization in unsigned-local mode is refused" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  BANYAN_NOTARY_PROFILE=test-profile BANYAN_NOTARIZE=1 \
  "$repo/scripts/package-banyan" "$work/mac-notarized.tar.gz" \
  --bin-dir "$bins" --macos-app "$app"
check_absent "$work/mac-notarized.tar.gz" \
  "no archive written for unsigned-local notarization request"

: >"$TOOL_LOG"
expect_success "notarization with keychain profile is packaged" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  BANYAN_MACOS_SIGN_IDENTITY="Developer ID Application: Test (TEAMID)" \
  BANYAN_NOTARY_PROFILE=test-profile BANYAN_NOTARIZE=1 \
  "$repo/scripts/package-banyan" "$work/mac-notarized.tar.gz" \
  --bin-dir "$bins" --mode signed-release --macos-app "$app"
check_grep "notarytool submit invoked" "$TOOL_LOG" "xcrun notarytool submit"
check_grep "stapler staple invoked" "$TOOL_LOG" "xcrun stapler staple"
internal_manifest "$work/mac-notarized.tar.gz" "$work/mac-notarized-internal.json"
if python3 - "$work/mac-notarized-internal.json" <<'PY'
import json, sys
manifest = json.load(open(sys.argv[1]))
assert manifest["macos"]["codesigned"] is True
assert manifest["macos"]["notarized"] is True
PY
then ok "notarized macOS payload recorded in bundle manifest"; else bad "notarized macOS payload recorded in bundle manifest"; fi
check_no_grep "notary profile is not recorded in the bundle" \
  "$work/mac-notarized-internal.json" "test-profile"

expect_failure "notarization with raw Apple app password argv is refused" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  BANYAN_MACOS_SIGN_IDENTITY="Developer ID Application: Test (TEAMID)" \
  BANYAN_NOTARIZE=1 APPLE_ID="release@example.invalid" \
  APPLE_APP_PASSWORD="dummy-secret-password" APPLE_TEAM_ID="TEAMID" \
  "$repo/scripts/package-banyan" "$work/mac-notarized-trio.tar.gz" \
  --bin-dir "$bins" --mode signed-release --macos-app "$app"
check_absent "$work/mac-notarized-trio.tar.gz" \
  "no archive written for raw Apple app password notarization"
check_grep "raw-password refusal requires a keychain profile" "$work/last.out" \
  "BANYAN_NOTARY_PROFILE"
check_no_grep "notary password is not printed by packaging" \
  "$work/last.out" "dummy-secret-password"

# ------------------------------------------------- sign + verify signed bundle
ssh-keygen -q -t ed25519 -N '' -f "$work/release-key" -C banyan-release-test
printf 'releases@banyan %s\n' "$(cat "$work/release-key.pub")" \
  >"$work/allowed_signers"

signed_manifest="$work/manifest.json"
expect_success "externalize signed manifest fixture" \
  python3 "$work/externalize.py" "$signed_tar" "$signed_manifest" signed-release
expect_success "sign_release binds the bundle tarball" \
  "$repo/scripts/sign_release.sh" "$work/release-key" "$signed_manifest" \
  --bundle "$signed_tar"

tampered_tar="$work/tampered.tar.gz"
cp "$signed_tar" "$tampered_tar"; printf 'x' >>"$tampered_tar"
expect_failure "sign_release refuses a bundle that does not match the manifest" \
  "$repo/scripts/sign_release.sh" "$work/release-key" "$signed_manifest" \
  --bundle "$tampered_tar"

mkdir -p "$work/extract"
tar -xzf "$signed_tar" -C "$work/extract"
expect_success "verify_release checks signature + binary + bundle tarball" \
  "$repo/scripts/verify_release.sh" "$signed_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --binary "$work/extract/banyan-linux/banyan-engine" --bundle "$signed_tar"
check_grep "bundle verification is reported" "$work/last.out" \
  "bundle: contents verified"

# ------------------------------------------------- extracted-bundle install
# Regression: installing from an extracted signed bundle must stage the
# bundle's own engine as banyan-engine. In that layout wl_install's HERE
# is the bundle root, where plain `banyan` is the Python CLI and the real
# engine is `banyan-engine`; bundle() used to copy the CLI over the
# engine, discarding it. Load the extracted copy of wl_install.py with
# importlib (so HERE is the bundle root, exactly as for
# `./banyan-linux/banyan install`), monkeypatch diagnostics to avoid
# FUSE/root requirements, and assert the staged engine bytes.
reinstall_extract="$work/reinstall-extract"
mkdir -p "$reinstall_extract"
tar -xzf "$signed_tar" -C "$reinstall_extract"
extracted_bundle="$reinstall_extract/banyan-linux"
if python3 - "$extracted_bundle" "$work/reinstall-prefix" "$repo" <<'PY' >"$work/last.out" 2>&1
import importlib.util
import os
import sys
from pathlib import Path

extracted = Path(sys.argv[1])
prefix = Path(sys.argv[2])
repo = Path(sys.argv[3])
os.environ.pop("BANYAN_BIN_DIR", None)
os.environ.pop("WORLDLINE_BIN_DIR", None)
spec = importlib.util.spec_from_file_location(
    "extracted_wl_install", extracted / "wl_install.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
assert module.HERE == extracted.resolve(), (module.HERE, extracted)
module.diagnostics = lambda: {
    "linux": True, "python_3_10": True, "git": "git",
    "fusermount3": "fusermount3", "fuse_device": True,
}
result = module.install(prefix, False)
release = Path(result["installed"])
original_engine = (extracted / "banyan-engine").read_bytes()
extracted_cli = (extracted / "banyan").read_bytes()
assert (release / "banyan-engine").read_bytes() == original_engine, \
    "staged banyan-engine is not the extracted bundle's engine"
assert (release / "banyan-engine").read_bytes() != extracted_cli, \
    "staged banyan-engine is the Python CLI"
assert (release / "banyan").read_bytes() == extracted_cli, \
    "staged banyan CLI does not match the extracted bundle's CLI"
for name in ("LICENSE-MIT", "LICENSE-APACHE"):
    assert (extracted / name).read_bytes() == (repo / name).read_bytes(), name
PY
then
  ok "installing from the extracted bundle stages its real engine as banyan-engine"
else
  bad "installing from the extracted bundle stages its real engine as banyan-engine"
  sed 's/^/    /' "$work/last.out" >&2
fi

expect_failure "verify_release rejects a tampered bundle tarball" \
  "$repo/scripts/verify_release.sh" "$signed_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$tampered_tar"

# A root-level symlink to ../x must be rejected even though naive normalization
# can make it look like a harmless in-temp path. The malicious tarball is
# signed correctly for its new hash so extraction validation itself is tested.
escape_tar="$work/root-escape.tar.gz"
escape_tree="$work/root-escape-tree"
mkdir -p "$escape_tree"
tar -xzf "$signed_tar" -C "$escape_tree"
ln -s ../outside "$escape_tree/banyan-linux/evil-link"
tar -C "$escape_tree" -czf "$escape_tar" banyan-linux
escape_manifest="$work/root-escape-manifest.json"
python3 "$work/externalize.py" "$escape_tar" "$escape_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$escape_manifest" \
  --bundle "$escape_tar" >"$work/last.out" 2>&1 \
  && ok "sign root-escape validation fixture" || bad "sign root-escape validation fixture"
expect_failure "verify_release rejects a root-level escaping symlink" \
  "$repo/scripts/verify_release.sh" "$escape_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$escape_tar"
check_grep "escaping symlink refusal is explicit" "$work/last.out" \
  "link escapes bundle"

hardlink_tar="$work/hardlink.tar.gz"
python3 - "$signed_tar" "$hardlink_tar" <<'PYBUILD'
import sys
import tarfile

src, dst = sys.argv[1:3]
with tarfile.open(src, "r:gz") as inp, tarfile.open(dst, "w:gz") as out:
    for member in inp.getmembers():
        payload = inp.extractfile(member) if member.isfile() else None
        out.addfile(member, payload)
    evil = tarfile.TarInfo("banyan-linux/evil-hardlink")
    evil.type = tarfile.LNKTYPE
    evil.linkname = "banyan-linux/banyan"
    out.addfile(evil)
PYBUILD
hardlink_manifest="$work/hardlink-manifest.json"
python3 "$work/externalize.py" "$hardlink_tar" "$hardlink_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$hardlink_manifest" \
  --bundle "$hardlink_tar" >"$work/last.out" 2>&1 \
  && ok "sign hardlink validation fixture" || bad "sign hardlink validation fixture"
expect_failure "verify_release rejects hard links in release bundles" \
  "$repo/scripts/verify_release.sh" "$hardlink_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$hardlink_tar"
check_grep "hard-link refusal is explicit" "$work/last.out" \
  "hard links are not supported"

# Symlink-chain extraction regression: lexical target checks alone used to
# allow a/b -> ../.. beneath a -> ., so extracting a later file through that
# chain could write outside the temporary extraction directory. The fixture
# is correctly signed for its own tarball hash, so verification exercises the
# extraction layer rather than signature rejection.
chain_tar="$work/symlink-chain.tar.gz"
pwned_name="PWNED-$(basename "$work")"
python3 - "$signed_tar" "$chain_tar" "$pwned_name" <<'PYBUILD'
import sys
import tarfile

src, dst, pwned_name = sys.argv[1:4]
with tarfile.open(src, "r:gz") as inp, tarfile.open(dst, "w:gz") as out:
    for member in inp.getmembers():
        payload = inp.extractfile(member) if member.isfile() else None
        out.addfile(member, payload)
    link = tarfile.TarInfo("banyan-linux/a")
    link.type = tarfile.SYMTYPE
    link.linkname = "."
    out.addfile(link)
    link = tarfile.TarInfo("banyan-linux/a/b")
    link.type = tarfile.SYMTYPE
    link.linkname = "../.."
    out.addfile(link)
    payload = b"escape\n"
    evil = tarfile.TarInfo(f"banyan-linux/a/b/{pwned_name}")
    evil.size = len(payload)
    import io
    out.addfile(evil, io.BytesIO(payload))
PYBUILD
chain_manifest="$work/symlink-chain-manifest.json"
python3 "$work/externalize.py" "$chain_tar" "$chain_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$chain_manifest" \
  --bundle "$chain_tar" >"$work/last.out" 2>&1 \
  && ok "sign symlink-chain validation fixture" || bad "sign symlink-chain validation fixture"
rm -f "/tmp/$pwned_name"
expect_failure "verify_release rejects symlink-chain extraction escape" \
  "$repo/scripts/verify_release.sh" "$chain_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$chain_tar"
check_absent "/tmp/$pwned_name" \
  "symlink-chain extraction cannot write outside the verifier directory"
check_grep "symlink-chain refusal is explicit" "$work/last.out" \
  "beneath non-directory"

# Cross-field consistency: a correctly signed manifest must not be able to
# attest one banyan hash in compatibility fields and another in bundle contents.
lying_manifest="$work/lying-hashes-manifest.json"
python3 - "$signed_manifest" "$lying_manifest" <<'PYBUILD'
import json
import sys

src, dst = sys.argv[1:3]
manifest = json.load(open(src))
manifest["binary_sha256"] = "0" * 64
manifest["binaries"]["banyan"] = "1" * 64
open(dst, "w").write(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
PYBUILD
"$repo/scripts/sign_release.sh" "$work/release-key" "$lying_manifest" \
  --bundle "$signed_tar" >"$work/last.out" 2>&1 \
  && ok "sign cross-field validation fixture" || bad "sign cross-field validation fixture"
expect_failure "verify_release rejects binary hash fields disagreeing with contents" \
  "$repo/scripts/verify_release.sh" "$lying_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$signed_tar"
check_grep "binary cross-field refusal is explicit" "$work/last.out" \
  "binary_sha256 disagrees"

# A signed tar may bind the bytes of a pycache payload as a whole, but the
# per-file inventory must not silently omit it.
pycache_tar="$work/pycache.tar.gz"
python3 - "$signed_tar" "$pycache_tar" <<'PYBUILD'
import io
import sys
import tarfile

src, dst = sys.argv[1:3]
with tarfile.open(src, "r:gz") as inp, tarfile.open(dst, "w:gz") as out:
    for member in inp.getmembers():
        payload = inp.extractfile(member) if member.isfile() else None
        out.addfile(member, payload)
    payload = b"evil bytecode\n"
    evil = tarfile.TarInfo("banyan-linux/__pycache__/evil.pyc")
    evil.size = len(payload)
    out.addfile(evil, io.BytesIO(payload))
PYBUILD
pycache_manifest="$work/pycache-manifest.json"
python3 "$work/externalize.py" "$pycache_tar" "$pycache_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$pycache_manifest" \
  --bundle "$pycache_tar" >"$work/last.out" 2>&1 \
  && ok "sign pycache validation fixture" || bad "sign pycache validation fixture"
expect_failure "verify_release rejects uninventoried __pycache__ content" \
  "$repo/scripts/verify_release.sh" "$pycache_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$pycache_tar"
check_grep "pycache refusal is explicit" "$work/last.out" \
  "__pycache__ content is not allowed"

# fetch_release prefers the complete signed bundle and keeps a legacy
# engine-only fallback for old releases. The stub gh copies fixture assets.
fetchbin="$work/fetchbin"; mkdir -p "$fetchbin"
fetch_tag=banyan-vtest
printf 'banyan-release %s
' "$(cat "$work/release-key.pub")" \
  >"$work/fetch_allowed_signers"
cat >"$fetchbin/gh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
if [[ \${1:-} == release && \${2:-} == view ]]; then
  printf '%s\n' '$fetch_tag-build-manifest.json' \
    '$fetch_tag-build-manifest.json.sig' '$fetch_tag-allowed_signers' '$fetch_tag-banyan'
  if [[ \${FETCHGH_BUNDLE:-1} == 1 ]]; then
    printf '%s\n' '$fetch_tag-banyan-linux.tar.gz'
  fi
  exit 0
fi
if [[ \${1:-} == release && \${2:-} == download ]]; then
  shift 2
  dest= pattern=
  while [[ \$# -gt 0 ]]; do
    case \$1 in
      --dir) dest=\$2; shift 2 ;;
      -p) pattern=\$2; shift 2 ;;
      *) shift ;;
    esac
  done
  case \$pattern in
    '$fetch_tag-build-manifest.json') cp '$signed_manifest' "\$dest/\$pattern" ;;
    '$fetch_tag-build-manifest.json.sig') cp '$signed_manifest.sig' "\$dest/\$pattern" ;;
    '$fetch_tag-allowed_signers') cp '$work/fetch_allowed_signers' "\$dest/\$pattern" ;;
    '$fetch_tag-banyan-linux.tar.gz') cp '$signed_tar' "\$dest/\$pattern" ;;
    '$fetch_tag-banyan') cp '$work/extract/banyan-linux/banyan-engine' "\$dest/\$pattern" ;;
    *) echo "missing fixture asset: \$pattern" >&2; exit 1 ;;
  esac
  exit 0
fi
echo "unexpected gh invocation: \$*" >&2
exit 1
EOF
chmod +x "$fetchbin/gh"

fetch_dest="$work/fetched-bundle"
expect_success "fetch_release verifies the complete signed bundle"   env PATH="$fetchbin:$orig_path" FETCHGH_BUNDLE=1   "$repo/scripts/fetch_release.sh" "$fetch_tag" NolanCotter/banyan "$fetch_dest"
check_present "$fetch_dest/$fetch_tag-banyan-linux.tar.gz"   "fetch_release leaves the verified bundle tarball"
check_grep "fetch_release reports bundle verification" "$work/last.out"   "signed bundle release artifacts verified"

legacy_fetch_dest="$work/fetched-legacy"
expect_success "fetch_release keeps the legacy engine-only fallback"   env PATH="$fetchbin:$orig_path" FETCHGH_BUNDLE=0   "$repo/scripts/fetch_release.sh" "$fetch_tag" NolanCotter/banyan "$legacy_fetch_dest"
check_present "$legacy_fetch_dest/banyan"   "legacy fallback leaves the verified engine binary"
check_grep "legacy fallback is explicitly deprecated" "$work/last.out"   "deprecated engine-only release flow"

cp -a "$work/extract/banyan-linux" "$work/tampered-tree"
printf '\n# tampered\n' >>"$work/tampered-tree/wl_install.py"
expect_failure "verify_release rejects a tampered extracted bundle" \
  "$repo/scripts/verify_release.sh" "$signed_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$work/tampered-tree"

cp -a "$work/extract/banyan-linux" "$work/extra-tree"
printf 'evil\n' >"$work/extra-tree/evil.txt"
expect_failure "verify_release rejects unexpected bundle contents" \
  "$repo/scripts/verify_release.sh" "$signed_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$work/extra-tree"

cp -a "$work/extract/banyan-linux" "$work/missing-tree"
rm "$work/missing-tree/dashboard/index.html"
expect_failure "verify_release rejects a bundle missing required contents" \
  "$repo/scripts/verify_release.sh" "$signed_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$work/missing-tree"

# macOS payload verification against a signed manifest (stub codesign).
mac_manifest="$work/mac-manifest.json"
python3 "$work/externalize.py" "$work/mac-notarized.tar.gz" "$mac_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$mac_manifest" \
  --bundle "$work/mac-notarized.tar.gz" >"$work/last.out" 2>&1 \
  && ok "sign notarized macOS bundle manifest" || bad "sign notarized macOS bundle manifest"
expect_success "verify_release checks a notarized macOS payload (stub codesign)" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  "$repo/scripts/verify_release.sh" "$mac_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$work/mac-notarized.tar.gz"
check_grep "macOS payload verification is reported" "$work/last.out" \
  "codesign verified"

lying_mac_manifest="$work/lying-macos-manifest.json"
python3 - "$mac_manifest" "$lying_mac_manifest" <<'PYBUILD'
import json
import sys

src, dst = sys.argv[1:3]
manifest = json.load(open(src))
manifest["macos"] = {"app": None, "codesigned": False, "notarized": False,
                     "sign_identity": None}
open(dst, "w").write(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
PYBUILD
"$repo/scripts/sign_release.sh" "$work/release-key" "$lying_mac_manifest" \
  --bundle "$work/mac-notarized.tar.gz" >"$work/last.out" 2>&1 \
  && ok "sign macOS-attestation validation fixture" || bad "sign macOS-attestation validation fixture"
expect_failure "verify_release rejects macOS attestation disagreeing with bundle" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  "$repo/scripts/verify_release.sh" "$lying_mac_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$work/mac-notarized.tar.gz"
check_grep "macOS attestation refusal is explicit" "$work/last.out" \
  "macOS attestation differs"

# Duplicate signed contents entries are ambiguous attestations, not
# last-wins data. Rebuild a tarball whose internal manifest duplicates `banyan`;
# externalize copies that ambiguity into the signed manifest, and verification
# must reject it even though the payload bytes are otherwise correct.
duplicate_contents_tar="$work/duplicate-contents.tar.gz"
python3 - "$signed_tar" "$duplicate_contents_tar" <<'PYBUILD'
import copy
import io
import json
import sys
import tarfile

src, dst = sys.argv[1:3]
with tarfile.open(src, "r:gz") as inp, tarfile.open(dst, "w:gz") as out:
    for member in inp.getmembers():
        payload = inp.extractfile(member).read() if member.isfile() else None
        if member.name.endswith("/BUNDLE-MANIFEST.json"):
            internal = json.loads(payload)
            banyan = next(entry for entry in internal["contents"]
                       if entry.get("path") == "banyan")
            # Prepend a contradictory duplicate. Last-wins collapsing would
            # hide it; verification must reject the ambiguity explicitly.
            bogus = dict(banyan)
            bogus["sha256"] = "1" * 64
            bogus["size"] = 999
            internal["contents"] = [bogus] + internal["contents"]
            payload = (json.dumps(internal, indent=2, sort_keys=True) + "\n").encode()
            member = copy.copy(member)
            member.size = len(payload)
        out.addfile(member, io.BytesIO(payload) if payload is not None else None)
PYBUILD
duplicate_manifest="$work/duplicate-contents-manifest.json"
python3 "$work/externalize.py" "$duplicate_contents_tar" "$duplicate_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$duplicate_manifest" \
  --bundle "$duplicate_contents_tar" >"$work/last.out" 2>&1 \
  && ok "sign duplicate-contents validation fixture" || bad "sign duplicate-contents validation fixture"
expect_failure "verify_release rejects duplicate signed bundle contents entries" \
  "$repo/scripts/verify_release.sh" "$duplicate_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$duplicate_contents_tar"
check_grep "duplicate contents refusal is explicit" "$work/last.out" \
  "duplicate path 'banyan'"

# A signed bundle may normally carry one attested .app. An additional
# inventoried .app must not hide behind that singular attestation or evade
# codesign verification.
extra_app_tar="$work/extra-app.tar.gz"
python3 - "$work/mac-notarized.tar.gz" "$extra_app_tar" <<'PYBUILD'
import copy
import hashlib
import io
import json
import sys
import tarfile

src, dst = sys.argv[1:3]
evil_payload = b"evil app payload\n"
evil_sha = hashlib.sha256(evil_payload).hexdigest()
with tarfile.open(src, "r:gz") as inp, tarfile.open(dst, "w:gz") as out:
    root = None
    members = inp.getmembers()
    for member in members:
        payload = inp.extractfile(member).read() if member.isfile() else None
        if member.name.endswith("/BUNDLE-MANIFEST.json"):
            root = member.name.split("/", 1)[0]
            internal = json.loads(payload)
            internal["contents"].extend([
                {"path": "Evil.app", "type": "directory"},
                {"path": "Evil.app/evil", "type": "file",
                 "size": len(evil_payload), "sha256": evil_sha,
                 "executable": False},
            ])
            payload = (json.dumps(internal, indent=2, sort_keys=True) + "\n").encode()
            member = copy.copy(member)
            member.size = len(payload)
        out.addfile(member, io.BytesIO(payload) if payload is not None else None)
    assert root
    evil_dir = tarfile.TarInfo(f"{root}/Evil.app")
    evil_dir.type = tarfile.DIRTYPE
    evil_dir.mode = 0o755
    out.addfile(evil_dir)
    evil_file = tarfile.TarInfo(f"{root}/Evil.app/evil")
    evil_file.size = len(evil_payload)
    evil_file.mode = 0o644
    out.addfile(evil_file, io.BytesIO(evil_payload))
PYBUILD
extra_app_manifest="$work/extra-app-manifest.json"
python3 "$work/externalize.py" "$extra_app_tar" "$extra_app_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$extra_app_manifest" \
  --bundle "$extra_app_tar" >"$work/last.out" 2>&1 \
  && ok "sign extra-app validation fixture" || bad "sign extra-app validation fixture"
expect_failure "verify_release rejects an additional unattested macOS app payload" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  "$repo/scripts/verify_release.sh" "$extra_app_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$extra_app_tar"
check_grep "extra macOS app refusal is explicit" "$work/last.out" \
  "additional macOS app payload"

# `.app` discovery must be case-insensitive and recursive. Payloads hidden
# below a non-app directory or behind case variation are still macOS app
# bundles and cannot evade the singular attestation/codesign path.
cat >"$work/add_app_payload.py" <<'PYADDAPP'
import copy
import hashlib
import io
import json
import sys
import tarfile

src, dst, relpath = sys.argv[1:4]
evil_payload = b"evil app payload\n"
evil_sha = hashlib.sha256(evil_payload).hexdigest()
parts = relpath.split("/")
with tarfile.open(src, "r:gz") as inp, tarfile.open(dst, "w:gz") as out:
    root = None
    for member in inp.getmembers():
        payload = inp.extractfile(member).read() if member.isfile() else None
        if member.name.endswith("/BUNDLE-MANIFEST.json"):
            root = member.name.split("/", 1)[0]
            internal = json.loads(payload)
            additions = []
            for index, part in enumerate(parts[:-1]):
                additions.append({
                    "path": "/".join(parts[:index + 1]),
                    "type": "directory",
                })
            additions.append({
                "path": relpath,
                "type": "file",
                "size": len(evil_payload),
                "sha256": evil_sha,
                "executable": False,
            })
            internal["contents"].extend(additions)
            payload = (json.dumps(internal, indent=2, sort_keys=True) + "\n").encode()
            member = copy.copy(member)
            member.size = len(payload)
        out.addfile(member, io.BytesIO(payload) if payload is not None else None)
    assert root
    for index, part in enumerate(parts[:-1]):
        directory = tarfile.TarInfo(f"{root}/{'/'.join(parts[:index + 1])}")
        directory.type = tarfile.DIRTYPE
        directory.mode = 0o755
        out.addfile(directory)
    evil_file = tarfile.TarInfo(f"{root}/{relpath}")
    evil_file.size = len(evil_payload)
    evil_file.mode = 0o644
    out.addfile(evil_file, io.BytesIO(evil_payload))
PYADDAPP

nested_app_tar="$work/nested-app.tar.gz"
python3 "$work/add_app_payload.py" "$work/mac-notarized.tar.gz"   "$nested_app_tar" "helpers/Evil.app/evil"
nested_app_manifest="$work/nested-app-manifest.json"
python3 "$work/externalize.py" "$nested_app_tar" "$nested_app_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$nested_app_manifest" \
  --bundle "$nested_app_tar" >"$work/last.out" 2>&1 \
  && ok "sign nested-app validation fixture" || bad "sign nested-app validation fixture"
expect_failure "verify_release rejects a nested unattested macOS app payload" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  "$repo/scripts/verify_release.sh" "$nested_app_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$nested_app_tar"
check_grep "nested macOS app refusal is explicit" "$work/last.out" \
  "additional macOS app payload"

case_app_tar="$work/case-app.tar.gz"
python3 "$work/add_app_payload.py" "$work/mac-notarized.tar.gz" \
  "$case_app_tar" "Evil.APP/evil"
case_app_manifest="$work/case-app-manifest.json"
python3 "$work/externalize.py" "$case_app_tar" "$case_app_manifest" signed-release
"$repo/scripts/sign_release.sh" "$work/release-key" "$case_app_manifest" \
  --bundle "$case_app_tar" >"$work/last.out" 2>&1 \
  && ok "sign case-variant-app validation fixture" || bad "sign case-variant-app validation fixture"
expect_failure "verify_release rejects a case-variant macOS app payload" \
  env PATH="$stubbin:$orig_path" TOOL_LOG="$TOOL_LOG" \
  "$repo/scripts/verify_release.sh" "$case_app_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --bundle "$case_app_tar"
check_grep "case-variant macOS app refusal is explicit" "$work/last.out" \
  "additional macOS app payload"

# ------------------------------------------------------------ unsigned-local
unsigned_manifest="$work/unsigned-manifest.json"
python3 "$work/externalize.py" "$unsigned_tar" "$unsigned_manifest" unsigned-local
expect_success "verify_release --unsigned-local checks bundle hashes" \
  "$repo/scripts/verify_release.sh" "$unsigned_manifest" \
  --unsigned-local --bundle "$unsigned_tar"
check_grep "unsigned-local verification makes no signature claim" \
  "$work/last.out" "NO signature checked"
expect_failure "verify_release refuses an unsigned-local manifest as signed" \
  "$repo/scripts/verify_release.sh" "$unsigned_manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan
expect_failure "verify_release --unsigned-local refuses a signed manifest" \
  "$repo/scripts/verify_release.sh" "$signed_manifest" --unsigned-local
expect_failure "sign_release refuses an unsigned-local manifest" \
  "$repo/scripts/sign_release.sh" "$work/release-key" "$unsigned_manifest"
check_absent "$unsigned_manifest.sig" \
  "no signature created for a refused unsigned-local manifest"

# ------------------------------------------------------------------ publish
tag=banyan-testbundle
publish_env=(env PATH="$stubbin:$orig_path" GH_LOG="$GH_LOG"
  BANYAN_RELEASE_ALLOWED_SIGNERS="$work/allowed_signers"
  BANYAN_RELEASE_IDENTITY=releases@banyan)

: >"$GH_LOG"
expect_failure "publish_release refuses an engine-only binary by default" \
  "${publish_env[@]}" "$repo/scripts/publish_release.sh" \
  "$signed_manifest" "$bins/banyan" "$tag" "nolan/test"
check_grep "engine-only refusal explains the bundle requirement" \
  "$work/last.out" "engine-only"
check_no_grep "engine-only refusal uploads nothing" "$GH_LOG" "release upload"

nosig_manifest="$work/nosig-manifest.json"
cp "$signed_manifest" "$nosig_manifest"
expect_failure "publish_release refuses a bundle without a manifest signature" \
  "${publish_env[@]}" "$repo/scripts/publish_release.sh" \
  "$nosig_manifest" "$signed_tar" "$tag" "nolan/test"
check_grep "missing-signature refusal is explicit" "$work/last.out" \
  "manifest signature missing"

: >"$GH_LOG"
expect_failure "publish_release refuses a tampered bundle before uploading" \
  "${publish_env[@]}" "$repo/scripts/publish_release.sh" \
  "$signed_manifest" "$tampered_tar" "$tag" "nolan/test"
check_no_grep "tampered bundle uploads nothing" "$GH_LOG" "release upload"

: >"$GH_LOG"
expect_success "publish_release publishes a verified signed bundle" \
  "${publish_env[@]}" "$repo/scripts/publish_release.sh" \
  "$signed_manifest" "$signed_tar" "$tag" "nolan/test"
check_grep "bundle tarball asset is uploaded" "$GH_LOG" \
  "$tag-$(basename "$signed_tar")"
check_grep "compatibility banyan asset is uploaded" "$GH_LOG" "$tag-banyan"
check_grep "signed manifest asset is uploaded" "$GH_LOG" \
  "$tag-build-manifest.json"
check_grep "manifest signature asset is uploaded" "$GH_LOG" \
  "$tag-build-manifest.json.sig"
check_grep "allowed_signers asset is uploaded" "$GH_LOG" "$tag-allowed_signers"

# ------------------------------------------------------------ release gate
gate_log="$work/gate-log"
expect_failure "release_gate rejects an unknown mode before building" \
  env FORGE_BIN="$forge_stub" BANYAN_GATE_LOG_DIR="$gate_log" \
  BANYAN_RELEASE_MODE=bogus "$repo/scripts/release_gate.sh"
check_grep "unknown-mode error names the valid modes" "$work/last.out" \
  "BANYAN_RELEASE_MODE must be unsigned-local or signed-release"

expect_failure "release_gate signed mode requires signing configuration" \
  env -u BANYAN_RELEASE_KEY -u BANYAN_RELEASE_ALLOWED_SIGNERS -u BANYAN_RELEASE_IDENTITY \
  FORGE_BIN="$forge_stub" BANYAN_GATE_LOG_DIR="$gate_log" \
  BANYAN_RELEASE_MODE=signed-release \
  "$repo/scripts/release_gate.sh"
check_grep "missing signing configuration is reported" "$work/last.out" \
  "signed-release mode requires signing configuration"

expect_failure "release_gate refuses to publish from unsigned-local mode" \
  env -u BANYAN_RELEASE_KEY -u BANYAN_RELEASE_ALLOWED_SIGNERS -u BANYAN_RELEASE_IDENTITY \
  FORGE_BIN="$forge_stub" BANYAN_GATE_LOG_DIR="$gate_log" \
  BANYAN_RELEASE_MODE=unsigned-local BANYAN_RELEASE_PUBLISH=github \
  "$repo/scripts/release_gate.sh"
check_grep "unsigned-local publish refusal is explicit" "$work/last.out" \
  "requires BANYAN_RELEASE_MODE=signed-release"

# ------------------------------------------- gate manifest generation block
# Extract the manifest-generation python heredoc from release_gate.sh (the
# block consuming the bundle) and run it against a stub repo + the signed
# bundle from above. This covers the gate's schema wiring without a Forge
# build.
fake_repo="$work/fake-repo"
mkdir -p "$fake_repo/target/release" "$work/fakehome"
printf '[package]\nname = "banyan"\nversion = "0.0.0-test"\n' >"$fake_repo/Cargo.toml"
printf 'lock-bytes\n' >"$fake_repo/Cargo.lock"
cp "$bins/banyan" "$bins/worldlined" "$fake_repo/target/release/"
if python3 - "$repo/scripts/release_gate.sh" "$work/gate-manifest-block.py" <<'PY'
import pathlib
import sys

text = pathlib.Path(sys.argv[1]).read_text()
blocks = []
marker = "<<'PY'\n"
rest = text
while marker in rest:
    rest = rest.split(marker, 1)[1]
    block, rest = rest.split("\nPY\n", 1)
    blocks.append(block)
selected = [b for b in blocks if "internal_member" in b]
assert len(selected) == 1, f"expected one bundle manifest block, found {len(selected)}"
pathlib.Path(sys.argv[2]).write_text(selected[0] + "\n")
PY
then
  gate_manifest="$work/gate-manifest.json"
  if env HOME="$work/fakehome" python3 "$work/gate-manifest-block.py" \
      "$gate_manifest" "$fake_repo" test-build test-revision \
      "0000000000000000000000000000000000000000000000000000000000000000" \
      signed-release "$signed_tar" >"$work/last.out" 2>&1; then
    if python3 - "$gate_manifest" "$signed_tar" <<'PY'
import hashlib
import json
import sys
import tarfile
from pathlib import Path

manifest = json.load(open(sys.argv[1]))
bundle = Path(sys.argv[2])
assert manifest["mode"] == "signed-release"
assert manifest["artifact"]["sha256"] == hashlib.sha256(bundle.read_bytes()).hexdigest()
assert manifest["artifact"]["name"] == bundle.name
assert manifest["bundle"]["root"] == "banyan-linux"
assert manifest["bundle"]["contents"], "bundle contents must be embedded"
assert manifest["signature_file"] == "banyan-build-manifest.json.sig"
with tarfile.open(bundle, "r:gz") as archive:
    internal = json.loads(archive.extractfile(
        archive.getmember("banyan-linux/BUNDLE-MANIFEST.json")).read())
assert manifest["bundle"]["contents"] == internal["contents"]
PY
    then
      # The banyan/worldlined hashes in the stub repo differ from the packaged
      # ones only if the stub binaries changed; both came from $bins, so
      # they must match the bundle contents.
      if python3 - "$gate_manifest" <<'PY'
import json
import sys

manifest = json.load(open(sys.argv[1]))
by_path = {entry["path"]: entry for entry in manifest["bundle"]["contents"]}
assert manifest["binaries"]["banyan"] == by_path["banyan-engine"]["sha256"]
assert manifest["binary_sha256"] == by_path["banyan-engine"]["sha256"]
assert manifest["binaries"]["worldlined"] == by_path["worldlined"]["sha256"]
assert manifest["macos"]["app"] is None
PY
      then ok "release_gate manifest block binds mode, artifact and bundle contents";
      else bad "release_gate manifest block binds mode, artifact and bundle contents"; fi
    else
      bad "release_gate manifest block binds mode, artifact and bundle contents"
      sed 's/^/    /' "$work/last.out" >&2
    fi
  else
    bad "release_gate manifest block runs against a stub repo"
    sed 's/^/    /' "$work/last.out" >&2
  fi
else
  bad "release_gate manifest block extraction"
fi

# ------------------------------------------------------------------- summary
echo "release packaging tests: $passed passed, $failed failed"
if (( failed > 0 )); then
  exit 1
fi
