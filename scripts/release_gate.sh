#!/usr/bin/env bash
set -euo pipefail

FORGE=${FORGE_BIN:-"$HOME/.forge/bin/forge"}
if [[ ! -x "$FORGE" ]]; then
  echo "Forge executable not found: $FORGE" >&2
  exit 2
fi

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
log_root=${BANYAN_GATE_LOG_DIR:-"${TMPDIR:-/tmp}/banyan-release-gate-$(date -u +%Y%m%dT%H%M%SZ)"}
build_id=${BANYAN_BUILD_ID:-unreleased}
source_rev=${BANYAN_SOURCE_REV:-$(git -C "$repo" rev-parse --verify HEAD 2>/dev/null || printf 'unknown')}
mkdir -p -- "$log_root"
cd -- "$repo"

# Release mode is explicit and fail-closed. `unsigned-local` produces a
# local, unsigned bundle for testing only and can never be published.
# `signed-release` requires the OpenSSH signing key, allowed_signers and
# identity up front, before any build work starts. When the mode is unset
# it is inferred for compatibility: any signing variable (or a GitHub
# publish request) implies signed-release, otherwise unsigned-local.
release_mode=${BANYAN_RELEASE_MODE:-}
if [[ -z $release_mode ]]; then
  if [[ -n ${BANYAN_RELEASE_KEY:-} || -n ${BANYAN_RELEASE_ALLOWED_SIGNERS:-} \
     || -n ${BANYAN_RELEASE_IDENTITY:-} || ${BANYAN_RELEASE_PUBLISH:-} == github ]]; then
    release_mode=signed-release
  else
    release_mode=unsigned-local
  fi
fi
case $release_mode in
  unsigned-local|signed-release) ;;
  *) echo "error: BANYAN_RELEASE_MODE must be unsigned-local or signed-release (got '$release_mode')" >&2; exit 2 ;;
esac
case ${BANYAN_RELEASE_PUBLISH:-} in
  ""|github) ;;
  *) echo "error: BANYAN_RELEASE_PUBLISH must be unset or 'github' (got '${BANYAN_RELEASE_PUBLISH}')" >&2; exit 2 ;;
esac
if [[ $release_mode == signed-release ]]; then
  missing=()
  [[ -n ${BANYAN_RELEASE_KEY:-} ]] || missing+=("BANYAN_RELEASE_KEY")
  [[ -n ${BANYAN_RELEASE_ALLOWED_SIGNERS:-} ]] || missing+=("BANYAN_RELEASE_ALLOWED_SIGNERS")
  [[ -n ${BANYAN_RELEASE_IDENTITY:-} ]] || missing+=("BANYAN_RELEASE_IDENTITY")
  if (( ${#missing[@]} )); then
    echo "error: signed-release mode requires signing configuration; missing: ${missing[*]}" >&2
    exit 2
  fi
  [[ -f $BANYAN_RELEASE_KEY ]] || { echo "error: BANYAN_RELEASE_KEY is not a file: $BANYAN_RELEASE_KEY" >&2; exit 2; }
  [[ -f $BANYAN_RELEASE_ALLOWED_SIGNERS ]] || { echo "error: BANYAN_RELEASE_ALLOWED_SIGNERS is not a file: $BANYAN_RELEASE_ALLOWED_SIGNERS" >&2; exit 2; }
else
  if [[ -n ${BANYAN_RELEASE_KEY:-} || -n ${BANYAN_RELEASE_ALLOWED_SIGNERS:-} \
     || -n ${BANYAN_RELEASE_IDENTITY:-} ]]; then
    echo "error: signing variables are set but BANYAN_RELEASE_MODE=unsigned-local;" >&2
    echo "       set BANYAN_RELEASE_MODE=signed-release or unset the signing variables" >&2
    exit 2
  fi
fi
if [[ ${BANYAN_RELEASE_PUBLISH:-} == github && $release_mode != signed-release ]]; then
  echo "error: BANYAN_RELEASE_PUBLISH=github requires BANYAN_RELEASE_MODE=signed-release" >&2
  exit 2
fi
case ${BANYAN_NOTARIZE:-} in
  1|true|yes)
    [[ -n ${BANYAN_MACOS_APP:-} ]] || {
      echo "error: BANYAN_NOTARIZE=1 requires BANYAN_MACOS_APP (the .app payload to notarize)" >&2
      exit 2
    }
    [[ -n ${BANYAN_NOTARY_PROFILE:-} ]] || {
      echo "error: BANYAN_NOTARIZE=1 requires BANYAN_NOTARY_PROFILE (keychain-stored notarytool credentials)" >&2
      echo "       Raw Apple app passwords are not accepted in process argv." >&2
      exit 2
    }
    ;;
  ''|0|false|no)
    ;;
  *)
    echo "error: BANYAN_NOTARIZE must be 1/true/yes or unset (got '${BANYAN_NOTARIZE}')" >&2
    exit 2
    ;;
esac
export BANYAN_RELEASE_MODE="$release_mode"
echo "Release mode: $release_mode"

source_tree_sha256=$(python3 - "$repo" <<'PY'
import hashlib
import os
import stat
import sys
from pathlib import Path

root = Path(sys.argv[1])
digest = hashlib.sha256()
excluded = {".git", "target"}
paths = sorted(
    path for path in root.rglob("*")
    if not excluded.intersection(path.relative_to(root).parts)
    and (path.is_file() or path.is_symlink())
)
for path in paths:
    rel = path.relative_to(root).as_posix().encode()
    metadata = path.lstat()
    digest.update(b"F\0" + rel + b"\0" + f"{stat.S_IMODE(metadata.st_mode):o}".encode() + b"\0")
    if path.is_symlink():
        digest.update(b"L\0" + os.readlink(path).encode())
    else:
        digest.update(b"B\0" + path.read_bytes())
    digest.update(b"\0")
print(digest.hexdigest())
PY
)

if [[ "$build_id" != unreleased && "$source_rev" == unknown ]]; then
  echo "BANYAN_SOURCE_REV is required for a named release build" >&2
  exit 2
fi

export BANYAN_BUILD_ID="$build_id"
export BANYAN_SOURCE_REV="$source_rev"
export BANYAN_SOURCE_TREE_SHA256="$source_tree_sha256"
echo "Build ID: $BANYAN_BUILD_ID"
echo "Source revision: $BANYAN_SOURCE_REV"
echo "Source tree SHA-256: $BANYAN_SOURCE_TREE_SHA256"

run_step() {
  local name=$1
  shift
  echo "==> $name"
  "$@" 2>&1 | tee "$log_root/$name.log"
}

run_step fmt "$FORGE" fmt -- --check
run_step clippy "$FORGE" clippy --all-targets -- -D warnings
run_step backup-alias-regression "$FORGE" test --test core backup_rejects_symlink_aliases_of_source_volume
run_step version-provenance-regression "$FORGE" test --bin banyan version_reports_build_and_source_provenance
# The SSH fault tests open many loopback sessions in parallel. Give them an
# isolated ephemeral sshd rather than competing with the shared host sshd,
# and keep separate harness cases from perturbing one another.
run_step test "$repo/scripts/with_test_sshd.sh" "$FORGE" test -- --test-threads=1
run_step release-build "$FORGE" build --release
run_step binary-version ./target/release/banyan --version
run_step binary-sha256 sha256sum ./target/release/banyan

# Compose the complete bundle (engine + daemon + CLI/MCP/remote + modules +
# dashboard), not the engine binary alone. In signed-release mode a supplied
# macOS .app payload must pass codesign/notarization here; package-banyan
# fails closed (and writes no archive) when credentials or tools are absent.
bundle="$log_root/banyan-linux.tar.gz"
rm -f -- "$bundle"
package_args=("$repo/scripts/package-banyan" "$bundle")
if [[ -n ${BANYAN_MACOS_APP:-} ]]; then
  package_args+=(--macos-app "$BANYAN_MACOS_APP")
fi
run_step package-bundle "${package_args[@]}"
run_step bundle-sha256 sha256sum "$bundle"

python3 - "$log_root/banyan-build-manifest.json" "$repo" "$build_id" "$source_rev" "$source_tree_sha256" "$release_mode" "$bundle" <<'PY'
import hashlib
import json
import sys
import tarfile
import tomllib
import subprocess
from datetime import datetime, timezone
from pathlib import Path

output, root_arg, build_id, source_rev, source_tree_sha256, release_mode, bundle_arg = sys.argv[1:]
root = Path(root_arg)
binary = root / "target/release/banyan"
bundle = Path(bundle_arg)
with tarfile.open(bundle, "r:gz") as archive:
    internal_member = next(
        member for member in archive.getmembers()
        if member.name.endswith("/BUNDLE-MANIFEST.json")
    )
    internal = json.loads(archive.extractfile(internal_member).read())
package = tomllib.loads((root / "Cargo.toml").read_text())["package"]
rustup = Path.home() / ".cargo/bin/rustup"
rustc = (
    subprocess.check_output([str(rustup), "which", "rustc"], text=True).strip()
    if rustup.is_file()
    else None
)
rustc_version = (
    subprocess.check_output([rustc, "--version"], text=True).strip()
    if rustc
    else "unknown"
)
manifest = {
    "build_id": build_id,
    "source_revision": source_rev,
    "source_tree_sha256": source_tree_sha256,
    "cargo_package_version": package["version"],
    "cargo_lock_sha256": hashlib.sha256((root / "Cargo.lock").read_bytes()).hexdigest(),
    "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
    "binary_version": subprocess.check_output([str(binary), "--version"], text=True).strip(),
    "rustc_version": rustc_version,
    "built_at_utc": datetime.now(timezone.utc).isoformat(),
    "mode": release_mode,
    "artifact": {
        "name": bundle.name,
        "kind": "banyan-bundle-tarball",
        "root": internal["root"],
        "sha256": hashlib.sha256(bundle.read_bytes()).hexdigest(),
    },
    "bundle": {
        "format_version": internal["format_version"],
        "platform": internal["platform"],
        "root": internal["root"],
        "contents": internal["contents"],
    },
    "binaries": {
        "banyan": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "worldlined": hashlib.sha256((root / "target/release/worldlined").read_bytes()).hexdigest(),
    },
    "macos": internal.get("macos"),
    "signature_file": "banyan-build-manifest.json.sig" if release_mode == "signed-release" else None,
}
Path(output).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
PY

# Signing/verification follows the release mode exactly (validated above):
# signed-release always signs the manifest (bound to the bundle tarball via
# --bundle) and verifies signature + binary + bundle contents; there is no
# partial-signing configuration. unsigned-local verifies bundle contents
# against the unsigned manifest without any signature claim.
if [[ $release_mode == signed-release ]]; then
  run_step sign-manifest "$repo/scripts/sign_release.sh" \
    "$BANYAN_RELEASE_KEY" "$log_root/banyan-build-manifest.json" \
    --bundle "$bundle"
  run_step verify-manifest "$repo/scripts/verify_release.sh" \
    "$log_root/banyan-build-manifest.json" \
    --allowed-signers "$BANYAN_RELEASE_ALLOWED_SIGNERS" \
    --identity "$BANYAN_RELEASE_IDENTITY" \
    --binary "$repo/target/release/banyan" \
    --bundle "$bundle"
else
  run_step verify-bundle-unsigned "$repo/scripts/verify_release.sh" \
    "$log_root/banyan-build-manifest.json" \
    --unsigned-local \
    --bundle "$bundle"
fi

# Optional GitHub Releases distribution: set BANYAN_RELEASE_PUBLISH=github
# (signed-release only, enforced above) to push the complete signed bundle
# tarball + manifest + signature + allowed_signers to a release named after
# BANYAN_RELEASE_TAG (default: build_id). publish_release.sh re-verifies
# the bundle before uploading. Needs gh authenticated with repo scope.
if [[ ${BANYAN_RELEASE_PUBLISH:-} == github ]]; then
  release_tag=${BANYAN_RELEASE_TAG:-$build_id}
  run_step publish-release "$repo/scripts/publish_release.sh" \
    "$log_root/banyan-build-manifest.json" \
    "$bundle" \
    "$release_tag" \
    "${BANYAN_RELEASE_REPO:-NolanCotter/banyan}"
fi

echo "Release gate passed (mode=$release_mode). Bundle: $bundle Manifest: $log_root/banyan-build-manifest.json"
