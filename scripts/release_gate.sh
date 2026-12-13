#!/usr/bin/env bash
set -euo pipefail

FORGE=${FORGE_BIN:-"$HOME/.forge/bin/forge"}
if [[ ! -x "$FORGE" ]]; then
  echo "Forge executable not found: $FORGE" >&2
  exit 2
fi

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
log_root=${AGENTFS_GATE_LOG_DIR:-"${TMPDIR:-/tmp}/agentfs-release-gate-$(date -u +%Y%m%dT%H%M%SZ)"}
build_id=${AGENTFS_BUILD_ID:-unreleased}
source_rev=${AGENTFS_SOURCE_REV:-$(git -C "$repo" rev-parse --verify HEAD 2>/dev/null || printf 'unknown')}
mkdir -p -- "$log_root"
cd -- "$repo"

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
  echo "AGENTFS_SOURCE_REV is required for a named release build" >&2
  exit 2
fi

export AGENTFS_BUILD_ID="$build_id"
export AGENTFS_SOURCE_REV="$source_rev"
export AGENTFS_SOURCE_TREE_SHA256="$source_tree_sha256"
echo "Build ID: $AGENTFS_BUILD_ID"
echo "Source revision: $AGENTFS_SOURCE_REV"
echo "Source tree SHA-256: $AGENTFS_SOURCE_TREE_SHA256"

run_step() {
  local name=$1
  shift
  echo "==> $name"
  "$@" 2>&1 | tee "$log_root/$name.log"
}

run_step fmt "$FORGE" fmt -- --check
run_step clippy "$FORGE" clippy --all-targets -- -D warnings
run_step backup-alias-regression "$FORGE" test --test core backup_rejects_symlink_aliases_of_source_volume
run_step version-provenance-regression "$FORGE" test --bin afs version_reports_build_and_source_provenance
# The SSH fault tests open many loopback sessions in parallel. Give them an
# isolated ephemeral sshd rather than competing with the shared host sshd,
# and keep separate harness cases from perturbing one another.
run_step test "$repo/scripts/with_test_sshd.sh" "$FORGE" test -- --test-threads=1
run_step release-build "$FORGE" build --release
run_step binary-version ./target/release/afs --version
run_step binary-sha256 sha256sum ./target/release/afs

python3 - "$log_root/agentfs-build-manifest.json" "$repo" "$build_id" "$source_rev" "$source_tree_sha256" <<'PY'
import hashlib
import json
import sys
import tomllib
import subprocess
from datetime import datetime, timezone
from pathlib import Path

output, root_arg, build_id, source_rev, source_tree_sha256 = sys.argv[1:]
root = Path(root_arg)
binary = root / "target/release/afs"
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
}
Path(output).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
PY

# Optional release signing: set AGENTFS_RELEASE_KEY to a maintainer-held
# OpenSSH signing key to sign the manifest, and
# AGENTFS_RELEASE_ALLOWED_SIGNERS + AGENTFS_RELEASE_IDENTITY to verify the
# signature and binary hash as part of the gate.
if [[ -n ${AGENTFS_RELEASE_KEY:-} ]]; then
  run_step sign-manifest "$repo/scripts/sign_release.sh" \
    "$AGENTFS_RELEASE_KEY" "$log_root/agentfs-build-manifest.json"
fi
if [[ -n ${AGENTFS_RELEASE_ALLOWED_SIGNERS:-} || -n ${AGENTFS_RELEASE_IDENTITY:-} ]]; then
  : "${AGENTFS_RELEASE_ALLOWED_SIGNERS:?AGENTFS_RELEASE_IDENTITY set without allowed signers}"
  : "${AGENTFS_RELEASE_IDENTITY:?AGENTFS_RELEASE_ALLOWED_SIGNERS set without identity}"
  run_step verify-manifest "$repo/scripts/verify_release.sh" \
    "$log_root/agentfs-build-manifest.json" \
    --allowed-signers "$AGENTFS_RELEASE_ALLOWED_SIGNERS" \
    --identity "$AGENTFS_RELEASE_IDENTITY" \
    --binary "$repo/target/release/afs"
fi

# Optional GitHub Releases distribution: set AGENTFS_RELEASE_PUBLISH=github
# to push the gated binary + manifest (+ signature + allowed_signers when
# present) to a release named after AGENTFS_RELEASE_TAG (default: build_id).
# Needs gh authenticated with repo scope on the gate host.
if [[ ${AGENTFS_RELEASE_PUBLISH:-} == github ]]; then
  release_tag=${AGENTFS_RELEASE_TAG:-$build_id}
  run_step publish-release "$repo/scripts/publish_release.sh" \
    "$log_root/agentfs-build-manifest.json" \
    "$repo/target/release/afs" \
    "$release_tag" \
    "${AGENTFS_RELEASE_REPO:-NolanCotter/agentfs}"
fi

echo "Release gate passed. Build manifest: $log_root/agentfs-build-manifest.json"
