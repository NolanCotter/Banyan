#!/usr/bin/env bash
# Sign a release manifest with an OpenSSH signing key, optionally binding
# it to a specific bundle tarball.
#
# Produces MANIFEST.sig (an OpenSSH detached signature in the
# `agentfs-release` namespace) next to the manifest. The manifest already
# binds the release binary, the complete bundle contents (per-file
# SHA-256s), the bundle tarball SHA-256, source tree, lockfile, build ID,
# and toolchain hashes, so signing it attests the whole artifact set.
#
# Key handling: generate a dedicated ed25519 key once
#   ssh-keygen -t ed25519 -f agentfs-release-key -C agentfs-release
# keep the private key offline, and distribute `agentfs-release-key.pub`
# inside an allowed_signers file alongside released artifacts.
#
# usage: sign_release.sh KEY MANIFEST [--bundle BUNDLE.tar.gz] [--force-unsigned-local]
#
# Signing is fail-closed:
#   * a manifest declaring mode=unsigned-local is refused (pass
#     --force-unsigned-local only for a deliberate local test signature);
#   * with --bundle, the bundle tarball's SHA-256 must equal the
#     manifest's artifact.sha256 before anything is signed.
set -euo pipefail

key=
manifest=
bundle=
force_unsigned=0
usage() { echo "usage: sign_release.sh KEY MANIFEST [--bundle BUNDLE.tar.gz] [--force-unsigned-local]" >&2; }
while [[ $# -gt 0 ]]; do
  case $1 in
    --bundle) [[ $# -ge 2 && -n $2 ]] || { echo "error: --bundle requires a value" >&2; usage; exit 2; }
              bundle=$2; shift 2 ;;
    --force-unsigned-local) force_unsigned=1; shift ;;
    -*) echo "unknown option: $1" >&2; usage; exit 2 ;;
    *) if [[ -z $key ]]; then key=$1;
       elif [[ -z $manifest ]]; then manifest=$1;
       else echo "error: unexpected argument: $1" >&2; usage; exit 2; fi
       shift ;;
  esac
done
[[ -n $key && -n $manifest ]] || { usage; exit 2; }
command -v ssh-keygen >/dev/null || { echo "error: ssh-keygen not found on PATH" >&2; exit 2; }
[[ -f $key && -f $key.pub && -f $manifest && -s $manifest ]] || {
  echo "error: missing signing key, key.pub, or empty manifest" >&2; exit 2; }
[[ -z $bundle || -f $bundle ]] || { echo "error: missing bundle: $bundle" >&2; exit 2; }

python3 - "$manifest" "$bundle" "$force_unsigned" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

manifest_path, bundle_path, force_unsigned = sys.argv[1:4]
try:
    manifest = json.loads(Path(manifest_path).read_text())
except (OSError, json.JSONDecodeError) as exc:
    print(f"error: cannot parse manifest {manifest_path}: {exc}", file=sys.stderr)
    sys.exit(2)

mode = manifest.get("mode")
if mode == "unsigned-local" and force_unsigned != "1":
    print("error: refusing to sign a mode=unsigned-local manifest. "
          "Regenerate the bundle/manifest in signed-release mode "
          "(release_gate.sh with AGENTFS_RELEASE_MODE=signed-release), or "
          "pass --force-unsigned-local for a deliberate local test signature.",
          file=sys.stderr)
    sys.exit(2)
if mode not in (None, "unsigned-local", "signed-release"):
    print(f"error: unknown manifest mode {mode!r}", file=sys.stderr)
    sys.exit(2)

if bundle_path:
    artifact = manifest.get("artifact") if isinstance(manifest.get("artifact"), dict) else {}
    expected = artifact.get("sha256")
    if not expected:
        print("error: --bundle given but the manifest has no artifact.sha256 "
              "to bind the bundle tarball to (regenerate with release_gate.sh)",
              file=sys.stderr)
        sys.exit(2)
    digest = hashlib.sha256()
    with open(bundle_path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    actual = digest.hexdigest()
    if actual != expected:
        print(f"error: bundle sha256 mismatch actual={actual} manifest={expected}; "
              "refusing to sign", file=sys.stderr)
        sys.exit(2)
    print(f"bundle: sha256 matches manifest artifact ({artifact.get('name', bundle_path)})")
PY

# Namespace pins signatures to AgentFS releases; a signature minted for any
# other purpose cannot be replayed here.
ssh-keygen -Y sign -f "$key" -n agentfs-release -O hashalg=sha512 "$manifest"

fingerprint=$(ssh-keygen -lf "$key.pub" | awk '{print $2}')
printf 'signed %s (key fingerprint %s) -> %s.sig\n' \
  "$manifest" "$fingerprint" "$manifest"
