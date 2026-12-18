#!/usr/bin/env bash
# Publish a gated, signed Banyan bundle to GitHub Releases.
#
# Primary usage:
#   publish_release.sh <manifest.json> <bundle.tar.gz> <tag> [repo]
#   Requires: gh (authenticated, repo scope), ssh-keygen, python3, and the
#   signed-release environment BANYAN_RELEASE_ALLOWED_SIGNERS (file) and
#   BANYAN_RELEASE_IDENTITY. The manifest signature must exist, the
#   manifest must declare signed-release mode, and the bundle (tarball
#   SHA-256 plus every entry) must verify against the signed manifest via
#   verify_release.sh BEFORE anything is uploaded. Any failure aborts the
#   publish; there is no unsigned path.
#
# Uploaded assets: the complete bundle tarball (`<tag>-<bundle-name>`), the
# signed manifest and its signature, the allowed_signers file, and a
# deprecated compatibility asset `<tag>-banyan` containing the verified
# `banyan-engine` payload so the legacy fetch_release.sh flow keeps working.
# The bundle tarball is the primary, complete artifact: the engine binary alone
# cannot run Banyan.
#
# Legacy usage (deprecated, refused by default):
#   publish_release.sh <manifest.json> <binary> <tag> [repo]
#   Engine-only publishing is refused unless the operator explicitly sets
#   BANYAN_ALLOW_ENGINE_ONLY_RELEASE=1 (and the manifest is still signed
#   and verified). Prefer publishing the bundle.
#
# Creates the release/tag if absent; uploads are --clobber so re-runs are
# idempotent.
set -euo pipefail

usage() {
  echo "usage: publish_release.sh <manifest.json> <bundle.tar.gz> <tag> [repo]" >&2
  echo "  signed-release env required: BANYAN_RELEASE_ALLOWED_SIGNERS, BANYAN_RELEASE_IDENTITY" >&2
}
[[ $# -ge 3 && $# -le 4 ]] || { usage; exit 2; }

manifest=$1
artifact_arg=$2
tag=$3
repo=${4:-NolanCotter/banyan}

[[ -f "$manifest" ]] || { echo "error: manifest missing: $manifest" >&2; exit 2; }
[[ -f "$artifact_arg" ]] || { echo "error: artifact missing: $artifact_arg" >&2; exit 2; }

command -v gh >/dev/null || { echo "error: gh not found on PATH (required to publish)" >&2; exit 2; }
command -v python3 >/dev/null || { echo "error: python3 not found on PATH" >&2; exit 2; }

bundle_mode=0
case $artifact_arg in
  *.tar.gz|*.tgz) bundle_mode=1 ;;
  *)
    if python3 -c 'import tarfile,sys; sys.exit(0 if tarfile.is_tarfile(sys.argv[1]) else 1)' \
         "$artifact_arg" 2>/dev/null; then
      bundle_mode=1
    fi
    ;;
esac

# Publishing is always signed-release. Fail closed before touching gh,
# whatever the mode of the artifact being offered.
[[ -f "$manifest.sig" ]] || {
  echo "error: refusing to publish: manifest signature missing ($manifest.sig)." >&2
  echo "       Sign the manifest in signed-release mode (sign_release.sh / release_gate.sh) first." >&2
  exit 2
}
[[ -n ${BANYAN_RELEASE_ALLOWED_SIGNERS:-} && -f $BANYAN_RELEASE_ALLOWED_SIGNERS ]] || {
  echo "error: refusing to publish: BANYAN_RELEASE_ALLOWED_SIGNERS must name an existing file." >&2
  exit 2
}
[[ -n ${BANYAN_RELEASE_IDENTITY:-} ]] || {
  echo "error: refusing to publish: BANYAN_RELEASE_IDENTITY is not set." >&2
  exit 2
}

self=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)

stage=$(mktemp -d "/tmp/banyan-publish-${tag}-XXXX")
trap 'rm -rf "$stage"' EXIT

if (( bundle_mode )); then
  echo "publish mode: signed bundle ($artifact_arg)"
  "$self/verify_release.sh" "$manifest" \
    --allowed-signers "$BANYAN_RELEASE_ALLOWED_SIGNERS" \
    --identity "$BANYAN_RELEASE_IDENTITY" \
    --bundle "$artifact_arg"
else
  [[ ${BANYAN_ALLOW_ENGINE_ONLY_RELEASE:-} == 1 ]] || {
    echo "error: refusing to publish an engine-only binary: the Banyan CLI/daemon/MCP" >&2
    echo "       bundle cannot be rebuilt from a lone 'banyan' binary. Publish the complete" >&2
    echo "       signed bundle tarball instead (package-banyan --mode signed-release" >&2
    echo "       via release_gate.sh). Set BANYAN_ALLOW_ENGINE_ONLY_RELEASE=1 only for a" >&2
    echo "       deliberate legacy engine-only release." >&2
    exit 2
  }
  echo "WARNING: publishing a legacy engine-only artifact (BANYAN_ALLOW_ENGINE_ONLY_RELEASE=1)" >&2
  [[ -x $artifact_arg ]] || { echo "error: binary missing or not executable: $artifact_arg" >&2; exit 2; }
  "$self/verify_release.sh" "$manifest" \
    --allowed-signers "$BANYAN_RELEASE_ALLOWED_SIGNERS" \
    --identity "$BANYAN_RELEASE_IDENTITY" \
    --binary "$artifact_arg"
fi

# Freeze the exact verified bytes before any gh mutation/upload. The first
# verification above rejects obviously bad input cheaply; copying and then
# verifying the staged copies closes the same-host replacement window. The
# upload below uses only these staged copies, never the original paths.
artifact_file="$stage/.verified-artifact"
manifest_file="$stage/.verified-manifest.json"
signers_file="$stage/.verified-allowed_signers"
cp -- "$artifact_arg" "$artifact_file"
cp -- "$manifest" "$manifest_file"
cp -- "$manifest.sig" "$manifest_file.sig"
cp -- "$BANYAN_RELEASE_ALLOWED_SIGNERS" "$signers_file"
if (( bundle_mode )); then
  "$self/verify_release.sh" "$manifest_file"     --allowed-signers "$signers_file"     --identity "$BANYAN_RELEASE_IDENTITY"     --bundle "$artifact_file" >/dev/null
else
  "$self/verify_release.sh" "$manifest_file"     --allowed-signers "$signers_file"     --identity "$BANYAN_RELEASE_IDENTITY"     --binary "$artifact_file" >/dev/null
fi

# A changelog heading supplies the title and its section supplies the notes.
# Keep the signed manifest as a downloadable asset.
version=${tag#banyan-}
entry=$(awk -v version="$version" '
  /^## / { if (found) exit; found = ($2 == version) }
  found { print }
' "$self/../CHANGELOG.md")
title="Banyan $version"
notes=()
if [[ -n "$entry" ]]; then
  title="Banyan $(head -n 1 <<<"$entry" | cut -c4-)"
  notes=(--notes "$(tail -n +3 <<<"$entry")")
fi
if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  if (( ${#notes[@]} == 0 )); then
    if (( bundle_mode )); then
      bundle_name=$(basename -- "$artifact_arg")
      notes=(--notes "Download the signed Banyan bundle (\`$tag-$bundle_name\`) and the build manifest below. The bundle contains the engine, daemon, CLI, MCP and remote helpers; verify it with verify_release.sh --bundle before installing. The $tag-banyan asset is a deprecated compatibility copy extracted from the bundle.")
    else
      notes=(--notes "Download the Banyan binary and build manifest from the assets below.")
    fi
  fi
  gh release create "$tag" --repo "$repo" --title "$title" "${notes[@]}"
elif (( ${#notes[@]} )); then
  gh release edit "$tag" --repo "$repo" --title "$title" "${notes[@]}"
fi

allowed_signers_name="${tag}-allowed_signers"
if (( bundle_mode )); then
  # Compatibility asset for the legacy fetch_release.sh flow: the `banyan`
  # binary extracted from the bundle verified above (never a separately
  # supplied binary that could diverge from the signed bundle contents).
  python3 - "$artifact_file" "$manifest_file" "$stage/.compat-banyan" <<'PY'
import hashlib
import json
import sys
import tarfile

src, manifest_path, dst = sys.argv[1:4]
manifest = json.load(open(manifest_path))
expected = None
for entry in manifest.get("bundle", {}).get("contents", []):
    if entry.get("path") == "banyan-engine" and entry.get("type") == "file":
        expected = entry.get("sha256")
        break
if not expected:
    sys.exit("error: signed manifest bundle contents contain no banyan-engine hash")
matches = []
with tarfile.open(src, "r:gz") as archive:
    for member in archive.getmembers():
        name = member.name[2:] if member.name.startswith("./") else member.name
        parts = [p for p in name.split("/") if p not in ("", ".")]
        if len(parts) == 2 and parts[1] == "banyan-engine" and member.isfile():
            payload = archive.extractfile(member).read()
            if hashlib.sha256(payload).hexdigest() == expected:
                matches.append(payload)
if len(matches) != 1:
    sys.exit(f"error: expected exactly one hash-matching banyan member, found {len(matches)}")
with open(dst, "wb") as out:
    out.write(matches[0])
PY
  chmod +x "$stage/.compat-banyan"
  artifacts=(
    "$artifact_file#${tag}-$(basename -- "$artifact_arg")"
    "$stage/.compat-banyan#${tag}-banyan"
    "$manifest_file#${tag}-build-manifest.json"
    "$manifest_file.sig#${tag}-build-manifest.json.sig"
    "$signers_file#$allowed_signers_name"
  )
else
  artifacts=(
    "$artifact_file#${tag}-banyan"
    "$manifest_file#${tag}-build-manifest.json"
    "$manifest_file.sig#${tag}-build-manifest.json.sig"
    "$signers_file#$allowed_signers_name"
  )
fi

# Asset names come from filenames (gh has no --name flag on all versions):
# stage links under a temp dir, then upload by staged name.
for spec in "${artifacts[@]}"; do
  src=${spec%%#*}
  name=${spec##*#}
  cp -- "$src" "$stage/$name"
  gh release upload "$tag" "$stage/$name" --repo "$repo" --clobber
  echo "uploaded: $name"
done

if (( bundle_mode )); then
  echo "primary asset: ${tag}-$(basename -- "$artifact_arg") (complete signed bundle); ${tag}-banyan is a deprecated compatibility asset"
fi
echo "published: https://github.com/$repo/releases/tag/$tag"
