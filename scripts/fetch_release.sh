#!/usr/bin/env bash
# Fetch + verify an AgentFS/Forkweave release from GitHub Releases.
# usage: fetch_release.sh TAG [REPO] [DESTDIR]
#
# Current releases: downloads the complete signed bundle tarball, manifest,
# signature, and allowed_signers published by publish_release.sh, then runs
# verify_release.sh --bundle on the shipped bytes. The bundle tarball is the
# primary artifact; the engine binary alone cannot run Forkweave.
#
# Compatibility: releases without a bundle asset fall back to the deprecated
# engine-only <tag>-afs flow so older releases remain fetchable.
# Requires: gh authenticated (public repo read access), ssh-keygen, python3.
set -euo pipefail

usage() { echo "usage: fetch_release.sh TAG [REPO] [DESTDIR]" >&2; }
[[ $# -ge 1 && $# -le 3 ]] || { usage; exit 2; }

tag=$1
repo=${2:-NolanCotter/agentfs}
dest=${3:-$(mktemp -d "/tmp/agentfs-release-${tag}-XXXX")}
self=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
identity=${AGENTFS_RELEASE_IDENTITY:-agentfs-release}
mkdir -p "$dest"

command -v gh >/dev/null || { echo "error: gh not found on PATH" >&2; exit 2; }

assets=$(gh release view "$tag" --repo "$repo" --json assets --jq '.assets[].name')
bundle_asset="$tag-forkweave-linux.tar.gz"
bundle_mode=0
if grep -qxF "$bundle_asset" <<<"$assets"; then
  bundle_mode=1
fi

for asset in "$tag-build-manifest.json" "$tag-build-manifest.json.sig" "$tag-allowed_signers"; do
  gh release download "$tag" --repo "$repo" --dir "$dest" --clobber -p "$asset"
done

mv "$dest/$tag-build-manifest.json" "$dest/manifest.json"
mv "$dest/$tag-build-manifest.json.sig" "$dest/manifest.json.sig"
mv "$dest/$tag-allowed_signers" "$dest/allowed_signers"

if (( bundle_mode )); then
  gh release download "$tag" --repo "$repo" --dir "$dest" --clobber -p "$bundle_asset"
  "$self/verify_release.sh" "$dest/manifest.json" \
    --allowed-signers "$dest/allowed_signers" \
    --identity "$identity" \
    --bundle "$dest/$bundle_asset"
  echo "signed bundle release artifacts verified in $dest"
  echo "bundle: $dest/$bundle_asset"
else
  echo "warning: no complete bundle asset found; falling back to the deprecated engine-only release flow" >&2
  gh release download "$tag" --repo "$repo" --dir "$dest" --clobber -p "$tag-afs"
  mv "$dest/$tag-afs" "$dest/afs"
  "$self/verify_release.sh" "$dest/manifest.json" \
    --allowed-signers "$dest/allowed_signers" \
    --identity "$identity" \
    --binary "$dest/afs"
  echo "legacy engine-only release artifacts verified in $dest"
fi
