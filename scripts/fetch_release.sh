#!/usr/bin/env bash
# Fetch + verify an AgentFS release from GitHub Releases.
# usage: fetch_release.sh TAG [REPO] [DESTDIR]
# Downloads the manifest, signature, allowed_signers and binary published
# by publish_release.sh, then runs verify_release.sh on the shipped bytes.
# Requires: gh authenticated (public repo read access), ssh-keygen.
set -euo pipefail

tag=$1
repo=${2:-NolanCotter/agentfs}
dest=${3:-$(mktemp -d "/tmp/agentfs-release-${tag}-XXXX")}
self=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
mkdir -p "$dest"

for asset in "$tag-build-manifest.json" "$tag-build-manifest.json.sig" "$tag-allowed_signers" "$tag-afs"; do
  gh release download "$tag" --repo "$repo" --dir "$dest" --clobber -p "$asset"
done

mv "$dest/$tag-build-manifest.json" "$dest/manifest.json"
mv "$dest/$tag-build-manifest.json.sig" "$dest/manifest.json.sig"
mv "$dest/$tag-allowed_signers" "$dest/allowed_signers"
mv "$dest/$tag-afs" "$dest/afs"

"$self/verify_release.sh" "$dest/manifest.json" \
  --allowed-signers "$dest/allowed_signers" \
  --identity agentfs-release \
  --binary "$dest/afs"

echo "release artifacts verified in $dest"
