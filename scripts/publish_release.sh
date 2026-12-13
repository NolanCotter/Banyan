#!/usr/bin/env bash
# Publish a gated AgentFS release to GitHub Releases.
# Usage: publish_release.sh <manifest.json> <binary> <tag> [repo]
# Requires: gh (authenticated, repo scope). Creates the release/tag if
# absent; uploads are --clobber so re-runs are idempotent.
set -euo pipefail

manifest=$1
binary=$2
tag=$3
repo=${4:-NolanCotter/agentfs}

[[ -f "$manifest" ]] || { echo "manifest missing: $manifest" >&2; exit 2; }
[[ -x "$binary" ]] || { echo "binary missing: $binary" >&2; exit 2; }

# Notes = the manifest itself (provenance inline for anyone reading the release).
if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  gh release create "$tag" --repo "$repo" --title "$tag" --notes-file "$manifest"
else
  gh release edit "$tag" --repo "$repo" --notes-file "$manifest"
fi

artifacts=("$binary#$tag-afs" "$manifest#${tag}-build-manifest.json")
[[ -f "$manifest.sig" ]] && artifacts+=("$manifest.sig#${tag}-build-manifest.json.sig")
# Ship the allowed_signers set when one was used for gate verification.
[[ -n ${AGENTFS_RELEASE_ALLOWED_SIGNERS:-} && -f $AGENTFS_RELEASE_ALLOWED_SIGNERS ]] \
  && artifacts+=("$AGENTFS_RELEASE_ALLOWED_SIGNERS#${tag}-allowed_signers")

# Asset names come from filenames (gh has no --name flag on all versions):
# stage links under a temp dir, then upload by staged name.
stage=$(mktemp -d "/tmp/agentfs-publish-${tag}-XXXX")
trap 'rm -rf "$stage"' EXIT
for spec in "${artifacts[@]}"; do
  src=${spec%%#*}
  name=${spec##*#}
  ln -sf "$src" "$stage/$name"
  gh release upload "$tag" "$stage/$name" --repo "$repo" --clobber
  echo "uploaded: $name"
done

echo "published: https://github.com/$repo/releases/tag/$tag"
