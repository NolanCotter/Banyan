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

# A changelog heading supplies the title and its section supplies the notes.
# Keep the signed manifest as a downloadable asset.
self=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
version=${tag#agentfs-}
entry=$(awk -v version="$version" '
  /^## / { if (found) exit; found = ($2 == version) }
  found { print }
' "$self/../CHANGELOG.md")
title="AgentFS $version"
notes=()
if [[ -n "$entry" ]]; then
  title="AgentFS $(head -n 1 <<<"$entry" | cut -c4-)"
  notes=(--notes "$(tail -n +3 <<<"$entry")")
fi
if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  if (( ${#notes[@]} == 0 )); then
    notes=(--notes "Download the AgentFS binary and build manifest from the assets below.")
  fi
  gh release create "$tag" --repo "$repo" --title "$title" "${notes[@]}"
elif (( ${#notes[@]} )); then
  gh release edit "$tag" --repo "$repo" --title "$title" "${notes[@]}"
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
