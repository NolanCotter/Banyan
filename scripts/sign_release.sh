#!/usr/bin/env bash
# Sign a release manifest with an OpenSSH signing key.
#
# Produces MANIFEST.sig (an OpenSSH detached signature in the
# `agentfs-release` namespace) next to the manifest. The manifest already
# binds the release binary, source tree, lockfile, build ID, and toolchain
# hashes, so signing it attests the whole artifact set.
#
# Key handling: generate a dedicated ed25519 key once
#   ssh-keygen -t ed25519 -f agentfs-release-key -C agentfs-release
# keep the private key offline, and distribute `agentfs-release-key.pub`
# inside an allowed_signers file alongside released artifacts.
#
# usage: sign_release.sh KEY MANIFEST
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: sign_release.sh KEY MANIFEST" >&2
  exit 2
fi
key=$1
manifest=$2
[[ -f $key && -f $manifest ]] || { echo "missing key or manifest" >&2; exit 2; }

# Namespace pins signatures to AgentFS releases; a signature minted for any
# other purpose cannot be replayed here.
ssh-keygen -Y sign -f "$key" -n agentfs-release -O hashalg=sha512 "$manifest"

fingerprint=$(ssh-keygen -lf "$key.pub" | awk '{print $2}')
printf 'signed %s (key fingerprint %s) -> %s.sig\n' \
  "$manifest" "$fingerprint" "$manifest"
