#!/usr/bin/env bash
# Tamper-detection smoke for the release signing path. Uses a throwaway key:
# proves sign→verify works, and that manifest edits, wrong keys, and wrong
# identities all fail closed. The real release key is operator-held; this
# drill exercises the machinery only.
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-signing-smoke.XXXXXX")
trap 'rm -rf -- "$work"' EXIT

ssh-keygen -q -t ed25519 -N '' -f "$work/release-key" -C banyan-release-test
ssh-keygen -q -t ed25519 -N '' -f "$work/other-key" -C other
cat >"$work/allowed_signers" <<EOF
releases@banyan $(cat "$work/release-key.pub")
EOF

# Minimal stand-in manifest + artifact.
manifest="$work/banyan-build-manifest.json"
printf '{"binary_sha256":"%s","build_id":"smoke","source_revision":"test","source_tree_sha256":"deadbeef"}\n' \
  "$(printf 'fake-binary' | sha256sum | cut -d' ' -f1)" >"$manifest"
printf 'fake-binary' >"$work/banyan"

expect_fail() {
  if "$@" >/dev/null 2>&1; then
    echo "expected failure but succeeded: $*" >&2
    exit 1
  fi
}

"$here/sign_release.sh" "$work/release-key" "$manifest" >/dev/null
"$here/verify_release.sh" "$manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --binary "$work/banyan" >/dev/null
echo "PASS sign+verify round-trip"
cp "$manifest" "$work/manifest.pristine.json"

# Tamper: flip a byte inside the signed manifest.
printf ' ' >>"$manifest"
expect_fail "$here/verify_release.sh" "$manifest" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan
echo "PASS manifest tamper rejected"

# Wrong identity: pristine manifest, signature valid, principal not listed.
expect_fail "$here/verify_release.sh" "$work/manifest.pristine.json" \
  --allowed-signers "$work/allowed_signers" --identity intruder@banyan
echo "PASS wrong identity rejected"

# Wrong key signs: pristine manifest content re-signed by an untrusted key.
cp "$work/manifest.pristine.json" "$work/manifest2.json"
ssh-keygen -Y sign -f "$work/other-key" -n banyan-release "$work/manifest2.json" >/dev/null
expect_fail "$here/verify_release.sh" "$work/manifest2.json" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan
echo "PASS untrusted key rejected"

# Binary tamper: manifest re-signed, but the binary no longer hashes to it.
printf 'tampered-binary' >"$work/banyan"
"$here/sign_release.sh" "$work/release-key" "$work/manifest2.json" >/dev/null
expect_fail "$here/verify_release.sh" "$work/manifest2.json" \
  --allowed-signers "$work/allowed_signers" --identity releases@banyan \
  --binary "$work/banyan"
echo "PASS binary tamper rejected"

echo "signing smoke: all checks passed"
