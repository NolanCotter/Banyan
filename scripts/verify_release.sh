#!/usr/bin/env bash
# Verify a signed AgentFS release manifest and the binary it attests.
#
# usage: verify_release.sh MANIFEST --allowed-signers FILE --identity PRINCIPAL [--binary PATH]
#
# --allowed-signers FILE   OpenSSH allowed_signers file (see `man ssh-keygen`)
# --identity PRINCIPAL     expected signer principal in that file
# --binary PATH            optional: re-hash and compare against
#                          `binary_sha256` in the manifest (tamper check)
set -euo pipefail

manifest=
signers=
identity=
binary=
while [[ $# -gt 0 ]]; do
  case $1 in
    --allowed-signers) signers=$2; shift 2 ;;
    --identity) identity=$2; shift 2 ;;
    --binary) binary=$2; shift 2 ;;
    -*) echo "unknown option: $1" >&2; exit 2 ;;
    *) manifest=$1; shift ;;
  esac
done
[[ -n $manifest && -n $signers && -n $identity ]] || {
  echo "usage: verify_release.sh MANIFEST --allowed-signers FILE --identity PRINCIPAL [--binary PATH]" >&2
  exit 2
}
[[ -f $manifest && -f $manifest.sig && -f $signers ]] || {
  echo "missing manifest, manifest.sig, or allowed-signers file" >&2
  exit 2
}

ssh-keygen -Y verify -f "$signers" -I "$identity" -n agentfs-release \
  -s "$manifest.sig" <"$manifest" >/dev/null
echo "signature: VALID ($identity)"

python3 - "$manifest" "$binary" <<'PY'
import hashlib, json, sys
manifest_path, binary_path = sys.argv[1], sys.argv[2]
manifest = json.loads(open(manifest_path).read())
print(f"manifest: build_id={manifest['build_id']} source_revision={manifest['source_revision']}")
print(f"manifest: source_tree_sha256={manifest['source_tree_sha256']}")
print(f"manifest: binary_sha256={manifest['binary_sha256']}")
if binary_path:
    actual = hashlib.sha256(open(binary_path, 'rb').read()).hexdigest()
    if actual != manifest['binary_sha256']:
        print(f"binary: MISMATCH actual={actual}", file=sys.stderr)
        sys.exit(1)
    print("binary: sha256 matches manifest")
PY
