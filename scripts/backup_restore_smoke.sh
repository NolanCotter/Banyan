#!/usr/bin/env bash
# Synthetic internal-key/external-key backup/restore smoke. This proves
# the local backup path on synthetic data only; it is NOT deployment
# restore evidence. For a named deployment backup/target storage, use
# scripts/qualification/restore_drill.py with a spec file.
#
# Optional: BANYAN_SMOKE_EVIDENCE=PATH appends one JSON evidence line
# per mode (internal-key, external-key) to PATH.
set -euo pipefail

BANYAN=${1:-./target/release/banyan}
if [[ ! -x "$BANYAN" ]]; then
  echo "banyan executable not found: $BANYAN" >&2
  exit 2
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-backup-restore.XXXXXX")
trap 'rm -rf -- "$work"' EXIT

exercise() {
  local mode=$1
  local volume="$work/$mode/source"
  local backup="$work/$mode/backup"
  local restored="$work/$mode/restored"
  local staging
  local key="$work/$mode/operator.key"
  local input="$work/$mode/input"
  local output="$work/$mode/output"
  mkdir -p "$work/$mode"
  printf 'synthetic Banyan backup/restore fixture (%s)\n' "$mode" >"$input"

  local -a banyan=("$BANYAN")
  if [[ "$mode" == external-key ]]; then
    banyan+=(--key-file "$key")
  fi

  "${banyan[@]}" init "$volume"
  "${banyan[@]}" put "$volume" fixture.txt --file "$input"
  "${banyan[@]}" doctor "$volume" >/dev/null
  "${banyan[@]}" verify "$volume" >/dev/null
  "${banyan[@]}" backup "$volume" "$backup" >/dev/null
  "${banyan[@]}" doctor "$backup" >/dev/null
  "${banyan[@]}" verify "$backup" >/dev/null

  # Restore into a sibling staging directory; publish only after validation.
  staging=$(mktemp -d "$work/$mode/restored.staging.XXXXXX")
  cp -a -- "$backup"/. "$staging"/
  sync -f "$staging"
  "${banyan[@]}" doctor "$staging" >/dev/null
  "${banyan[@]}" verify "$staging" >/dev/null
  "${banyan[@]}" get "$staging" fixture.txt >"$output"
  cmp -- "$input" "$output"
  mv -T -- "$staging" "$restored"
  sync -f "$work/$mode"
  "${banyan[@]}" doctor "$restored" >/dev/null
  "${banyan[@]}" verify "$restored" >/dev/null

  if [[ "$mode" == external-key ]]; then
    test ! -e "$backup/capability.key"
    test -f "$backup/key.meta"
  fi
  printf '%s backup/restore: PASS\n' "$mode"
  if [[ -n ${BANYAN_SMOKE_EVIDENCE:-} ]]; then
    MODE="$mode" BANYAN_BIN="$BANYAN" python3 - "$BANYAN_SMOKE_EVIDENCE" <<'PY'
import hashlib, json, os, sys
from datetime import datetime, timezone
from pathlib import Path
binary = Path(os.environ["BANYAN_BIN"])
record = {
    "schema_version": 1,
    "kind": "backup-restore-smoke",
    "tool": "scripts/backup_restore_smoke.sh",
    "mode": os.environ["MODE"],
    "result": "pass",
    "evidence_class": "synthetic",
    "note": "synthetic fixture only; not deployment restore evidence",
    "recorded_at": datetime.now(timezone.utc).isoformat(),
    "banyan_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
}
target = Path(sys.argv[1])
target.parent.mkdir(parents=True, exist_ok=True)
with target.open("a") as handle:
    handle.write(json.dumps(record, sort_keys=True) + "\n")
PY
  fi
}

exercise internal-key
exercise external-key
