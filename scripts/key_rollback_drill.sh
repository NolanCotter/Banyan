#!/usr/bin/env bash
# Clean-environment key and rollback drill.
#
# Simulates an operator box: every banyan invocation runs under `env -i` with a
# minimal PATH, a scratch HOME, and no inherited Banyan state. Asserts the
# loud-failure contract for missing/wrong/rotated keys in both custody modes
# and the documented rollback sequence (pre-upgrade backup restored to a new
# path and opened with the retained old binary).
#
# usage: key_rollback_drill.sh NEW_AFS OLD_AFS
#   NEW_AFS  current-tree banyan release binary
#   OLD_AFS  retained previous-release banyan binary (e.g. built from
#            tag banyan-v0.1.138 per OPERATIONS.md step 1)
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: key_rollback_drill.sh NEW_AFS OLD_AFS" >&2
  exit 2
fi
NEW_AFS=$(realpath "$1")
OLD_AFS=$(realpath "$2")
for bin in "$NEW_AFS" "$OLD_AFS"; do
  [[ -x $bin ]] || { echo "banyan executable not found: $bin" >&2; exit 2; }
done

work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-key-rollback.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/home" "$work/tmp"

# Every banyan call runs in a scrubbed environment: no inherited HOME contents,
# no Banyan variables, minimal PATH.
afs_new() { env -i PATH=/usr/local/bin:/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" "$NEW_AFS" "$@"; }
afs_old() { env -i PATH=/usr/local/bin:/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" "$OLD_AFS" "$@"; }

pass=0
ok() { pass=$((pass + 1)); printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }

# expect_fail <stderr-regex> <cmd...>: command must exit non-zero AND match.
expect_fail() {
  local needle=$1; shift
  local err
  err=$(mktemp "$work/tmp/err.XXXXXX")
  if "$@" >"$work/tmp/out" 2>"$err"; then
    fail "expected failure but succeeded: $*"
  fi
  if ! grep -qiE "$needle" "$err"; then
    fail "failure output missing /$needle/ -- got: $(head -5 "$err")"
  fi
}

echo "=== phase A: internal-key custody ==="
mkdir -p "$work/internal"
volA="$work/internal/vol"
printf 'internal-key drill fixture v1\n' >"$work/internal/in1"
printf 'internal-key drill fixture v2\n' >"$work/internal/in2"

afs_new init "$volA" >/dev/null
afs_new put "$volA" fixture.txt --file "$work/internal/in1" >/dev/null
afs_new doctor "$volA" >/dev/null
afs_new verify "$volA" >/dev/null
cp -- "$volA/capability.key" "$work/internal/key.saved"
ok "internal: init/put/doctor/verify baseline"

# Missing key: writable open must fail loud, never silently re-mint.
rm -- "$volA/capability.key"
expect_fail "restore the key" afs_new put "$volA" must-fail.txt --file "$work/internal/in2"
ok "internal: missing capability.key rejects writable open"
# Read paths must also surface the loss, not return clean data.
if afs_new verify "$volA" >/dev/null 2>&1 && afs_new doctor "$volA" >/dev/null 2>&1; then
  fail "missing internal key: doctor+verify both passed"
fi
ok "internal: missing key does not pass doctor+verify"

# Corrupt key: same contract.
printf 'not-a-capability-key' >"$volA/capability.key"
expect_fail "corrupt|invalid|restore" afs_new put "$volA" must-fail.txt --file "$work/internal/in2"
ok "internal: corrupt capability.key rejects writable open"
# A key file restored with permissive modes is itself unhealthy: doctor flags
# capability.key readable by group/other. Restore with the required 0600.
cp -- "$work/internal/key.saved" "$volA/capability.key"
chmod 664 "$volA/capability.key"
expect_fail "unhealthy" afs_new doctor "$volA"
ok "internal: world/group-readable capability.key reports unhealthy"
chmod 600 "$volA/capability.key"
afs_new doctor "$volA" >/dev/null
afs_new verify "$volA" >/dev/null
ok "internal: restored key (0600) recovers full health"

# Internal rotation: key material changes, data survives.
afs_new rotate-key "$volA" >/dev/null
cmp -s "$work/internal/key.saved" "$volA/capability.key" &&
  fail "internal rotate-key did not change capability.key"
afs_new doctor "$volA" >/dev/null
afs_new verify "$volA" >/dev/null
afs_new get "$volA" fixture.txt >"$work/internal/out" 
cmp -- "$work/internal/in1" "$work/internal/out"
ok "internal: rotate-key preserves data under fresh material"

echo "=== phase B: external-key custody ==="
mkdir -p "$work/external"
volB="$work/external/vol"
keyB="$work/external/operator.key"
printf 'external-key drill fixture v1\n' >"$work/external/in1"

afs_new --key-file "$keyB" init "$volB" >/dev/null
[[ -f $keyB ]] || fail "init did not generate the external key file"
[[ -f $volB/key.meta ]] || fail "external volume missing key.meta binding"
[[ ! -e $volB/capability.key ]] || fail "external volume must not contain capability.key"
afs_new --key-file "$keyB" put "$volB" fixture.txt --file "$work/external/in1" >/dev/null
afs_new --key-file "$keyB" verify "$volB" >/dev/null
cp -- "$keyB" "$work/external/key.pre-rotate"
ok "external: init/put/verify baseline"

# Missing key flag: binding must reject opens without the operator file.
expect_fail "bound to an external key" afs_new doctor "$volB"
ok "external: opening without --key-file fails loud"

# Wrong key: a different well-formed key file is rejected by the binding.
keyB_wrong="$work/external/wrong.key"
afs_new --key-file "$keyB_wrong" init "$work/external/other" >/dev/null
expect_fail "does not match" afs_new --key-file "$keyB_wrong" doctor "$volB"
expect_fail "does not match" afs_new --key-file "$keyB_wrong" verify "$volB"
ok "external: wrong key file fails loud on doctor and verify"

# External rotation: canonical file is re-keyed, old material is retired.
afs_new --key-file "$keyB" rotate-key "$volB" >/dev/null
cmp -s "$work/external/key.pre-rotate" "$keyB" &&
  fail "external rotate-key did not change the operator key file"
[[ ! -e $keyB.next && ! -e $keyB.prev ]] ||
  fail "external rotate-key left .next/.prev sidecars behind"
afs_new --key-file "$keyB" doctor "$volB" >/dev/null
afs_new --key-file "$keyB" verify "$volB" >/dev/null
afs_new --key-file "$keyB" get "$volB" fixture.txt >"$work/external/out"
cmp -- "$work/external/in1" "$work/external/out"
ok "external: rotate-key preserves data under fresh material"
expect_fail "does not match" afs_new --key-file "$work/external/key.pre-rotate" doctor "$volB"
ok "external: retired pre-rotation key fails loud"

# Custody migration: external -> internal keeps material and reads.
afs_new --key-file "$keyB" migrate-key "$volB" --in-volume >/dev/null
[[ -f $volB/capability.key ]] || fail "migrate-key --in-volume did not write capability.key"
[[ ! -e $volB/key.meta ]] || fail "internal custody must not retain key.meta"
afs_new doctor "$volB" >/dev/null
afs_new get "$volB" fixture.txt >"$work/external/out2"
cmp -- "$work/external/in1" "$work/external/out2"
ok "external: migrate-key --in-volume preserves material and data"
expect_fail "not bound to an external key" afs_new --key-file "$keyB" doctor "$volB"
ok "external: migrated volume rejects the stale --key-file"

echo "=== phase C: rollback per OPERATIONS.md ==="
mkdir -p "$work/rollback"
volC="$work/rollback/vol"
printf 'pre-upgrade fixture v1\n' >"$work/rollback/in1"
printf 'post-upgrade fixture v2\n' >"$work/rollback/in2"

# Old binary creates the volume and takes the pre-upgrade backup.
afs_old init "$volC" >/dev/null
afs_old put "$volC" fixture.txt --file "$work/rollback/in1" >/dev/null
afs_old doctor "$volC" >/dev/null
afs_old verify "$volC" >/dev/null
afs_old backup "$volC" "$work/rollback/pre-upgrade-backup" >/dev/null
ok "rollback: old binary created volume + verified pre-upgrade backup"

# Upgrade: the new binary reads the v1 volume (v1-read promise) and writes.
afs_new doctor "$volC" >/dev/null
afs_new verify "$volC" >/dev/null
afs_new put "$volC" post-upgrade.txt --file "$work/rollback/in2" >/dev/null
afs_new checkpoint "$volC" >/dev/null
[[ -f $volC/journal/journal.anchor ]] ||
  fail "new-binary rotation did not leave journal.anchor"
ok "rollback: new binary read and wrote the v1 volume (anchor adopted+rotated)"

# Evidence beyond the promise: the old binary still reads the volume the new
# binary modified (journal.anchor must be invisible to v1 readers).
if afs_old doctor "$volC" >"$work/rollback/old-on-new.json" 2>&1 \
   && afs_old get "$volC" fixture.txt >"$work/rollback/old-on-new.out" 2>/dev/null \
   && cmp -s "$work/rollback/in1" "$work/rollback/old-on-new.out"; then
  ok "rollback: old binary still reads new-modified volume (anchor invisible)"
else
  printf 'NOTE old binary could not read new-modified volume (outside promise): %s\n' \
    "$(head -3 "$work/rollback/old-on-new.json")"
fi

# Rollback: restore the pre-upgrade backup to a NEW path, open with OLD binary.
cp -a -- "$work/rollback/pre-upgrade-backup" "$work/rollback/restored"
sync -f "$work/rollback" 2>/dev/null || sync
afs_old doctor "$work/rollback/restored" >/dev/null
afs_old verify "$work/rollback/restored" >/dev/null
afs_old get "$work/rollback/restored" fixture.txt >"$work/rollback/out"
cmp -- "$work/rollback/in1" "$work/rollback/out"
ok "rollback: restored backup opens under the old binary with data intact"

# The restored copy remains a valid v1 volume for the new binary too.
afs_new doctor "$work/rollback/restored" >/dev/null
afs_new put "$work/rollback/restored" post-rollback.txt --file "$work/rollback/in2" >/dev/null
ok "rollback: restored volume stays v1-writable under the new binary"

printf '\n%d checks passed\n' "$pass"
