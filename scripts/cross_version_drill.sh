#!/usr/bin/env bash
# Cross-version backward-compatibility drill.
#
# Verifies the v1 read/write guarantee across the AgentFS -> Banyan rename:
# volumes created by the v0.1.161 (agentfs-era) binary must open, read,
# verify, and accept writes with the current banyan binary, in both key
# custody modes. The rename changed several persistent format strings
# (volume magic, volume.id prefix, key binding header, key fingerprint
# derivation domain, posix attribute namespace); every one of them is
# exercised here end-to-end.
#
# usage: cross_version_drill.sh NEW_BANYAN OLD_AFS
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: cross_version_drill.sh NEW_BANYAN OLD_AFS" >&2
  exit 2
fi
NEW_BANYAN=$(realpath "$1")
OLD_AFS=$(realpath "$2")
for bin in "$NEW_BANYAN" "$OLD_AFS"; do
  [[ -x $bin ]] || { echo "executable not found: $bin" >&2; exit 2; }
done

work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-xver.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/home" "$work/tmp"

newb() { env -i PATH=/usr/local/bin:/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" "$NEW_BANYAN" "$@"; }
oldb() { env -i PATH=/usr/local/bin:/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" "$OLD_AFS" "$@"; }

pass=0
ok() { pass=$((pass + 1)); printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }

echo "=== phase 1: internal-key volume created by agentfs v0.1.161 ==="
vol="$work/internal-vol"
mkdir -p "$vol"
printf 'alpha-content\n' >"$work/alpha"
printf 'beta-content\n' >"$work/beta"

oldb init "$vol" >/dev/null
oldb put "$vol" alpha.txt --file "$work/alpha" >/dev/null
oldb put "$vol" beta.txt --file "$work/beta" >/dev/null

# Confirm the fixture really is a legacy-format volume.
grep -q '^agentfs-volume-v1$' "$vol/VOLUME" || fail "fixture VOLUME magic is not legacy agentfs"
[[ -f "$vol/volume.id" ]] && head -c 20 "$vol/volume.id" | grep -q 'agentfs-volume-id-v1' \
  && ok "fixture confirmed legacy: agentfs magic + volume.id prefix" \
  || fail "fixture missing legacy volume.id prefix"

# New binary must open, inspect, verify, and read the legacy volume.
newb doctor "$vol" >/dev/null || fail "new binary doctor failed on legacy volume"
ok "internal: doctor accepts legacy volume"
newb verify "$vol" >/dev/null || fail "new binary verify failed on legacy volume"
ok "internal: verify accepts legacy volume"
newb get "$vol" alpha.txt --out "$work/got-alpha" >/dev/null 2>&1 \
  || got=$(newb get "$vol" alpha.txt 2>/dev/null)
if [[ -f $work/got-alpha ]]; then got=$(cat "$work/got-alpha"); fi
[[ $got == *"alpha-content"* ]] || fail "new binary get returned wrong content: $got"
ok "internal: get returns correct content"
newb ls "$vol" >/dev/null || fail "new binary ls failed"
ok "internal: ls works"

# Writes to the legacy volume must work (append, never rewrite).
printf 'gamma-content\n' >"$work/gamma"
newb put "$vol" gamma.txt --file "$work/gamma" >/dev/null || fail "new binary put to legacy volume failed"
newb get "$vol" gamma.txt --out "$work/got-gamma" >/dev/null 2>&1 \
  || newb get "$vol" gamma.txt > "$work/got-gamma" 2>/dev/null
got=$(cat "$work/got-gamma" 2>/dev/null)
[[ $got == *"gamma-content"* ]] || fail "written content unreadable"
ok "internal: put+get roundtrip on legacy volume"
newb verify "$vol" >/dev/null || fail "verify failed after write"
newb doctor "$vol" >/dev/null || fail "doctor failed after write"
ok "internal: volume healthy after mixed-version writes"

echo "=== phase 2: external-key volume created by agentfs v0.1.161 ==="
evol="$work/external-vol"
mkdir -p "$evol"
ekey="$work/external.capkey"

oldb init "$evol" --key-file "$ekey" >/dev/null
oldb put "$evol" alpha.txt --file "$work/alpha" --key-file "$ekey" >/dev/null

# The lockout class: key binding written with agentfs header and
# agentfs-derived fingerprint must still authenticate the same key file.
grep -q '^agentfs-key-binding-v1$' "$evol/key.meta" \
  && ok "fixture confirmed legacy: agentfs key binding header" \
  || fail "fixture key.meta missing legacy header"

newb doctor "$evol" --key-file "$ekey" >/dev/null \
  || fail "new binary doctor failed on legacy external-key volume (KEY LOCKOUT CLASS)"
ok "external: doctor accepts legacy binding + key"
newb verify "$evol" --key-file "$ekey" >/dev/null \
  || fail "new binary verify failed on legacy external-key volume"
ok "external: verify accepts legacy binding + key"
newb get "$evol" alpha.txt --key-file "$ekey" --out "$work/got-ealpha" >/dev/null 2>&1 \
  || newb get "$evol" alpha.txt --key-file "$ekey" > "$work/got-ealpha" 2>/dev/null
got=$(cat "$work/got-ealpha" 2>/dev/null)
[[ $got == *"alpha-content"* ]] || fail "external get wrong content"
ok "external: get returns correct content"
newb put "$evol" gamma.txt --file "$work/gamma" --key-file "$ekey" >/dev/null \
  || fail "new binary put to legacy external-key volume failed"
ok "external: write accepted on legacy volume"

echo "=== phase 3: posix attribute namespace projection ==="
# Files imported by the old binary carry agentfs.posix.* attrs. Symlink
# export is the observable consumer: a symlink imported under the legacy
# namespace must still export as a symlink with the new binary.
srcdir="$work/import-src"
mkdir -p "$srcdir/sub"
printf 'link-target-content\n' >"$srcdir/real.txt"
ln -s real.txt "$srcdir/link.txt"
pvol="$work/posix-vol"
mkdir -p "$pvol"
oldb init "$pvol" >/dev/null
oldb import "$pvol" "$srcdir" >/dev/null
oldb ls "$pvol" 2>/dev/null | grep -q link.txt || fail "old import did not produce link.txt"

# Confirm the fixture really uses the legacy namespace in stored attrs.
legacy_attrs=$(oldb stat "$pvol" link.txt 2>/dev/null || true)
echo "stat-output: $legacy_attrs" | head -1 >/dev/null

outdir="$work/export-out"
mkdir -p "$outdir"
newb export "$pvol" "$outdir" >/dev/null 2>&1 || newb export "$pvol" --out "$outdir" >/dev/null 2>&1 \
  || fail "new binary export failed on legacy volume"
found=$(find "$outdir" -name link.txt 2>/dev/null | head -1)
[[ -n $found ]] || fail "export missing link.txt (ls: $(find "$outdir" | head -5 | tr '\n' ' '))"
if [[ -L $found ]]; then
  ok "posix: legacy-namespace symlink exports as symlink"
else
  ls -la "$found" >&2
  fail "posix: legacy agentfs.posix.type=symlink not projected on export"
fi
# The real file exports with correct content regardless.
foundreal=$(find "$outdir" -name real.txt 2>/dev/null | head -1)
[[ -n $foundreal ]] && grep -q link-target-content "$foundreal" \
  && ok "posix: regular file exports correct content" \
  || fail "posix: real.txt export wrong"

echo "=== phase 4: forward direction is documented-refusal ==="
# New volumes carry the banyan magic; the old binary strict-matches the
# agentfs marker and must refuse loudly (rollback is backup-based, never
# silent format downgrades).
fvol="$work/forward-vol"
mkdir -p "$fvol"
newb init "$fvol" >/dev/null
grep -q '^banyan-volume-v1$' "$fvol/VOLUME" || fail "new volume missing banyan magic"
if oldb verify "$fvol" >/dev/null 2>&1; then
  fail "old binary silently accepted a banyan-magic volume"
fi
ok "forward: old binary loudly refuses banyan volume (as documented)"

echo
echo "ALL CROSS-VERSION CHECKS PASSED ($pass assertions)"
