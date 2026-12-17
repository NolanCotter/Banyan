#!/usr/bin/env bash
# sync_ssh_xversion_e2e.sh [BANYAN_OLD [BANYAN_NEW]] — mixed-version quorum drills.
#
# Proves (or documents as a known constraint) that replicas running
# DIFFERENT banyan versions interoperate correctly on the real ssh path.
# --sync-remote-banyan takes a single path, so this script generates a small
# dispatch shim: replica dirs are named rep146* / rep148* and the shim
# execs the matching binary by scanning its arguments for the marker.
#
#   Phase A: v146 MEMBER carrying stale prepared residue (prepared ahead
#            of committed, cut mid-write) rejoins a v148-primary quorum —
#            v148 reconciles (abort residue) + catch-up converges.
#   Phase B: v148 MEMBER with residue rejoining a v146-primary quorum —
#            v146's head+1-only residue rule refuses; also refuses the
#            REMOUNT. Documented upgrade-order constraint, not a defect.
#   Phase C: mixed 5-replica quorum (2xv146 + 3xv148 and the inverse),
#            quorum loss during writes — no split-brain commits, single
#            head after restore/remount.
#   Phase D: lease claim/expiry across versions — a v146-held lease is
#            honored-and-refused by v148 (and vice versa) until lapse.
#
# Run under the hermetic sshd harness:
#   scripts/with_test_sshd.sh scripts/sync_ssh_xversion_e2e.sh \
#       ~/banyan-v0.1.146-bin ~/.local/bin/banyan
set -uo pipefail

BANYAN_OLD=${1:-$HOME/banyan-v0.1.146-bin}
BANYAN_NEW=${2:-$HOME/.local/bin/banyan}
command -v fusermount >/dev/null || { echo "fusermount required" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 required" >&2; exit 2; }
[[ -x $BANYAN_OLD && -x $BANYAN_NEW ]] || { echo "need both binaries" >&2; exit 2; }
HERE=$(cd "$(dirname "$0")" && pwd)
RELAY="$HERE/ssh_delay_relay.py"
[[ -f $RELAY ]] || { echo "missing relay: $RELAY" >&2; exit 2; }

work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-xver-e2e.XXXXXX")
declare -a mnt_pids=()
cleanup() {
  for p in "${mnt_pids[@]:-}"; do kill -9 "$p" 2>/dev/null || true; done
  fusermount -u "$work/mnt" 2>/dev/null || true
  rm -rf -- "$work"
}
trap cleanup EXIT INT TERM

pass=0
ok()   { pass=$((pass + 1)); printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }
say()  { printf '== %s\n' "$*"; }
jget() { python3 -c 'import json,sys;d=json.load(sys.stdin);print(eval(sys.argv[1]))' "$1"; }

ctl() { printf '%s\n' "$1" >"$work/ctl.tmp"; mv "$work/ctl.tmp" "$work/ctl.$2"; }
ctlclear() { printf 'clear\n' >"$work/ctl.localhost"; printf 'clear\n' >"$work/ctl.127.0.0.1"; }

wait_mounted() {
  for _ in $(seq 1 900); do mountpoint -q "$work/mnt" && return 0; sleep 0.1; done
  return 1
}
digest()  { "$BANYAN_NEW" inspect "$1" | jget 'd["state_digest"]'; }
last_tx() { "$BANYAN_NEW" inspect "$1" | jget 'd["last_tx"]'; }
prepared() { "$BANYAN_NEW" inspect "$1" | jget 'd.get("prepared_replication_tx")'; }
wait_converged() {
  local t=$1 want; shift
  for _ in $(seq 1 "$t"); do
    want=$(digest "$1") || return 1
    local same=true v
    for v in "$@"; do [[ $(digest "$v") == "$want" ]] || { same=false; break; }; done
    [[ $same == true ]] && return 0
    sleep 1
  done
  return 1
}
# refused mounts leave their epoch claim held (~60s TTL): wait for lapse.
wait_unleased() {
  for _ in $(seq 1 90); do
    local busy=false v
    for v in "$@"; do
      "$BANYAN_NEW" inspect "$v" 2>/dev/null | grep -q '"replication_lease_active": true' && { busy=true; break; }
    done
    [[ $busy == false ]] && return 0
    sleep 1
  done
  return 1
}

# per-member transport fault helper: delay the target's transport, stream a
# commit, poll its inspect until the prepare is durably persisted, then cut
# mid-window so the commit frame never lands. Deterministic residue.
stage_residue() { # <ctl-name> <target-dir>
  ctl "delay=1500" "$1"
  printf 'residue-a\n' >"$work/mnt/res-a.txt"
  ( printf 'residue-b\n' >"$work/mnt/res-b.txt"; sync ) &
  local wpid=$! i
  local staged=false
  for i in $(seq 1 75); do
    [[ $(prepared "$2" 2>/dev/null) != "None" ]] && { staged=true; break; }
    sleep 0.2
  done
  ctl "cut" "$1"
  wait "$wpid" 2>/dev/null || true
  for i in 4 5 6 7; do printf 'post-%s\n' "$i" >"$work/mnt/post-$i.txt" 2>/dev/null || true; done
  sync 2>/dev/null || true
  $staged
}

DISPATCH="$work/banyan-xver-dispatch.sh"
STUB999="$work/banyan-v999-stub.sh"
cat >"$STUB999" <<EOF
#!/usr/bin/env bash
# Emulates a member served by a FUTURE banyan build: execs the real binary
# everywhere except \`inspect\`, whose banyan_build field is rewritten to
# banyan-v9.9.9 so the mount sees a strictly newer peer.
is_inspect=
for arg in "\$@"; do [[ \$arg == inspect ]] && is_inspect=1; done
if [[ -n \$is_inspect ]]; then
  "$BANYAN_NEW" "\$@" | sed 's/"banyan_build": "[^"]*"/"banyan_build": "banyan-v9.9.9"/'
else
  exec "$BANYAN_NEW" "\$@"
fi
EOF
chmod +x "$STUB999"
cat >"$DISPATCH" <<EOF
#!/usr/bin/env bash
for arg in "\$@"; do
  case "\$arg" in
    *rep146*) exec "$BANYAN_OLD" "\$@" ;;
    *rep148*) exec "$BANYAN_NEW" "\$@" ;;
    *rep999*) [[ -f "$work/upg999" ]] && exec "$STUB999" "\$@" || exec "$BANYAN_NEW" "\$@" ;;
  esac
done
exec "$BANYAN_NEW" "\$@"
EOF
chmod +x "$DISPATCH"

export BANYAN_TEST_SSH_PROXY_COMMAND="python3 $RELAY --ctl $work/ctl.%h --log $work/relay.log"
mkdir -p "$work/mnt" "$work/input"
printf 'xv\n' >"$work/input/f1.txt"
ctlclear

say "setup: source volume (v148 binary $("$BANYAN_NEW" --version | head -1))"
src="$work/src"
"$BANYAN_NEW" init "$src" >/dev/null
"$BANYAN_NEW" put "$src" /f1.txt --file "$work/input/f1.txt" >/dev/null

# ---------- phase A: v146 member residue rejoins v148-primary quorum ------
say "phase A: v148 primary + v146 member, residue on the v146 side"
repA="$work/rep148a"; repB="$work/rep148b"; repC="$work/rep146c"
for r in "$repA" "$repB" "$repC"; do cp -a "$src" "$r"; done
"$BANYAN_NEW" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repC" \
  --sync-ssh-quorum 2 --sync-remote-banyan "$DISPATCH" >"$work/mountA.log" 2>&1 &
mnt_pids+=($!)
wait_mounted 90 || { cat "$work/mountA.log" >&2; fail "phase A mount did not come up"; }
printf 'warm\n' >"$work/mnt/warm.txt"; sync
stage_residue "127.0.0.1" "$repC" || fail "phase A prepare never observed before cut (no residue window)"
ptx=$(prepared "$repC"); rtx=$(last_tx "$repC"); htx=$(last_tx "$src")
[[ $ptx != None && $ptx != "None" ]] && ok "phase A residue staged: rep146c last_tx=$rtx prepared=$ptx (head=$htx)" \
  || fail "phase A residue did not persist (prepared=$ptx)"
ctl "clear" "127.0.0.1"
rejoined=false
for _ in $(seq 1 150); do
  [[ $(last_tx "$repC" 2>/dev/null) == "$(last_tx "$src")" && $(prepared "$repC") == "None" ]] && { rejoined=true; break; }
  sleep 1
done
$rejoined || fail "v146 member with residue never rejoined v148 quorum (repC tx=$(last_tx "$repC") vs src $(last_tx "$src"))"
ok "v146 member residue rejoined v148 quorum: rep146c tx=$(last_tx "$repC") == src $(last_tx "$src")"
wait_converged 60 "$src" "$repA" "$repB" "$repC" || fail "phase A digests diverged"
ok "phase A converged: all digests equal at tx $(last_tx "$src")"
fusermount -u "$work/mnt"; for p in "${mnt_pids[@]}"; do wait "$p" 2>/dev/null; done; mnt_pids=()

# ---------- phase B: v148 member residue vs v146-primary quorum ----------
say "phase B: v146 primary + v148 member, residue on the v148 side"
repA="$work/rep146d"; repB="$work/rep146e"; repC="$work/rep148f"
for r in "$repA" "$repB" "$repC"; do rm -rf "$r"; cp -a "$src" "$r"; done
"$BANYAN_OLD" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repC" \
  --sync-ssh-quorum 2 --sync-remote-banyan "$DISPATCH" >"$work/mountB.log" 2>&1 &
mnt_pids+=($!)
wait_mounted 90 || { cat "$work/mountB.log" >&2; fail "phase B v146 mount did not come up"; }
printf 'warm\n' >"$work/mnt/warm2.txt"; sync
stage_residue "127.0.0.1" "$repC" || fail "phase B prepare never observed before cut (no residue window)"
ptx=$(prepared "$repC"); rtx=$(last_tx "$repC"); htx=$(last_tx "$src")
[[ $ptx != None && $ptx != "None" ]] && ok "phase B residue staged: rep148f last_tx=$rtx prepared=$ptx (head=$htx)" \
  || fail "phase B residue did not persist"
ctl "clear" "127.0.0.1"
# v146's head+1-only rule must REFUSE this replica: poll up to 130s for the
# residue-specific refusal (claim refusals show first while the member's
# stale lease lapses, then validate rejects the prepared tx).
saw_refusal=
for _ in $(seq 1 130); do
  if [[ $(last_tx "$repC") == "$htx" && $(prepared "$repC") == "None" ]]; then
    fail "v146 mount reconciled a lagging+residue member — v146 build unexpectedly contains the fix"
  fi
  if grep -qiE "not an exact or unambiguously reconcilable" "$work/mountB.log"; then
    saw_refusal=1; break
  fi
  sleep 1
done
[[ -n $saw_refusal ]] \
  && ok "v146 mount refused lagging+residue member mid-mount: $(grep -i 'unambiguously reconcilable' "$work/mountB.log" | tail -1 | head -c 140)" \
  || fail "v146 mount logged no residue refusal in 130s: $(grep -iE 'claim|lease|refus' "$work/mountB.log" | tail -3)"
fusermount -u "$work/mnt"; for p in "${mnt_pids[@]}"; do wait "$p" 2>/dev/null; done; mnt_pids=()
sleep 3
# and the remount must refuse at startup (reachable-but-inreconcilable member
# is fatal in quorum mode): the documented upgrade-order constraint.
"$BANYAN_OLD" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repC" \
  --sync-ssh-quorum 2 --sync-remote-banyan "$DISPATCH" >"$work/mountB2.log" 2>&1 &
bmpid=$!
for _ in $(seq 1 45); do mountpoint -q "$work/mnt" && break; kill -0 "$bmpid" 2>/dev/null || break; sleep 1; done
if mountpoint -q "$work/mnt"; then
  fail "v146 remount succeeded over a lagging+residue member — constraint gone?"
else
  grep -qiE "reconcil|refus|inconsist|residue" "$work/mountB2.log" \
    && ok "v146 remount refused at startup: $(grep -iE 'reconcil|refus|inconsist|residue' "$work/mountB2.log" | tail -1 | head -c 140)" \
    || ok "v146 remount refused at startup (exit; see mountB2.log)"
fi
kill -9 "$bmpid" 2>/dev/null; wait "$bmpid" 2>/dev/null || true

# ---------- phase C: mixed 5-replica quorum loss --------------------------
for mix in A B; do
  say "phase C$mix: 5-replica mixed quorum ($([ $mix == A ] && echo '2xv146+3xv148' || echo '3xv148+2xv146'))"
  rm -rf "$work"/rep{146,148}*
  if [[ $mix == A ]]; then
    grpL="rep146g rep146h"; grpR="rep148i rep148j rep148k"
  else
    grpL="rep148g rep148h rep148i"; grpR="rep146j rep146k"
  fi
  args=()
  for r in $grpL; do cp -a "$src" "$work/$r"; args+=(--sync-ssh "localhost:$work/$r"); done
  for r in $grpR; do cp -a "$src" "$work/$r"; args+=(--sync-ssh "$USER@127.0.0.1:$work/$r"); done
  "$BANYAN_NEW" mount "$src" "$work/mnt" "${args[@]}" \
    --sync-ssh-quorum 3 --sync-remote-banyan "$DISPATCH" >"$work/mountC$mix.log" 2>&1 &
  mnt_pids+=($!)
  wait_mounted 120 || { cat "$work/mountC$mix.log" >&2; fail "phase C$mix mount did not come up"; }
  printf 'c-warm\n' >"$work/mnt/cw.txt"; sync
  # minority cut: the pair on 127.0.0.1 in mix A is the v148 trio (majority
  # stays); in mix B the pair IS the minority. Cut whichever group is the
  # 2-member minority first — quorum must hold and writes must commit.
  if [[ $mix == A ]]; then minctl="localhost"; majctl="127.0.0.1"; else minctl="127.0.0.1"; majctl="localhost"; fi
  ctl "cut" "$minctl"; sleep 2
  printf 'degraded-ok\n' >"$work/mnt/deg.txt" && sync \
    && ok "C$mix: writes committed at quorum while the 2-member group was cut" \
    || fail "C$mix: quorum-3 survived the minority cut but write failed"
  ctl "clear" "$minctl"
  wait_converged 150 "$src" "$work"/rep* || fail "C$mix: cut pair never caught up"
  ok "C$mix: cut pair rejoined and all 5 converged at tx $(last_tx "$src")"
  # majority cut: the remaining 2 members can never form quorum 3 — writes
  # must refuse, and no member may accept a commit the others lack.
  ctl "cut" "$majctl"; sleep 2
  if printf 'during-outage\n' >"$work/mnt/do.txt" 2>/dev/null && sync 2>/dev/null; then
    fail "C$mix: write committed with only 2/5 members reachable (quorum 3) — split brain risk"
  else
    ok "C$mix: write refused with only 2/5 members reachable (no split-brain)"
  fi
  ctl "clear" "$majctl"
  fusermount -u "$work/mnt" 2>/dev/null; for p in "${mnt_pids[@]}"; do wait "$p" 2>/dev/null; done; mnt_pids=()
  sleep 3
  "$BANYAN_NEW" mount "$src" "$work/mnt" "${args[@]}" \
    --sync-ssh-quorum 3 --sync-remote-banyan "$DISPATCH" >>"$work/mountC$mix.log" 2>&1 &
  mnt_pids+=($!)
  wait_mounted 120 || { cat "$work/mountC$mix.log" >&2; fail "C$mix remount after quorum loss did not come up"; }
  printf 'post-outage\n' >"$work/mnt/po.txt"; sync
  wait_converged 150 "$src" "$work"/rep* || fail "C$mix: no convergence after restore"
  ok "C$mix: all 5 replicas converged on single head tx $(last_tx "$src") after outage+remount"
  fusermount -u "$work/mnt" 2>/dev/null; for p in "${mnt_pids[@]}"; do wait "$p" 2>/dev/null; done; mnt_pids=()
  sleep 3
done

# ---------- phase E: fail-fast adoption of newer-managed members ----------
# rep999 is served by the dispatch shim's stub: while $work/upg999 exists
# its inspect reports banyan_build=banyan-v9.9.9 — a strictly newer peer.
say "phase E: newer-managed member refused fast (upgrade-order rule)"
repE="$work/rep999e"; repA="$work/rep148m"; repB="$work/rep148n"
for r in "$repE" "$repA" "$repB"; do rm -rf "$r"; cp -a "$src" "$r"; done
touch "$work/upg999"
"$BANYAN_NEW" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repE" \
  --sync-ssh-quorum 2 --sync-remote-banyan "$DISPATCH" >"$work/mountE1.log" 2>&1 &
epid=$!; mnt_pids+=($epid)
for _ in $(seq 1 45); do mountpoint -q "$work/mnt" && break; kill -0 "$epid" 2>/dev/null || break; sleep 1; done
if mountpoint -q "$work/mnt"; then
  fail "mount adopted a member served by a newer banyan build at startup"
else
  grep -q 'banyan-v9.9.9 (newer than local' "$work/mountE1.log" \
    && grep -q 'upgrade the local banyan' "$work/mountE1.log" \
    && ok "startup refused newer-managed member fast: $(grep 'newer than local' "$work/mountE1.log" | head -1 | head -c 150)" \
    || fail "startup refusal lacks version+upgrade-order message: $(tail -5 "$work/mountE1.log")"
fi
kill -9 "$epid" 2>/dev/null; wait "$epid" 2>/dev/null || true
wait_unleased "$repA" "$repB" "$repE" || fail "phase E replica lease never expired"
# mid-mount: same member goes "newer" while carrying residue after a cut.
rm -f "$work/upg999"
"$BANYAN_NEW" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repE" \
  --sync-ssh-quorum 2 --sync-remote-banyan "$DISPATCH" >"$work/mountE2.log" 2>&1 &
mnt_pids+=($!)
wait_mounted 90 || { cat "$work/mountE2.log" >&2; fail "phase E mount did not come up"; }
printf 'e-warm\n' >"$work/mnt/ew.txt"; sync
stage_residue "127.0.0.1" "$repE" || fail "phase E prepare never observed"
ptx=$(prepared "$repE")
[[ $ptx != None && $ptx != "None" ]] && ok "phase E residue staged: rep999e prepared=$ptx" \
  || fail "phase E residue did not persist"
touch "$work/upg999"; ctl "clear" "127.0.0.1"
saw_vrefusal=
for _ in $(seq 1 130); do
  grep -q 'banyan-v9.9.9 (newer than local' "$work/mountE2.log" && { saw_vrefusal=1; break; }
  sleep 1
done
[[ -n $saw_vrefusal ]] \
  && ok "mid-mount reintegration refused newer-managed member fast: $(grep 'newer than local' "$work/mountE2.log" | tail -1 | head -c 150)" \
  || fail "no version refusal in 130s: $(grep -iE 'reintegrat|claim|refus' "$work/mountE2.log" | tail -4)"
# residue must NOT have been reconciled while refused (member still holds it)
[[ $(prepared "$repE") == "$ptx" ]] \
  && ok "refused member's residue untouched while excluded (prepared=$ptx)" \
  || fail "member state changed while refused (prepared=$(prepared "$repE"))"
# operator fix: re-point the member back to a compatible agent → rejoins.
rm -f "$work/upg999"
rejoined=false
for _ in $(seq 1 150); do
  [[ $(last_tx "$repE" 2>/dev/null) == "$(last_tx "$src")" && $(prepared "$repE") == "None" ]] && { rejoined=true; break; }
  sleep 1
done
$rejoined || fail "member never rejoined after re-pointing to compatible agent"
ok "member rejoined after re-pointing to a compatible agent: rep999e tx=$(last_tx "$repE") == src $(last_tx "$src")"
wait_converged 60 "$src" "$repA" "$repB" "$repE" || fail "phase E digests diverged"
fusermount -u "$work/mnt"; for p in "${mnt_pids[@]}"; do wait "$p" 2>/dev/null; done; mnt_pids=()

# ---------- phase D: lease claim/expiry across versions -------------------
say "phase D: lease honored and refused across versions both directions"
volX="$work/volX"; volY="$work/volY"
cp -a "$src" "$volX"; cp -a "$src" "$volY"
DESTL="localhost"
claim() { ssh "$DESTL" "'$1' replication-claim '$2'" 2>/dev/null; }
o1=$(claim "$BANYAN_OLD" "$volX")
[[ $o1 == *'"epoch"'* ]] || fail "phase D v146 claim failed: $o1"
n1=$(claim "$BANYAN_NEW" "$volX")
[[ $n1 == *'"epoch"'* ]] && fail "v148 claim succeeded while v146 lease held — fencing broken"
ok "v148 claim refused while v146 lease held: $(echo "$n1" | head -c 100)"
say "  waiting for v146 lease lapse..."
sleep 66
n2=$(claim "$BANYAN_NEW" "$volX")
[[ $n2 == *'"epoch"'* ]] && ok "v148 claim succeeded after v146 lease lapsed: $n2" \
  || fail "v148 claim refused after v146 lease lapsed: $n2"
n3=$(claim "$BANYAN_NEW" "$volY")
[[ $n3 == *'"epoch"'* ]] || fail "phase D v148 claim failed: $n3"
o2=$(claim "$BANYAN_OLD" "$volY")
[[ $o2 == *'"epoch"'* ]] && fail "v146 claim succeeded while v148 lease held — fencing broken"
ok "v146 claim refused while v148 lease held: $(echo "$o2" | head -c 100)"
say "  waiting for v148 lease lapse..."
sleep 66
o3=$(claim "$BANYAN_OLD" "$volY")
[[ $o3 == *'"epoch"'* ]] && ok "v146 claim succeeded after v148 lease lapsed: $o3" \
  || fail "v146 claim refused after v148 lease lapsed: $o3"

say "summary: $pass assertions passed"
echo "XVERSION-E2E: PASS ($pass assertions)"
