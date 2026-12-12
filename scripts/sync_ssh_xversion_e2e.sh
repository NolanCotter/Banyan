#!/usr/bin/env bash
# sync_ssh_xversion_e2e.sh [AFS_OLD [AFS_NEW]] — mixed-version quorum drills.
#
# Proves (or documents as a known constraint) that replicas running
# DIFFERENT afs versions interoperate correctly on the real ssh path.
# --sync-remote-afs takes a single path, so this script generates a small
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
#       ~/afs-v0.1.146-bin ~/.local/bin/afs
set -uo pipefail

AFS_OLD=${1:-$HOME/afs-v0.1.146-bin}
AFS_NEW=${2:-$HOME/.local/bin/afs}
command -v fusermount >/dev/null || { echo "fusermount required" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 required" >&2; exit 2; }
[[ -x $AFS_OLD && -x $AFS_NEW ]] || { echo "need both binaries" >&2; exit 2; }
HERE=$(cd "$(dirname "$0")" && pwd)
RELAY="$HERE/ssh_delay_relay.py"
[[ -f $RELAY ]] || { echo "missing relay: $RELAY" >&2; exit 2; }

work=$(mktemp -d "${TMPDIR:-/tmp}/agentfs-xver-e2e.XXXXXX")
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
digest()  { "$AFS_NEW" inspect "$1" | jget 'd["state_digest"]'; }
last_tx() { "$AFS_NEW" inspect "$1" | jget 'd["last_tx"]'; }
prepared() { "$AFS_NEW" inspect "$1" | jget 'd.get("prepared_replication_tx")'; }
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

DISPATCH="$work/afs-xver-dispatch.sh"
cat >"$DISPATCH" <<EOF
#!/usr/bin/env bash
for arg in "\$@"; do
  case "\$arg" in
    *rep146*) exec "$AFS_OLD" "\$@" ;;
    *rep148*) exec "$AFS_NEW" "\$@" ;;
  esac
done
exec "$AFS_NEW" "\$@"
EOF
chmod +x "$DISPATCH"

export AGENTFS_TEST_SSH_PROXY_COMMAND="python3 $RELAY --ctl $work/ctl.%h --log $work/relay.log"
mkdir -p "$work/mnt" "$work/input"
printf 'xv\n' >"$work/input/f1.txt"
ctlclear

say "setup: source volume (v148 binary $("$AFS_NEW" --version | head -1))"
src="$work/src"
"$AFS_NEW" init "$src" >/dev/null
"$AFS_NEW" put "$src" /f1.txt --file "$work/input/f1.txt" >/dev/null

# ---------- phase A: v146 member residue rejoins v148-primary quorum ------
say "phase A: v148 primary + v146 member, residue on the v146 side"
repA="$work/rep148a"; repB="$work/rep148b"; repC="$work/rep146c"
for r in "$repA" "$repB" "$repC"; do cp -a "$src" "$r"; done
"$AFS_NEW" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repC" \
  --sync-ssh-quorum 2 --sync-remote-afs "$DISPATCH" >"$work/mountA.log" 2>&1 &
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
"$AFS_OLD" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repC" \
  --sync-ssh-quorum 2 --sync-remote-afs "$DISPATCH" >"$work/mountB.log" 2>&1 &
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
"$AFS_OLD" mount "$src" "$work/mnt" \
  --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
  --sync-ssh "$USER@127.0.0.1:$repC" \
  --sync-ssh-quorum 2 --sync-remote-afs "$DISPATCH" >"$work/mountB2.log" 2>&1 &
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
  "$AFS_NEW" mount "$src" "$work/mnt" "${args[@]}" \
    --sync-ssh-quorum 3 --sync-remote-afs "$DISPATCH" >"$work/mountC$mix.log" 2>&1 &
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
  "$AFS_NEW" mount "$src" "$work/mnt" "${args[@]}" \
    --sync-ssh-quorum 3 --sync-remote-afs "$DISPATCH" >>"$work/mountC$mix.log" 2>&1 &
  mnt_pids+=($!)
  wait_mounted 120 || { cat "$work/mountC$mix.log" >&2; fail "C$mix remount after quorum loss did not come up"; }
  printf 'post-outage\n' >"$work/mnt/po.txt"; sync
  wait_converged 150 "$src" "$work"/rep* || fail "C$mix: no convergence after restore"
  ok "C$mix: all 5 replicas converged on single head tx $(last_tx "$src") after outage+remount"
  fusermount -u "$work/mnt" 2>/dev/null; for p in "${mnt_pids[@]}"; do wait "$p" 2>/dev/null; done; mnt_pids=()
  sleep 3
done

# ---------- phase D: lease claim/expiry across versions -------------------
say "phase D: lease honored and refused across versions both directions"
volX="$work/volX"; volY="$work/volY"
cp -a "$src" "$volX"; cp -a "$src" "$volY"
DESTL="localhost"
claim() { ssh "$DESTL" "'$1' replication-claim '$2'" 2>/dev/null; }
o1=$(claim "$AFS_OLD" "$volX")
[[ $o1 == *'"epoch"'* ]] || fail "phase D v146 claim failed: $o1"
n1=$(claim "$AFS_NEW" "$volX")
[[ $n1 == *'"epoch"'* ]] && fail "v148 claim succeeded while v146 lease held — fencing broken"
ok "v148 claim refused while v146 lease held: $(echo "$n1" | head -c 100)"
say "  waiting for v146 lease lapse..."
sleep 66
n2=$(claim "$AFS_NEW" "$volX")
[[ $n2 == *'"epoch"'* ]] && ok "v148 claim succeeded after v146 lease lapsed: $n2" \
  || fail "v148 claim refused after v146 lease lapsed: $n2"
n3=$(claim "$AFS_NEW" "$volY")
[[ $n3 == *'"epoch"'* ]] || fail "phase D v148 claim failed: $n3"
o2=$(claim "$AFS_OLD" "$volY")
[[ $o2 == *'"epoch"'* ]] && fail "v146 claim succeeded while v148 lease held — fencing broken"
ok "v146 claim refused while v148 lease held: $(echo "$o2" | head -c 100)"
say "  waiting for v148 lease lapse..."
sleep 66
o3=$(claim "$AFS_OLD" "$volY")
[[ $o3 == *'"epoch"'* ]] && ok "v146 claim succeeded after v148 lease lapsed: $o3" \
  || fail "v146 claim refused after v148 lease lapsed: $o3"

say "summary: $pass assertions passed"
echo "XVERSION-E2E: PASS ($pass assertions)"
