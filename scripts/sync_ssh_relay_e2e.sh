#!/usr/bin/env bash
# sync_ssh_relay_e2e.sh BANYAN — transport-fault drill for `mount --sync-ssh`.
#
# Real ssh connections are relayed through scripts/ssh_delay_relay.py via a
# ProxyCommand that with_test_sshd.sh injects when
# BANYAN_TEST_SSH_PROXY_COMMAND is set. The relay's control file switches
# the whole transport between clear / delay / blackhole / cut mid-run.
# Proves, on the real ssh+ssh-relay path:
#   * commits succeed and replicas converge under ~350ms transport latency;
#   * a total transport cut fails the write (prepare below quorum → EIO)
#     WITHOUT fencing the mount — the next write recovers and the
#     reintegrator streams the missed frames;
#   * a hung-but-open transport stalls the write (it does NOT fast-fail)
#     and the stall resolves when the path finally dies;
#   * startup under partition refuses (connected < quorum barrier);
#   * unmount across a partition then remount catches replicas up.
#
# Run under the hermetic sshd harness (needs fusermount + sshd):
#   scripts/with_test_sshd.sh scripts/sync_ssh_relay_e2e.sh /path/to/banyan
#
# Loopback-only by design: transport faults are transport-level; per-member
# loss is already covered by sync_ssh_e2e.sh's hidden-directory phases.
set -euo pipefail

BANYAN=${1:?usage: sync_ssh_relay_e2e.sh BANYAN}
command -v fusermount >/dev/null || { echo "fusermount required" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 required" >&2; exit 2; }
HERE=$(cd "$(dirname "$0")" && pwd)
RELAY="$HERE/ssh_delay_relay.py"
[[ -f $RELAY ]] || { echo "missing relay: $RELAY" >&2; exit 2; }

DEST="$(id -un)@localhost"
work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-relay-e2e.XXXXXX")
mnt_pid=
cleanup() {
  if [[ -n $mnt_pid ]]; then kill -9 "$mnt_pid" 2>/dev/null || true; fi
  fusermount -u "$work/mnt" 2>/dev/null || true
  rm -rf -- "$work"
}
trap cleanup EXIT INT TERM

pass=0
ok()   { pass=$((pass + 1)); printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }
say()  { printf '== %s\n' "$*"; }
jget() { python3 -c 'import json,sys;d=json.load(sys.stdin);print(eval(sys.argv[1]))' "$1"; }

ctl() { printf '%s\n' "$1" >"$work/relay.ctl.tmp"; mv "$work/relay.ctl.tmp" "$work/relay.ctl"; }

wait_mounted() { # <mnt> <timeout-s>
  local mnt=$1 t=$2
  for _ in $(seq 1 "$((t * 10))"); do
    mountpoint -q "$mnt" && return 0
    sleep 0.1
  done
  return 1
}
wait_unleased() { # <replica-dirs...>
  for _ in $(seq 1 90); do
    local busy=false v
    for v in "$@"; do
      if "$BANYAN" inspect "$v" 2>/dev/null | grep -q '"replication_lease_active": true'; then
        busy=true; break
      fi
    done
    [[ $busy == false ]] && return 0
    sleep 1
  done
  return 1
}
digest() { "$BANYAN" inspect "$1" | jget 'd["state_digest"]'; }
last_tx() { "$BANYAN" inspect "$1" | jget 'd["last_tx"]'; }
# wait_converged <timeout-s> <dirs...>: all digests equal to the first dir's.
wait_converged() {
  local t=$1 want; shift
  for _ in $(seq 1 "$t"); do
    want=$(digest "$1") || return 1
    local same=true v
    for v in "$@"; do
      [[ $(digest "$v") == "$want" ]] || { same=false; break; }
    done
    [[ $same == true ]] && return 0
    sleep 1
  done
  return 1
}
# expect_eio <args...>: the command must fail (FUSE surfaces commit failure
# as EIO on the sync/close).
expect_eio() {
  if "$@" >"$work/out" 2>"$work/err"; then
    fail "expected EIO but succeeded: $*"
  fi
  ok "write correctly failed during partition: $(tail -1 "$work/err" 2>/dev/null | head -c 120)"
}
# probe_recovery <file> <content> [tries]: after a partition the mount is
# either still live (no renewal tick overlapped the outage — endpoints
# reintegrate on the coordinator's ~10s loop) or permanently fenced (a
# renewal missed quorum during the outage — by design, banyan.rs commit()
# and renew() fence). Both are correct; this returns which happened.
#   0 = a write landed (mount recovered mid-session)
#   1 = every write refused (mount fenced → recovery path is remount)
probe_recovery() {
  local f=$1 content=$2 tries=${3:-30}
  for _ in $(seq 1 "$tries"); do
    if printf '%s\n' "$content" >"$f" 2>/dev/null && sync; then return 0; fi
    sleep 1
  done
  return 1
}

src="$work/src"; repA="$work/repA"; repB="$work/repB"; repC="$work/repC"
replicas=("$repA" "$repB" "$repC")
mkdir -p "$work/mnt" "$work/input"
printf 'clear\n' >"$work/relay.ctl"
export BANYAN_TEST_SSH_PROXY_COMMAND="python3 $RELAY --ctl $work/relay.ctl --log $work/relay.log"

ssh_args=()
for r in "${replicas[@]}"; do ssh_args+=(--sync-ssh "$DEST:$r"); done

say "setup: volume + 3 seeded replicas, relay engaged (ctl=clear)"
"$BANYAN" init "$src" >/dev/null
printf 'relay-fixture-1\n' >"$work/input/f1.txt"; head -c 65536 /dev/urandom >"$work/input/blob.bin"
"$BANYAN" put "$src" /f1.txt --file "$work/input/f1.txt" >/dev/null
"$BANYAN" put "$src" /blob.bin --file "$work/input/blob.bin" >/dev/null
for r in "${replicas[@]}"; do cp -a "$src" "$r"; done

# ---------- phase A: baseline mount through the relay ---------------------
say "phase A: mount 3 replicas quorum-2 through relay (clear)"
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum 2 --sync-remote-banyan "$BANYAN" \
  >"$work/mountA.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountA.log" >&2; fail "baseline mount did not come up"; }
printf 'baseline\n' >"$work/mnt/baseline.txt"; sync
wait_converged 60 "$src" "${replicas[@]}" || fail "baseline replicas did not converge"
ok "baseline: write replicated to all 3 replicas through the relay"

# ---------- phase B: sustained transport latency --------------------------
say "phase B: delay=350ms — commits succeed, lag drains"
ctl "delay=350"
for i in 1 2 3; do printf 'delayed-%s\n' "$i" >"$work/mnt/delayed-$i.txt"; done
sync
ctl "clear"
wait_converged 120 "$src" "${replicas[@]}" || fail "replicas did not converge after 350ms latency cleared"
ok "commits succeeded under 350ms transport latency; replicas converged"

# ---------- phase C: total transport cut ----------------------------------
# Semantics under test (banyan.rs): prepare below quorum refuses the write
# with no local commit and NO fence; commit below quorum or a renewal that
# misses quorum fences the mount permanently. A cut therefore always fails
# the in-flight write; whether the mount itself survives depends on whether
# a renewal tick overlapped the outage. Recovery is always: remount.
say "phase C: cut — in-flight write refused; then fenced-or-recovered"
ctl "cut"; sleep 1
expect_eio bash -c "printf 'during-cut\n' >'$work/mnt/cut.txt' && sync"
ctl "clear"
if probe_recovery "$work/mnt/post-cut.txt" post-cut 45; then
  ok "partition missed the renewal window: endpoints reintegrated, writes resumed mid-mount"
else
  grep -q "further writes will be refused" "$work/mountA.log" \
    || fail "writes refused after partition but mount log lacks fencing evidence: $(tail -8 "$work/mountA.log")"
  ok "partition crossed a renewal tick: mount fenced permanently (by design, renewal < quorum)"
fi
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
wait_unleased "${replicas[@]}" || fail "phase C replica lease never expired"
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum 2 --sync-remote-banyan "$BANYAN" \
  >"$work/mountC2.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountC2.log" >&2; fail "post-partition remount did not come up"; }
printf 'post-remount\n' >"$work/mnt/post-remount.txt"; sync
wait_converged 120 "$src" "${replicas[@]}" || fail "replicas did not converge after remount"
ok "remount after partition: all replicas converged on the source head"

# ---------- phase D: hung-but-open transport stalls, does not fast-fail ---
say "phase D: blackhole 8s — in-flight write stalls; resolves when path dies"
ctl "blackhole"; sleep 1
( printf 'blackholed\n' >"$work/mnt/bh.txt" && sync ) >"$work/bh.out" 2>"$work/bh.err" &
bh_pid=$!
sleep 8
if ! kill -0 "$bh_pid" 2>/dev/null; then
  fail "write under blackhole finished inside 8s — hung transport did not stall it"
fi
ok "hung transport stalled the write (still in flight after 8s — no fast-fail)"
ctl "cut"
for _ in $(seq 1 60); do kill -0 "$bh_pid" 2>/dev/null || break; sleep 1; done
kill -0 "$bh_pid" 2>/dev/null && { kill -9 "$bh_pid"; fail "write still stuck 60s after cut"; }
wait "$bh_pid" 2>/dev/null && fail "blackholed write reported success"
ok "write failed once the path died (stall resolved, not fast-failed)"
ctl "clear"
if probe_recovery "$work/mnt/post-bh.txt" post-bh 45; then
  ok "blackhole missed the renewal window: recovered mid-mount"
else
  grep -q "further writes will be refused" "$work/mountC2.log" \
    || fail "writes refused after blackhole but mount log lacks fencing evidence: $(tail -8 "$work/mountC2.log")"
  ok "blackhole crossed a renewal tick: mount fenced permanently (by design)"
fi

# ---------- phase E: startup barrier under partition ----------------------
say "phase E: mount under cut must refuse (connected < quorum)"
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
wait_unleased "${replicas[@]}" || fail "replica lease never expired"
ctl "cut"; sleep 1
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum 2 --sync-remote-banyan "$BANYAN" \
  >"$work/mountE.log" 2>&1 &
mnt_pid=$!
sleep 15
if mountpoint -q "$work/mnt"; then
  fail "mount came up while the whole transport was cut"
fi
kill -0 "$mnt_pid" 2>/dev/null && { kill -9 "$mnt_pid"; wait "$mnt_pid" 2>/dev/null || true; }
mnt_pid=
grep -qiE "below quorum|refus|connect" "$work/mountE.log" \
  || fail "mount-under-partition neither mounted nor explained itself: $(tail -5 "$work/mountE.log")"
ok "startup under total partition refused (quorum barrier held)"

# ---------- phase F: remount after restore catches everyone up ------------
say "phase F: restore + remount — replicas converge"
ctl "clear"; sleep 1
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum 2 --sync-remote-banyan "$BANYAN" \
  >"$work/mountF.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountF.log" >&2; fail "post-partition mount did not come up"; }
printf 'final\n' >"$work/mnt/final.txt"; sync
wait_converged 120 "$src" "${replicas[@]}" || fail "replicas did not converge after remount"
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
ok "remount after partition: all replicas converged on the source head"

echo "relay e2e: $pass checks passed"
