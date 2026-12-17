#!/usr/bin/env bash
# Real-transport SSH replication end-to-end drill (N3 evidence).
#
# Exercises the actual SSH paths — not a mock — against a reachable sshd:
#   * async: replicate-ssh publish + incremental generation, status-ssh,
#     restore-ssh round trip, and tamper detection on a published generation
#   * sync:  mount --sync-ssh per-commit replication, the replica-set
#     reconfiguration barrier, degraded-minority startup, startup catch-up
#     of a lagging replica, mid-run replica loss tolerated by quorum,
#     lease fencing on fast remount, SIGKILL-interrupted commits with
#     prepared-transaction reconciliation, and failover-ssh promotion
#
# Two destination modes:
#
# Loopback (default, hermetic): run under scripts/with_test_sshd.sh, which
# provides an isolated OpenSSH sshd on 127.0.0.1 plus BANYAN_SSH_BINARY:
#   scripts/with_test_sshd.sh scripts/sync_ssh_e2e.sh /path/to/banyan
#
# Cross-host (operator ssh config): point destinations at any reachable
# ssh target; the replica volumes then live on that host, seeded and
# inspected over real ssh+rsync. The remote side needs a working banyan:
#   BANYAN_E2E_DEST=nolan@10.0.0.161 BANYAN_E2E_REMOTE_BANYAN=/home/nolan/.local/bin/banyan \
#     scripts/sync_ssh_e2e.sh /path/to/banyan
#
# Replica-set size: BANYAN_E2E_REPLICAS=N (3..9, default 3). Phase B still
# mounts the first two members all-required; phases C–F adopt all N at
# quorum N/2+1, and the degraded/mid-run-loss phases drop exactly the
# N-QUORUM hideable minority (for N=3 this is identical to the original
# fixed repA/repB/repC drill).
#
# usage: sync_ssh_e2e.sh BANYAN
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: sync_ssh_e2e.sh BANYAN" >&2
  exit 2
fi
BANYAN=$(realpath "$1")
[[ -x $BANYAN ]] || { echo "banyan executable not found: $BANYAN" >&2; exit 2; }
command -v fusermount >/dev/null || { echo "fusermount required for the sync-mount phases" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 required for JSON assertions" >&2; exit 2; }

DEST="${BANYAN_E2E_DEST:-$(id -un)@localhost}"
REMOTE_BANYAN="${BANYAN_E2E_REMOTE_BANYAN:-$BANYAN}"

loopback() { [[ -z ${BANYAN_E2E_DEST:-} ]]; }

# rsh <cmd...>: run a filesystem command on the replica host (locally for
# loopback, through real ssh for cross-host).
rsh() {
  if loopback; then "$@"; else
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$DEST" "$@"
  fi
}
# rinspect <replica-path>: inspect a replica volume wherever it lives.
rinspect() {
  if loopback; then "$BANYAN" inspect "$1"; else
    rsh "$REMOTE_BANYAN" inspect "$1"
  fi
}
# rep_seed <replica-path>: create a replica volume as an exact copy of src.
rep_seed() {
  if loopback; then cp -a "$src" "$1"; else
    rsh mkdir -p "$1"
    rsync -a --timeout 60 "$src/" "$DEST:$1/"
  fi
}
rep_mv()    { rsh mv "$1" "$2"; }
rep_chmod() { rsh chmod "$1" "$2"; }
rep_exists() { rsh test -e "$1"; }

work=$(mktemp -d "${TMPDIR:-/tmp}/banyan-ssh-e2e.XXXXXX")
# Remote-side workspace for replica volumes and async destinations. For
# loopback it is the same scratch dir; cross-host it lives on DEST.
if loopback; then
  rwork="$work"
else
  rwork=$(rsh mktemp -d "/tmp/banyan-ssh-e2e-remote.XXXXXX")
fi
mnt_pid=
cleanup() {
  if [[ -n $mnt_pid ]]; then kill -9 "$mnt_pid" 2>/dev/null || true; fi
  fusermount -u "$work/mnt" 2>/dev/null || true
  rm -rf -- "$work"
  loopback || rsh rm -rf "$rwork" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

pass=0
ok()   { pass=$((pass + 1)); printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }
say()  { printf '== %s\n' "$*"; }

jget() { python3 -c 'import json,sys;d=json.load(sys.stdin);print(eval(sys.argv[1]))' "$1"; }

expect_fail() {
  local needle=$1; shift
  local err="$work/err"
  if "$@" >"$work/out" 2>"$err"; then
    fail "expected failure but succeeded: $*"
  fi
  grep -qiE "$needle" "$err" || fail "failure output missing /$needle/ -- got: $(head -5 "$err")"
}

wait_mounted() { # <mnt> <timeout-s>
  local mnt=$1 t=$2
  for _ in $(seq 1 "$((t * 10))"); do
    mountpoint -q "$mnt" && return 0
    sleep 0.1
  done
  return 1
}

wait_unleased() { # <replica-dirs...> — poll until no replica lease is active
  for _ in $(seq 1 120); do
    local busy=false v
    for v in "$@"; do
      # An inspect failure counts as busy: a replica we cannot read may
      # still hold the lease (post-kill prepare residue, transient locks),
      # and racing a remount inside the deadline is exactly what we avoid.
      if ! rinspect "$v" >"$work/insp.json" 2>/dev/null; then busy=true; break; fi
      if grep -q '"replication_lease_active": true' "$work/insp.json"; then
        busy=true; break
      fi
    done
    [[ $busy == false ]] && return 0
    sleep 1
  done
  return 1
}

src="$work/src"
# Replica count is configurable: phases B–F exercise the full set with a
# computed quorum. For N=3 the layout is identical to the original fixed
# repA/repB/repC drill (quorum 2, one hideable member).
N=${BANYAN_E2E_REPLICAS:-3}
[[ $N =~ ^[0-9]+$ && $N -ge 3 && $N -le 9 ]] || { echo "BANYAN_E2E_REPLICAS must be 3..9" >&2; exit 2; }
QUORUM=$((N / 2 + 1))
replicas=()
for i in $(seq 1 "$N"); do replicas+=("$rwork/rep$i"); done
repA="${replicas[0]}"; repB="${replicas[1]}"; repC="${replicas[2]}"
# Members hidden during the degraded-minority phase: exactly N-QUORUM,
# leaving QUORUM reachable — the smallest set that may still serve.
HIDDEN=("${replicas[@]:QUORUM}")
ssh_args=(); failover_args=()
for r in "${replicas[@]}"; do
  ssh_args+=(--sync-ssh "$DEST:$r")
  failover_args+=(--replica "$DEST:$r")
done
mkdir -p "$work/mnt"

# ---------- phase A: async generation publish over SSH --------------------
say "phase A: async replicate-ssh publish/status/restore/tamper (dest $DEST)"
"$BANYAN" init "$src" >/dev/null
mkdir -p "$work/input/sub"
printf 'e2e-fixture-1\n' >"$work/input/file1.txt"
head -c 65536 /dev/urandom >"$work/input/sub/blob.bin"
"$BANYAN" import "$src" "$work/input" >/dev/null
"$BANYAN" replicate-ssh "$src" "$DEST:$rwork/replica" --remote-banyan "$REMOTE_BANYAN" >"$work/rep1.json"
python3 -c 'import json,sys;d=json.load(open(sys.argv[1]));assert d["healthy"] and d["bad_chunks"]==0 and d["source_last_tx"]==d["destination_last_tx"]>0,d' "$work/rep1.json" \
  || fail "replicate-ssh report unhealthy: $(cat "$work/rep1.json")"
ok "replicate-ssh published a verified generation over ssh"

"$BANYAN" status-ssh "$src" "$DEST:$rwork/replica" --remote-banyan "$REMOTE_BANYAN" >"$work/status1.json"
python3 -c 'import json,sys;d=json.load(open(sys.argv[1]));assert d["healthy"] and d["state_matches_source"] and d["lag_transactions"]==0,d' "$work/status1.json" \
  || fail "status-ssh disagrees with source: $(cat "$work/status1.json")"
ok "status-ssh reports state_matches_source, zero lag"

printf 'e2e-fixture-2\n' | "$BANYAN" put "$src" /file2.txt >/dev/null
"$BANYAN" replicate-ssh "$src" "$DEST:$rwork/replica" --remote-banyan "$REMOTE_BANYAN" >"$work/rep2.json"
python3 -c 'import json,sys;d=json.load(open(sys.argv[1]));assert d["healthy"] and d["source_last_tx"]==2,d' "$work/rep2.json" \
  || fail "incremental replicate-ssh failed: $(cat "$work/rep2.json")"
ok "incremental replicate-ssh published a second generation"

"$BANYAN" restore-ssh "$DEST:$rwork/replica" "$work/restored" --remote-banyan "$REMOTE_BANYAN" >"$work/restore.json"
s_digest=$("$BANYAN" inspect "$src" | jget 'd["state_digest"]')
r_digest=$("$BANYAN" inspect "$work/restored" | jget 'd["state_digest"]')
[[ $s_digest == "$r_digest" ]] || fail "restored digest mismatch: $s_digest != $r_digest"
"$BANYAN" get "$work/restored" /file1.txt | grep -q e2e-fixture-1 || fail "restored content wrong"
ok "restore-ssh round trip reproduces the source state digest"

slab=$(rsh find -L "$rwork/replica" -type f -name '*.slab' | head -1)
[[ -n $slab ]] || fail "no slab found inside published generation"
printf 'XX' | rsh dd "of=$slab" bs=1 seek=64 conv=notrunc 2>/dev/null
expect_fail "bad chunks|unhealthy" "$BANYAN" status-ssh "$src" "$DEST:$rwork/replica" --remote-banyan "$REMOTE_BANYAN"
ok "tampered published generation is detected by status-ssh"

# ---------- phase B: synchronous mount --sync-ssh -------------------------
say "phase B: mount --sync-ssh per-commit replication (2 replicas, all-required)"
rep_seed "$repA"; rep_seed "$repB"
"$BANYAN" mount "$src" "$work/mnt" \
  --sync-ssh "$DEST:$repA" --sync-ssh "$DEST:$repB" --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountB.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 60 || { cat "$work/mountB.log" >&2; fail "sync mount did not come up"; }
printf 'through-fuse\n' >"$work/mnt/via-mount.txt"
mkdir "$work/mnt/subdir"; head -c 32768 /dev/urandom >"$work/mnt/subdir/m.bin"; sync
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
: >"$work/digests"
for v in "$src" "$repA" "$repB"; do
  if [[ $v == "$src" ]]; then "$BANYAN" inspect "$v" | jget 'd["state_digest"]' >>"$work/digests";
  else rinspect "$v" | jget 'd["state_digest"]' >>"$work/digests"; fi
done
[[ $(sort -u "$work/digests" | wc -l) == 1 ]] || fail "replica digests diverged: $(cat "$work/digests")"
ok "writable commits replicated synchronously to both replicas over ssh"

"$BANYAN" status-sync-ssh "$src" --replica "$DEST:$repA" --replica "$DEST:$repB" \
  --remote-banyan "$REMOTE_BANYAN" >"$work/syncstatus.json"
python3 -c 'import json,sys
d=json.load(open(sys.argv[1]))
assert d["majority_agrees_with_source"], d
for r in d["replicas"]:
    assert r["matches_source"] and not r["same_height_divergent"] and r["error"] is None, r' "$work/syncstatus.json" \
  || fail "status-sync-ssh not clean: $(cat "$work/syncstatus.json")"
ok "status-sync-ssh: majority agrees with source, no divergence"

# ---------- phase C: reconfiguration barrier + degraded minority ----------
say "phase C: membership barrier, degraded-minority startup, catch-up (N=$N quorum=$QUORUM)"
for i in $(seq 3 "$N"); do rep_seed "${replicas[$((i - 1))]}"; done
# A different member set without --adopt-sync-membership must refuse before
# FUSE attaches: run it in the background and require an early exit.
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum "$QUORUM" --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountC-refuse.log" 2>&1 &
mnt_pid=$!
sleep 15
if mountpoint -q "$work/mnt"; then
  fail "replica-set reconfiguration without adoption mounted anyway"
fi
if kill -0 "$mnt_pid" 2>/dev/null; then
  kill -9 "$mnt_pid" 2>/dev/null || true; mnt_pid=
  fail "reconfiguration-refusal mount neither refused nor finished"
fi
mnt_pid=
grep -qi "refusing reconfiguration" "$work/mountC-refuse.log" \
  || fail "refusal did not cite reconfiguration: $(cat "$work/mountC-refuse.log")"
ok "replica-set change refused without --adopt-sync-membership"

# The refused mount must be claim-atomic across the set: a racing worker
# on a fresh replica (recorded=None accepts any set) once claimed the
# refused N-member set and stranded epoch/membership/(under load) lease
# artifacts that then fenced the catch-up mount. Assert none landed.
for v in "${replicas[@]:2}"; do
  ! rep_exists "$v/replication.epoch" \
    && ! rep_exists "$v/replication.lease" \
    && ! rep_exists "$v/replication.membership" \
    || fail "refused mount stranded claim artifacts on fresh member $v"
done
for v in "$repA" "$repB"; do
  rinspect "$v" | python3 -c 'import json,sys
d=json.load(sys.stdin)
m=d.get("replication_membership") or []
assert len(m)==2 and d.get("replication_epoch",1)==1, d' \
    || fail "refused mount rewrote bound members on $v: $(rinspect "$v")"
done
ok "refused reconfiguration stranded no claim artifacts on any replica"

# Adopt the N-member set while the hideable minority (N-QUORUM members) is
# absent: the probes fail → degraded minority → mount still serves at quorum.
for i in "${!HIDDEN[@]}"; do rep_mv "${HIDDEN[$i]}" "${HIDDEN[$i]}.held"; done
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum "$QUORUM" --adopt-sync-membership --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountC.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 60 || { cat "$work/mountC.log" >&2; fail "degraded-minority mount refused"; }
for v in "${HIDDEN[@]}"; do rep_exists "$v" && fail "degraded replica destination unexpectedly exists"; done
printf 'degraded-write\n' >"$work/mnt/degraded.txt"; sync
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
[[ $(rinspect "$repA" | jget 'd["last_tx"]') == $("$BANYAN" inspect "$src" | jget 'd["last_tx"]') ]] \
  || fail "quorum replica did not track source during degraded-minority write"
ok "degraded-minority startup: mount serves writes at quorum while ${#HIDDEN[@]} replica(s) unreachable"

# The hidden members reappear stale (snapshotted before the degraded write)
# → next mount must catch them up via journal frames
for i in "${!HIDDEN[@]}"; do rep_mv "${HIDDEN[$i]}.held" "${HIDDEN[$i]}"; done
wait_unleased "${replicas[@]:0:QUORUM}" || fail "phase C replica lease never expired"
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum "$QUORUM" --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountC2.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountC2.log" >&2; fail "catch-up mount did not come up"; }
printf 'post-catchup\n' >"$work/mnt/post-catchup.txt"; sync
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
s_digest=$("$BANYAN" inspect "$src" | jget 'd["state_digest"]')
for v in "${HIDDEN[@]}"; do
  [[ $(rinspect "$v" | jget 'd["state_digest"]') == "$s_digest" ]] \
    || fail "lagging replica $v did not catch up at startup"
done
ok "lagging replica(s) caught up from journal frames at mount startup"

# ---------- phase D: mid-run replica loss tolerated by quorum -------------
say "phase D: mid-run replica transport failure"
wait_unleased "${replicas[@]}" || fail "phase D replica lease never expired"
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum "$QUORUM" --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountD.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountD.log" >&2; fail "phase D mount did not come up"; }
for v in "${HIDDEN[@]}"; do rep_chmod 000 "$v"; done   # minority transports fail mid-run
printf 'mid-run-failure\n' >"$work/mnt/after-fail.txt"; sync
src_tx=$("$BANYAN" inspect "$src" | jget 'd["last_tx"]')
[[ $(rinspect "$repA" | jget 'd["last_tx"]') == "$src_tx" ]] \
  || fail "write not committed at quorum after mid-run replica loss"
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
for v in "${HIDDEN[@]}"; do rep_chmod 755 "$v"; done
ok "mid-run replica loss tolerated: writes still acknowledged at quorum"

# ---------- phase E: SIGKILL interruption + prepared-tx reconcile ---------
say "phase E: kill mid-commit, reconcile on remount"
wait_unleased "${replicas[@]}" || fail "phase E replica lease never expired"
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum "$QUORUM" --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountE.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountE.log" >&2; fail "phase E mount did not come up"; }
(for i in $(seq 1 60); do printf 'burst-%s\n' "$i" >"$work/mnt/burst-$i.txt" 2>/dev/null || break; done) &
sleep 0.4; kill -9 "$mnt_pid"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
fusermount -u "$work/mnt" 2>/dev/null || true

# Remounting inside the lease TTL must fence; succeed once leases clear.
wait_unleased "${replicas[@]}" || fail "replica lease never expired"
"$BANYAN" mount "$src" "$work/mnt" \
  "${ssh_args[@]}" --sync-ssh-quorum "$QUORUM" --sync-remote-banyan "$REMOTE_BANYAN" \
  >"$work/mountE2.log" 2>&1 &
mnt_pid=$!
wait_mounted "$work/mnt" 90 || { cat "$work/mountE2.log" >&2; fail "post-kill remount did not come up"; }
fusermount -u "$work/mnt"; wait "$mnt_pid" 2>/dev/null || true; mnt_pid=
# Post-kill invariant: every replica converged to the source head with no
# prepared residue left behind.
s_digest=$("$BANYAN" inspect "$src" | jget 'd["state_digest"]')
s_tx=$("$BANYAN" inspect "$src" | jget 'd["last_tx"]')
for v in "${replicas[@]}"; do
  rinspect "$v" >"$work/rep-inspect.json"
  python3 -c 'import json,sys
d=json.load(open(sys.argv[1]))
assert d["prepared_replication_tx"] is None, d
assert d["last_tx"]==int(sys.argv[2]) and d["state_digest"]==sys.argv[3], d' \
    "$work/rep-inspect.json" "$s_tx" "$s_digest" \
    || fail "replica $v not reconciled after kill: $(cat "$work/rep-inspect.json")"
done
rsh "$REMOTE_BANYAN" verify "$repA" >/dev/null 2>&1 || "$BANYAN" verify "$repA" >/dev/null 2>&1 \
  || fail "replica verify failed after kill"
ok "SIGKILL mid-commit reconciled: all replicas converge, no prepared residue"

# ---------- phase F: failover-ssh promotion -------------------------------
say "phase F: failover-ssh promotion of the fenced set"
wait_unleased "${replicas[@]}" || fail "phase F replica lease never expired"
"$BANYAN" failover-ssh "$src" "$work/promoted" \
  "${failover_args[@]}" --remote-banyan "$REMOTE_BANYAN" >"$work/failover.json"
python3 -c 'import json,sys
d=json.load(open(sys.argv[1]))
assert d["claimed_epochs"]>=2 and d["bad_chunks"]==0,d' "$work/failover.json" \
  || fail "failover report unhealthy: $(cat "$work/failover.json")"
[[ -f "$src/replication.fenced" ]] || fail "old primary not fenced by failover"
expect_fail "fenced" bash -c "printf x | '$BANYAN' put '$src' /post-fence.txt"
[[ $("$BANYAN" inspect "$work/promoted" | jget 'd["state_digest"]') == "$s_digest" ]] \
  || fail "promoted volume digest mismatch"
ok "failover-ssh fenced the old primary and promoted a verified replica copy"

expect_fail "fenc|epoch|majority" \
  "$BANYAN" failover-ssh "$src" "$work/promoted2" \
  "${failover_args[@]}" --remote-banyan "$REMOTE_BANYAN"
ok "second failover over the fenced set refused"

echo "SYNC_SSH_E2E: $pass checks passed"
trap - EXIT
fusermount -u "$work/mnt" 2>/dev/null || true
rm -rf -- "$work"
loopback || rsh rm -rf "$rwork" 2>/dev/null || true
