#!/usr/bin/env bash
# renewal_hold_e2e.sh — bounded long-hold lease-renewal exercise.
#
# A 3-replica --sync-ssh quorum mount holds and renews its writer lease
# continuously for HOLD_SECONDS under light periodic write load. Every
# SAMPLE_SECONDS the script appends one TSV line to $work/renewal.log:
#   iso_ts elapsed_s src_tx repA_exp repB_exp repC_exp repA_tx repB_tx repC_tx
# (expiry = replication_lease_expires_unix_ms - now_ms; renewals every
# ~20s against a 60s TTL keep it in the ~35-60s band). At CUT_AT seconds
# one member's transport is cut for CUT_SECONDS via the per-%h relay ctl
# then restored, so the log also captures that member's lease decaying
# and its rejoin. The log is append-only: if this script or the session
# dies, every sample up to the kill survives; --resume <workdir> reuses
# an existing mount or remounts the same volume set and keeps appending.
#
# Requires: fusermount, python3, with_test_sshd.sh wrapping the call.
# Env: BANYAN (primary binary), HOLD_SECONDS (default 10800),
#      SAMPLE_SECONDS (60), WRITE_EVERY (60), CUT_AT (1800),
#      CUT_SECONDS (300), RESUME (<workdir>).
set -uo pipefail

BANYAN="${BANYAN:-$HOME/.local/bin/banyan}"
HOLD_SECONDS="${HOLD_SECONDS:-10800}"
SAMPLE_SECONDS="${SAMPLE_SECONDS:-60}"
WRITE_EVERY="${WRITE_EVERY:-60}"
CUT_AT="${CUT_AT:-1800}"
CUT_SECONDS="${CUT_SECONDS:-300}"
RESUME="${RESUME:-}"
HERE=$(cd "$(dirname "$0")" && pwd)

say() { echo "[$(date -u +%H:%M:%S)] $*"; }

jexp() { # jexp <path> -> "<expiry_ms-now_ms> <tx> <epoch>" or "? ? ?"
  "$BANYAN" inspect "$1" 2>/dev/null | python3 -c '
import json, sys, time
try:
    d = json.load(sys.stdin)
    exp = d.get("replication_lease_expires_unix_ms")
    out = "%d %s %s" % ((exp - time.time() * 1000) if exp else -1,
                      d.get("last_tx", "?"), d.get("replication_lease_epoch", "?"))
    print(out)
except Exception:
    print("? ? ?")
'
}

if [[ -n "$RESUME" ]]; then
  work="$RESUME"
  [[ -d $work && -f $work/state.env ]] || { echo "resume dir missing state.env" >&2; exit 2; }
  # shellcheck disable=SC1090
  . "$work/state.env"
else
  work=$(mktemp -d /tmp/banyan-renewal-hold.XXXX)
fi
mnt="$work/mnt"; src="$work/src"
repA="$work/repA"; repB="$work/repB"; repC="$work/repC"
export BANYAN_TEST_SSH_PROXY_COMMAND="python3 $HERE/ssh_delay_relay.py --ctl $work/ctl.%h --log $work/relay.log"
log="$work/renewal.log"

mount_set() {
  "$BANYAN" mount "$src" "$mnt" \
    --sync-ssh "localhost:$repA" --sync-ssh "localhost:$repB" \
    --sync-ssh "nolan@127.0.0.1:$repC" \
    --sync-ssh-quorum 2 --sync-remote-banyan "$BANYAN" \
    >>"$work/mount.log" 2>&1 &
  mpid=$!
  for _ in $(seq 90); do mountpoint -q "$mnt" && return 0; sleep 1; done
  return 1
}

if [[ ! -f "$work/state.env" ]]; then
  say "init work=$work"
  "$BANYAN" init "$src" >/dev/null
  mkdir -p "$mnt"
  printf 'seed\n' > "$work/seed.bin"
  "$BANYAN" put "$src" seed0 --file "$work/seed.bin" >/dev/null
  cp -a "$src" "$repA"; cp -a "$src" "$repB"; cp -a "$src" "$repC"
  mount_set || { cat "$work/mount.log" >&2; exit 1; }
  cat > "$work/state.env" <<EOF
work=$work
start_epoch=$(date +%s)
EOF
  printf 'iso_ts\telapsed_s\tsrc_tx\trepA_exp\trepB_exp\trepC_exp\trepA_tx\trepB_tx\trepC_tx\n' > "$log"
else
  say "resume work=$work"
  mountpoint -q "$mnt" || { mount_set || { cat "$work/mount.log" >&2; exit 1; }; }
fi

start_epoch=${start_epoch:-$(date +%s)}
say "hold start elapsed=$(( $(date +%s) - start_epoch ))s target=${HOLD_SECONDS}s log=$log"
cut_done=0; last_write=0; late_samples=0
while :; do
  now=$(date +%s); elapsed=$(( now - start_epoch ))
  (( elapsed >= HOLD_SECONDS )) && break
  if (( now - last_write >= WRITE_EVERY )); then
    echo "hb-$elapsed" > "$mnt/hb-$elapsed.txt" 2>/dev/null \
      || say "write at ${elapsed}s failed (fenced or unmounted)"
    last_write=$now
  fi
  if (( cut_done == 0 && elapsed >= CUT_AT )); then
    echo cut > "$work/ctl.127.0.0.1"; cut_done=1
    say "repC transport CUT at ${elapsed}s for ${CUT_SECONDS}s"
    cut_end=$(( now + CUT_SECONDS ))
  fi
  if (( cut_done == 1 && now >= cut_end )); then
    echo clear > "$work/ctl.127.0.0.1"; cut_done=2
    say "repC transport RESTORED at ${elapsed}s"
  fi
  read -r eA tA _ <<<"$(jexp "$repA")"
  read -r eB tB _ <<<"$(jexp "$repB")"
  read -r eC tC _ <<<"$(jexp "$repC")"
  stx=$("$BANYAN" inspect "$src" 2>/dev/null | python3 -c 'import json,sys;print(json.load(sys.stdin).get("last_tx","?"))' 2>/dev/null || echo "?")
  printf '%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$elapsed" "$stx" "$eA" "$eB" "$eC" "$tA" "$tB" "$tC" >> "$log"
  for e in "$eA" "$eB"; do
    [[ $e =~ ^-?[0-9]+$ ]] && (( e >= 0 && e < 30000 )) && { late_samples=$((late_samples + 1)); say "LATE renewal: member expiry margin ${e}ms at ${elapsed}s"; }
  done
  sleep "$SAMPLE_SECONDS"
done

say "hold complete ${HOLD_SECONDS}s — final inspection"
s=$("$BANYAN" inspect "$src" | python3 -c 'import json,sys;d=json.load(sys.stdin);print(d["last_tx"],d["state_digest"][:16])')
a=$("$BANYAN" inspect "$repA" | python3 -c 'import json,sys;d=json.load(sys.stdin);print(d["last_tx"],d["state_digest"][:16])')
b=$("$BANYAN" inspect "$repB" | python3 -c 'import json,sys;d=json.load(sys.stdin);print(d["last_tx"],d["state_digest"][:16])')
c=$("$BANYAN" inspect "$repC" | python3 -c 'import json,sys;d=json.load(sys.stdin);print(d["last_tx"],d["state_digest"][:16])')
echo "FINAL src=$s repA=$a repB=$b repC=$c" | tee -a "$log"
fusermount -u "$mnt" 2>/dev/null; wait ${mpid:-0} 2>/dev/null
echo "WORKDIR=$work"
[[ $a == "$s" && $b == "$s" && $c == "$s" ]] && { echo "RENEWAL-HOLD: PASS (late_samples=$late_samples)"; exit 0; }
echo "RENEWAL-HOLD: FAIL (diverged final state)"; exit 1
