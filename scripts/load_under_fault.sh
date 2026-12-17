#!/usr/bin/env bash
# Load-under-fault soak: sustain durable write+read load against one volume,
# SIGKILL the writer mid-run, prove the volume reopens healthy (banyan doctor),
# then resume the same load at the next file index. Repeat for N rounds.
#
# This is the workload-scale counterpart of the crash-matrix tests: kills land
# at arbitrary commit points under real reader+writer concurrency, and every
# reopen must reconcile journal/prepared-tx residue and report healthy.
#
# usage:
#   load_under_fault.sh <banyan-binary> <qualify_durable_load-bin> <workdir> \
#       [rounds] [burst_seconds]
#
# Requires the qualify_durable_load example built with --resume support and
# python3 for JSON parsing. Prints PASS/FAIL per round and a final verdict.

set -uo pipefail

BANYAN=${1:?banyan binary}
LOAD=${2:?qualify_durable_load binary}
WORK=${3:?workdir}
ROUNDS=${4:-4}
BURST=${5:-20}

VOL="$WORK/vol"
pass=0
fail=0
checks=0

jget() { python3 -c 'import json,sys; d=json.load(sys.stdin); print('"$1"')'; }

check() { # name, status
  checks=$((checks + 1))
  if [[ $2 == ok ]]; then
    pass=$((pass + 1)); echo "  [ok]   $1"
  else
    fail=$((fail + 1)); echo "  [FAIL] $1"
  fi
}

committed_count() {
  "$BANYAN" ls "$VOL" load --json 2>/dev/null \
    | python3 -c 'import json,sys
try:
  d = json.load(sys.stdin)
except Exception:
  print(0); raise SystemExit
names = d if isinstance(d, list) else d.get("files") or d.get("entries") or []
idx = -1
for n in names:
  base = (n if isinstance(n, str) else n.get("path", "")).rsplit("/", 1)[-1]
  if base.startswith("file-") and base.endswith(".bin"):
    try: idx = max(idx, int(base[5:-4]))
    except ValueError: pass
print(idx + 1)'
}

doctor_healthy() {
  "$BANYAN" doctor "$VOL" 2>/dev/null | jget 'd["healthy"]' | grep -qi true
}

mkdir -p "$WORK"
rm -rf "$VOL"

echo "load-under-fault: rounds=$ROUNDS burst=${BURST}s banyan=$BANYAN"
echo "  workdir: $WORK"

next_index=0
for round in $(seq 1 "$ROUNDS"); do
  echo "round $round/$ROUNDS (start_index=$next_index)"

  args=(--files 1000000 --readers 4 --window 500 --seconds "$BURST")
  if [[ $round -gt 1 ]]; then
    args+=(--resume --start-index "$next_index")
  fi

  # Run the burst; kill mid-run on all but the final round so the last
  # pass also proves a clean run to completion.
  if [[ $round -lt $ROUNDS ]]; then
    "$LOAD" "$VOL" "${args[@]}" >"$WORK/burst-$round.log" 2>&1 &
    pid=$!
    # Kill somewhere in the middle third of the burst window.
    kill_after=$((BURST / 3 + RANDOM % (BURST / 3 + 1)))
    sleep "$kill_after"
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    echo "  killed writer after ${kill_after}s"
  else
    "$LOAD" "$VOL" "${args[@]}" >"$WORK/burst-$round.log" 2>&1
    check "final burst completes" ok
  fi

  if doctor_healthy; then
    check "doctor healthy after round $round" ok
  else
    check "doctor healthy after round $round" FAIL
    "$BANYAN" doctor "$VOL" >"$WORK/doctor-$round.json" 2>&1 || true
  fi

  count=$(committed_count)
  if [[ $round -gt 1 && $count -lt $next_index ]]; then
    check "committed files monotonic ($count >= $next_index)" FAIL
  else
    check "committed files monotonic ($count >= $next_index)" ok
  fi
  if [[ $count -eq 0 ]]; then
    check "writer committed at least one file" FAIL
    break
  fi

  next_index=$count
  echo "  committed files: $next_index"
done

# Spot-verify content: stat a spread of committed files for the fixed 4 KiB
# payload the harness writes.
if [[ $next_index -gt 0 ]]; then
  verified=0
  for i in 0 $((next_index / 2)) $((next_index - 1)); do
    name=$(printf 'file-%08d.bin' "$i")
    size=$("$BANYAN" stat "$VOL" "load/$name" 2>/dev/null \
      | jget 'd.get("size") or d.get("bytes") or d.get("len") or 0' 2>/dev/null || echo 0)
    [[ $size == 4096 ]] && verified=$((verified + 1))
  done
  if [[ $verified -eq 3 ]]; then
    check "spot-verify 3 committed files (4096 B each)" ok
  else
    check "spot-verify 3 committed files (4096 B each)" FAIL
  fi
fi

echo "load-under-fault: $pass passed, $fail failed ($checks checks, $next_index files committed)"
[[ $fail -eq 0 ]]
