#!/usr/bin/env bash
# Guarded power-cut drill for Banyan volumes (process-kill model only).
#
# Default mode is --dry-run: print the plan, touch nothing. A live run
# writes only to a fresh scratch volume under /tmp or /mnt/sde, arms the
# existing BANYAN_VOLUME_FAULT durable-boundary hooks so the writer
# process dies (exit 137, the kill -9 stand-in) at a randomized commit
# point, then reopens with `banyan doctor` / `banyan verify` and asserts that
# every acknowledged write survives byte-identical. This version never
# exercises host power control; the modeled power-cut transform is only
# ever delegated to an operator-supplied helper (see
# BANYAN_POWERDRILL_TRANSFORM_CMD) -- the script never edits volume
# files itself.
#
# For a unified evidence record across power-loss tiers, drive this
# script via scripts/qualification/powerloss_drill.py --mode process-kill
# (it delegates here unchanged and records prerequisites + outcome).
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)

usage() {
  cat <<'EOF'
usage: powercut_drill.sh [--dry-run] [--i-know-this-writes]
                         [--rounds N] [--work-root DIR]

Default (and --dry-run): print the drill plan and touch nothing.
Live mode requires BOTH --i-know-this-writes and BANYAN_POWERDRILL_OK=1
in the environment (that env var is the acknowledgment; there is no
interactive prompt). Live writes go only to a fresh scratch directory
created per run under --work-root (default $BANYAN_POWERDRILL_ROOT or
${TMPDIR:-/tmp}), which must resolve under /tmp or /mnt/sde and must not
contain "prod". The scratch directory is removed on exit.

Environment:
  BANYAN_POWERDRILL_OK=1          required for live mode
  BANYAN_POWERDRILL_ROOT=DIR      default --work-root
  BANYAN_POWERDRILL_TRANSFORM_CMD optional executable helper invoked as
                                   "helper VOLUME FAULT_POINT" after a
                                   faulted writer dies, before reopening;
                                   unset means the transform step is
                                   skipped (process-kill baseline only)
  BANYAN_BIN=PATH                 banyan binary (else PATH, else
                                   ./target/release/banyan in this repo)
EOF
}

die() {
  printf 'powercut_drill: %s\n' "$*" >&2
  exit 1
}

refuse() {
  printf 'powercut_drill: REFUSING: %s\n' "$*" >&2
  exit 2
}

note() {
  printf '==> %s\n' "$*"
}

# --- argument parsing ---------------------------------------------------
# Default is dry-run. --dry-run and --i-know-this-writes are mutually
# exclusive; naming both is a refusal, not a silent mode flip.

saw_dry_run=0
saw_knows_writes=0
rounds=5
work_root=${BANYAN_POWERDRILL_ROOT:-${TMPDIR:-/tmp}}

while [[ $# -gt 0 ]]; do
  case $1 in
    --dry-run)
      saw_dry_run=1
      ;;
    --i-know-this-writes)
      saw_knows_writes=1
      ;;
    --rounds)
      [[ $# -ge 2 ]] || { usage >&2; exit 2; }
      rounds=$2
      shift
      ;;
    --rounds=*)
      rounds=${1#--rounds=}
      ;;
    --work-root)
      [[ $# -ge 2 ]] || { usage >&2; exit 2; }
      work_root=$2
      shift
      ;;
    --work-root=*)
      work_root=${1#--work-root=}
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "powercut_drill: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if [[ $saw_dry_run -eq 1 && $saw_knows_writes -eq 1 ]]; then
  refuse "--dry-run and --i-know-this-writes are mutually exclusive"
fi

live=0
if [[ $saw_knows_writes -eq 1 ]]; then
  live=1
fi

case $rounds in
  *[!0-9]*|'')
    refuse "--rounds must be a positive integer, got: $rounds"
    ;;
esac
rounds=$((10#$rounds))
if [[ $rounds -lt 1 || $rounds -gt 50 ]]; then
  refuse "--rounds must be between 1 and 50, got: $rounds"
fi

# --- safety interlock: work-root path -----------------------------------
# The root must be absolute, must not be under $HOME (~/ included), must
# not contain "prod" (case-insensitive), and must resolve under /tmp or
# /mnt/sde. Checked in dry-run too, so the interlock is visible there.

allowed_root() {
  local candidate=$1
  case $candidate in
    /tmp|/tmp/*|/mnt/sde|/mnt/sde/*)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

validate_work_root() {
  local root=$1 lower canonical
  [[ -n $root ]] || refuse "empty --work-root"
  case $root in
    '~'*|~)
      refuse "work root must not be a home-relative path: $root"
      ;;
  esac
  if [[ -n ${HOME:-} ]]; then
    case $root in
      "$HOME"|"$HOME"/*)
        refuse "work root must not be under \$HOME: $root"
        ;;
    esac
  fi
  case $root in
    */../*|*/..)
      refuse "work root must not contain '..': $root"
      ;;
  esac
  lower=$(printf '%s' "$root" | tr '[:upper:]' '[:lower:]')
  case $lower in
    *prod*)
      refuse "work root must not contain 'prod': $root"
      ;;
  esac
  allowed_root "$root" \
    || refuse "work root must be under /tmp or /mnt/sde: $root"
  if [[ -d $root ]]; then
    canonical=$(cd -- "$root" && pwd -P)
    lower=$(printf '%s' "$canonical" | tr '[:upper:]' '[:lower:]')
    case $lower in
      *prod*)
        refuse "resolved work root must not contain 'prod': $canonical"
        ;;
    esac
    allowed_root "$canonical" \
      || refuse "resolved work root must be under /tmp or /mnt/sde: $canonical"
    work_root_resolved=$canonical
  else
    work_root_resolved=$root
    if [[ $live -eq 1 ]]; then
      refuse "work root is not an existing directory: $root"
    fi
    note "work root does not exist yet (dry-run only): $root"
  fi
}
work_root_resolved=
validate_work_root "$work_root"

# --- banyan binary resolution ----------------------------------------------
# Order: $BANYAN_BIN, then PATH, then ./target/release/banyan in this repo.
# A set-but-not-executable BANYAN_BIN is a refusal, never a silent
# fallback to a different binary.

banyan_bin=
if [[ -n ${BANYAN_BIN:-} ]]; then
  [[ -x $BANYAN_BIN ]] \
    || refuse "BANYAN_BIN is set but not executable: $BANYAN_BIN"
  banyan_bin=$BANYAN_BIN
elif command -v banyan >/dev/null 2>&1; then
  banyan_bin=$(command -v banyan)
elif [[ -x $repo/target/release/banyan ]]; then
  banyan_bin=$repo/target/release/banyan
fi

banyan_version=
if [[ -n $banyan_bin ]]; then
  banyan_version=$("$banyan_bin" --version 2>/dev/null || printf 'unknown')
fi

# Durable commit boundaries on the `banyan put` path (src/volume.rs
# volume_fault call sites). A fault-armed put that exits 0 never
# reached its point and is treated as an acknowledged write.
fault_points=(
  commit-slab-written
  commit-slab-synced
  commit-journal-written
  commit-journal-synced
)

transform_cmd=${BANYAN_POWERDRILL_TRANSFORM_CMD:-}

# --- dry-run plan ---------------------------------------------------------

print_plan() {
  echo "powercut_drill: DRY-RUN (default mode; nothing will be touched)"
  echo "  mode:              dry-run"
  if [[ $saw_knows_writes -eq 1 ]]; then
    echo "  live requested:    yes (--i-know-this-writes given)"
  else
    echo "  live requested:    no"
  fi
  echo "  env gate:          BANYAN_POWERDRILL_OK=${BANYAN_POWERDRILL_OK:-<unset>} (live requires exactly 1)"
  echo "  banyan binary:        ${banyan_bin:-<not found>}"
  echo "  banyan version:       ${banyan_version:-<unknown>}"
  echo "  binary order:      \$BANYAN_BIN, then PATH, then $repo/target/release/banyan"
  echo "  work root:         $work_root_resolved"
  echo "  scratch (per run): $work_root_resolved/banyan-powercut-drill.XXXXXX (fresh, removed on exit)"
  echo "  rounds:            $rounds"
  echo "  fault points:      ${fault_points[*]}"
  if [[ -n $transform_cmd ]]; then
    echo "  power-cut transform: $transform_cmd VOLUME FAULT_POINT (operator-supplied helper)"
  else
    echo "  power-cut transform: SKIPPED (no helper via BANYAN_POWERDRILL_TRANSFORM_CMD; process-kill baseline only)"
  fi
  echo "plan:"
  echo "  1. refuse live mode unless BANYAN_POWERDRILL_OK=1 and --i-know-this-writes (no prompt, ever)"
  echo "  2. refuse unless resolved work root is under /tmp or /mnt/sde, not under \$HOME, contains no 'prod'"
  echo "  3. probe banyan subcommands: init put get doctor verify (real CLI help forms)"
  echo "  4. mktemp -d fresh scratch dir under the work root; trap removes it on exit"
  echo "  5. banyan init scratch/vol; banyan put seed.txt (no fault env); record it as acknowledged"
  echo "  6. per round: pick a fault point at random; BANYAN_VOLUME_FAULT=<point>"
  echo "     BANYAN_VOLUME_FAULT_N=1 banyan put vol inflight-<round>.txt --file <64KiB payload>"
  echo "     (never --relaxed: the durable commit path is what is being drilled)"
  echo "     exit 0   -> point not reached; the write is acknowledged and ledgered"
  echo "     exit 137 -> writer hard-killed at the boundary; the write is NOT acknowledged"
  echo "     other    -> drill fails"
  echo "  7. on exit 137 only: run the operator transform helper if one is configured;"
  echo "     the script itself never truncates, renames, or edits volume files"
  echo "  8. reopen the volume: banyan doctor (must exit 0) and banyan verify (must exit 0)"
  echo "  9. assert every acknowledged write still reads back byte-identical (banyan get + cmp)"
  echo " 10. assert a killed in-flight write is either cleanly absent or byte-identical, never torn"
  echo " 11. repeat; print PASS with round/killed/acknowledged counts; scratch is removed"
  echo "safety interlocks:"
  echo "  - dry-run by default; live needs --i-know-this-writes AND BANYAN_POWERDRILL_OK=1"
  echo "  - both mode flags together: refusal"
  echo "  - work root resolved under /tmp or /mnt/sde only; \$HOME, ~/, '..', and any 'prod' refused"
  echo "  - fault env is stripped (env -u) from every non-faulted banyan call"
  echo "  - no host power control, no device-mapper, no emulator launch: process kill + reopen only"
  echo "  - scratch dir is created fresh per run and removed on exit (trap-guarded rm -rf)"
  echo "  - rounds bounded to 1..50; fixed 64KiB synthetic payloads; logs stay inside the scratch dir"
}

if [[ $live -eq 0 ]]; then
  print_plan
  exit 0
fi

# --- live-mode gates (re-checked after the dry-run exit) ------------------

[[ ${BANYAN_POWERDRILL_OK:-} == 1 ]] \
  || refuse "live mode requires BANYAN_POWERDRILL_OK=1 (set it explicitly; there is no prompt)"
[[ $saw_knows_writes -eq 1 ]] \
  || refuse "live mode requires --i-know-this-writes"
[[ -n $banyan_bin && -x $banyan_bin ]] \
  || refuse "no usable banyan binary (\$BANYAN_BIN, PATH, $repo/target/release/banyan)"
if [[ -n $transform_cmd && ! -x $transform_cmd ]]; then
  refuse "BANYAN_POWERDRILL_TRANSFORM_CMD is set but not executable: $transform_cmd"
fi

# Probe the real CLI forms before creating anything.
for sub in init put get doctor verify; do
  "$banyan_bin" "$sub" --help >/dev/null 2>&1 \
    || refuse "banyan subcommand not available in expected form: $sub --help"
done

note "live drill: banyan=$banyan_bin ($banyan_version) rounds=$rounds root=$work_root_resolved"

scratch=
cleanup_scratch() {
  if [[ -n ${scratch:-} && -d $scratch ]]; then
    case $scratch in
      "$work_root_resolved"/banyan-powercut-drill.*)
        rm -rf -- "$scratch"
        ;;
      *)
        printf 'powercut_drill: refusing to remove unexpected path: %s\n' "$scratch" >&2
        ;;
    esac
  fi
}
trap cleanup_scratch EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

scratch=$(mktemp -d "$work_root_resolved/banyan-powercut-drill.XXXXXX")
allowed_root "$scratch" \
  || refuse "scratch dir escaped the allowed roots: $scratch"
case $scratch in
  "$work_root_resolved"/banyan-powercut-drill.*)
    ;;
  *)
    refuse "scratch dir does not match the expected pattern: $scratch"
    ;;
esac

log_dir="$scratch/logs"
mkdir -p -- "$log_dir"
vol="$scratch/vol"
ledger="$log_dir/acked.tsv"
: >"$ledger"
get_out="$log_dir/get.out"

# banyan without any inherited fault env: baseline and reopen calls must
# never be killable by an operator-exported BANYAN_VOLUME_FAULT.
banyan_plain() {
  env -u BANYAN_VOLUME_FAULT -u BANYAN_VOLUME_FAULT_N "$banyan_bin" "$@"
}

pass=0
ok() {
  pass=$((pass + 1))
  printf 'PASS %s\n' "$*"
}
fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

# assert_acked: every ledgered (acknowledged) write must read back
# byte-identical after reopening.
assert_acked() {
  local vpath payload
  [[ -s $ledger ]] || fail "acknowledged-write ledger is empty"
  while IFS=$'\t' read -r vpath payload; do
    [[ -n $vpath ]] || continue
    banyan_plain get "$vol" "$vpath" >"$get_out" 2>"$log_dir/get.err" \
      || fail "acknowledged write lost after reopen: $vpath ($(head -1 "$log_dir/get.err"))"
    cmp -- "$payload" "$get_out" \
      || fail "acknowledged write corrupt after reopen: $vpath"
  done <"$ledger"
}

# check_volume <label>: doctor + verify must both exit 0 on the
# reopened volume, and all acknowledged writes must survive.
check_volume() {
  local label=$1
  banyan_plain doctor "$vol" >"$log_dir/doctor-$label.log" 2>&1 \
    || fail "doctor unhealthy after $label (see scratch log doctor-$label.log)"
  banyan_plain verify "$vol" >"$log_dir/verify-$label.log" 2>&1 \
    || fail "verify failed after $label (see scratch log verify-$label.log)"
  assert_acked
}

make_payload() {
  local round=$1 out=$2
  if command -v python3 >/dev/null 2>&1; then
    python3 -c '
import sys
round_no = int(sys.argv[1])
out = sys.stdout.buffer
chunk = b"banyan-powercut-drill round=%d\n" % round_no
data = (chunk * (65536 // len(chunk) + 1))[:65536]
out.write(data)
' "$round" >"$out"
  else
    head -c 65536 /dev/zero | tr '\0' 'x' >"$out"
  fi
  [[ $(wc -c <"$out") -eq 65536 ]] || fail "payload generation failed: $out"
}

note "init scratch volume: $vol"
banyan_plain init "$vol" >"$log_dir/init.log" 2>&1 \
  || fail "banyan init failed (see scratch log init.log)"

printf 'banyan-powercut-drill seed (acknowledged before any fault)\n' \
  >"$log_dir/seed.payload"
banyan_plain put "$vol" seed.txt --file "$log_dir/seed.payload" \
  >"$log_dir/put-seed.log" 2>&1 \
  || fail "seed put failed (see scratch log put-seed.log)"
printf 'seed.txt\t%s\n' "$log_dir/seed.payload" >>"$ledger"
check_volume seed
ok "seed acknowledged write survives doctor+verify"

killed=0
acked_fault_rounds=0
absent_inflight=0
present_inflight=0

for ((round = 1; round <= rounds; round++)); do
  point=${fault_points[$((RANDOM % ${#fault_points[@]}))]}
  vpath="inflight-$round.txt"
  payload="$log_dir/payload-$round.bin"
  make_payload "$round" "$payload"
  note "round $round/$rounds: fault point $point"

  rc=0
  BANYAN_VOLUME_FAULT=$point BANYAN_VOLUME_FAULT_N=1 \
    "$banyan_bin" put "$vol" "$vpath" --file "$payload" \
    >"$log_dir/put-$round.log" 2>&1 || rc=$?

  if [[ $rc -eq 0 ]]; then
    # The point was not reached on this path; the commit completed
    # and is therefore acknowledged.
    printf '%s\t%s\n' "$vpath" "$payload" >>"$ledger"
    acked_fault_rounds=$((acked_fault_rounds + 1))
    ok "round $round: point $point not reached, write acknowledged"
  elif [[ $rc -eq 137 ]]; then
    killed=$((killed + 1))
    ok "round $round: writer hard-killed at $point (exit 137), write not acknowledged"
    if [[ -n $transform_cmd ]]; then
      "$transform_cmd" "$vol" "$point" \
        >"$log_dir/transform-$round.log" 2>&1 \
        || fail "transform helper failed at round $round (see scratch log transform-$round.log)"
      ok "round $round: modeled power-cut transform applied via operator helper"
    else
      printf 'NOTE round %s: no transform helper configured; process-kill baseline only\n' \
        "$round"
    fi
  else
    fail "round $round: fault-armed put exited $rc (expected 0 or 137); see scratch log put-$round.log"
  fi

  check_volume "round-$round"

  if [[ $rc -eq 137 ]]; then
    if banyan_plain get "$vol" "$vpath" >"$get_out" 2>/dev/null; then
      cmp -- "$payload" "$get_out" \
        || fail "round $round: killed in-flight write is present but torn/corrupt: $vpath"
      present_inflight=$((present_inflight + 1))
      ok "round $round: killed write fully present (byte-identical)"
    else
      absent_inflight=$((absent_inflight + 1))
      ok "round $round: killed write cleanly absent (never partially visible)"
    fi
  fi
done

check_volume final
printf '\nPASS powercut drill: %d rounds, %d hard-killed, %d fault-round acks, %d absent-inflight, %d present-inflight, %d checks\n' \
  "$rounds" "$killed" "$acked_fault_rounds" "$absent_inflight" \
  "$present_inflight" "$pass"
note "scratch dir removed on exit: $scratch"
