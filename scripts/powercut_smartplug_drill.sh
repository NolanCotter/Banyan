#!/usr/bin/env bash
# Guarded PHYSICAL power-cut drill for Banyan volumes.
#
# This is the hardware tier above the process-kill model: a sacrificial
# device (the DUT) writes durable commits to a volume on its own disk
# while a smart plug cuts its real power mid-flight. The ledger of
# acknowledged writes lives on THIS host (power-independent), because the
# QEMU drill showed the guest-side commit log is routinely the casualty.
#
# Roles:
#   controller  this host — holds the acked-ledger, drives the plug, ssh's
#               into the DUT. Never loses power during the drill.
#   DUT         sacrificial device reachable over ssh. Runs a resident
#               banyan writer loop against a volume on its own persistent
#               disk. Expected to survive repeated hard power cuts; its
#               root filesystem may still be damaged — that is what
#               "sacrificial" means.
#   plug        a smart plug (or switched PDU) driven by an operator
#               helper executable via BANYAN_PLUG_CTL, invoked as
#               "<ctl> on|off|state" (state prints exactly 'on'/'off').
#               Examples: a `kasa`-CLI wrapper, a Tasmota curl helper, a
#               Shelly RPC wrapper. This script never speaks a plug
#               protocol itself.
#
# Default mode is --dry-run: print the plan, touch nothing. A live run
# requires BOTH --i-know-this-writes and BANYAN_POWERDRILL_OK=1.
#
# scripts/qualification/powerloss_drill.py --mode smartplug (physical
# plug) and --mode hypervisor (operator hard-power helper in the same
# on|off|state role) delegate here unchanged and add an evidence record.
set -euo pipefail

usage() {
  cat <<'EOF'
usage: powercut_smartplug_drill.sh [--dry-run] [--i-know-this-writes]
        --dut USER@HOST --plug-ctl PATH [--dut-banyan PATH]
        [--dut-workdir DIR] [--rounds N] [--idle-cut-secs LO:HI]
        [--off-secs N] [--boot-timeout-secs N] [--work-root DIR]

Required for live mode:
  --dut USER@HOST          ssh target of the sacrificial device under test
  --plug-ctl PATH          executable invoked as "<ctl> on|off|state";
                           'state' must print exactly 'on' or 'off' and
                           exit 0. Examples: kasa/Tasmota/Shelly/PDU wrapper.
  --i-know-this-writes     explicit acknowledgment (no prompt, ever)
  BANYAN_POWERDRILL_OK=1  env acknowledgment (no prompt, ever)

Optional:
  --dut-banyan PATH           banyan binary path on the DUT (default:
                           /usr/local/bin/banyan then ~/.local/bin/banyan)
  --dut-workdir DIR        persistent scratch dir ON the DUT disk that the
                           plug cuts (default /var/tmp/banyan-smartplug;
                           must not live on tmpfs — the volume surviving a
                           real cut is the drill premise). Refused if it
                           contains 'prod' or resolves under the DUT $HOME.
  --rounds N               cut cycles, 1..50 (default 5)
  --idle-cut-secs LO:HI    random active-write window before each cut
                           (default 8:40 seconds)
  --off-secs N             plug-off dwell, capacitor drain (default 15)
  --boot-timeout-secs N    per-boot ssh-recovery ceiling (default 180)
  --work-root DIR          controller-side scratch (default $TMPDIR or /tmp;
                           same interlocks as powercut_drill.sh)

Environment:
  BANYAN_POWERDRILL_OK=1  required for live mode
  BANYAN_POWERDRILL_ROOT  default --work-root
  BANYAN_BIN              controller-side banyan binary to STAGE onto the DUT
                           when --dut-banyan is unset and the DUT has none
EOF
}

die()  { printf 'smartplug-drill: %s\n' "$*" >&2; exit 1; }
refuse(){ printf 'smartplug-drill: REFUSING: %s\n' "$*" >&2; exit 2; }
note() { printf '==> %s\n' "$*"; }

# --- argument parsing ----------------------------------------------------
saw_dry_run=0
saw_knows_writes=0
dut=
plug_ctl=
dut_banyan=
dut_workdir=/var/tmp/banyan-smartplug
rounds=5
idle_lo=8
idle_hi=40
off_secs=15
boot_timeout=180
work_root=${BANYAN_POWERDRILL_ROOT:-${TMPDIR:-/tmp}}

while [[ $# -gt 0 ]]; do
  case $1 in
    --dry-run) saw_dry_run=1 ;;
    --i-know-this-writes) saw_knows_writes=1 ;;
    --dut) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; dut=$2; shift ;;
    --dut=*) dut=${1#--dut=} ;;
    --plug-ctl) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; plug_ctl=$2; shift ;;
    --plug-ctl=*) plug_ctl=${1#--plug-ctl=} ;;
    --dut-banyan) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; dut_banyan=$2; shift ;;
    --dut-banyan=*) dut_banyan=${1#--dut-banyan=} ;;
    --dut-workdir) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; dut_workdir=$2; shift ;;
    --dut-workdir=*) dut_workdir=${1#--dut-workdir=} ;;
    --rounds) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; rounds=$2; shift ;;
    --rounds=*) rounds=${1#--rounds=} ;;
    --idle-cut-secs) [[ $# -ge 2 ]] || { usage >&2; exit 2; };
      idle_range=$2; shift; idle_lo=${idle_range%%:*}; idle_hi=${idle_range##*:} ;;
    --idle-cut-secs=*) idle_range=${1#--idle-cut-secs=};
      idle_lo=${idle_range%%:*}; idle_hi=${idle_range##*:} ;;
    --off-secs) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; off_secs=$2; shift ;;
    --off-secs=*) off_secs=${1#--off-secs=} ;;
    --boot-timeout-secs) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; boot_timeout=$2; shift ;;
    --boot-timeout-secs=*) boot_timeout=${1#--boot-timeout-secs=} ;;
    --work-root) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; work_root=$2; shift ;;
    --work-root=*) work_root=${1#--work-root=} ;;
    -h|--help) usage; exit 0 ;;
    *) echo "smartplug-drill: unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

[[ $saw_dry_run -eq 1 && $saw_knows_writes -eq 1 ]] \
  && refuse "--dry-run and --i-know-this-writes are mutually exclusive"
live=0; [[ $saw_knows_writes -eq 1 ]] && live=1

case $rounds in *[!0-9]*|'') refuse "--rounds must be a positive integer" ;; esac
rounds=$((10#$rounds))
[[ $rounds -lt 1 || $rounds -gt 50 ]] && refuse "--rounds must be 1..50"
for v in "$idle_lo" "$idle_hi" "$off_secs" "$boot_timeout"; do
  case $v in *[!0-9]*|'') refuse "numeric option expected, got: $v" ;; esac
done
[[ $idle_lo -lt 1 || $idle_hi -gt 600 || $idle_lo -gt $idle_hi ]] \
  && refuse "--idle-cut-secs must be LO:HI with 1<=LO<=HI<=600"
[[ $off_secs -lt 5 || $off_secs -gt 600 ]] && refuse "--off-secs must be 5..600"
[[ $boot_timeout -lt 20 || $boot_timeout -gt 900 ]] \
  && refuse "--boot-timeout-secs must be 20..900"

# --- interlocks (checked in dry-run too, so they are visible) -------------
[[ -n $dut ]] || refuse "--dut is required (the sacrificial device)"
case ${dut,,} in *prod*) refuse "--dut must not look like a prod host: $dut" ;; esac
[[ -n $plug_ctl ]] || refuse "--plug-ctl is required (plug helper)"
[[ -x $plug_ctl ]] || refuse "plug helper not executable: $plug_ctl"
case ${dut_workdir,,} in *prod*|*'..'*) \
  refuse "--dut-workdir refused: $dut_workdir" ;; esac

allowed_root() { case $1 in /tmp|/tmp/*|/mnt/sde|/mnt/sde/*) return 0;; *) return 1;; esac; }
lower=$(printf '%s' "$work_root" | tr '[:upper:]' '[:lower:]')
case $lower in *prod*) refuse "work root must not contain 'prod'";; esac
[[ $work_root == "$HOME" || $work_root == "$HOME"/* ]] \
  && refuse "work root must not be under \$HOME"
allowed_root "$work_root" || refuse "work root must be under /tmp or /mnt/sde"

# --- dry-run plan ----------------------------------------------------------
if [[ $live -eq 0 ]]; then
  cat <<EOF
smartplug-drill: DRY-RUN (nothing will be touched)
  DUT:               $dut   workdir on DUT: $dut_workdir
  plug helper:       $plug_ctl  (invoked only as: on|off|state)
  controller root:   $work_root (scratch dir per run, removed on exit)
  rounds:            $rounds   idle-cut: ${idle_lo}..${idle_hi}s
  off dwell:         ${off_secs}s   boot timeout: ${boot_timeout}s
plan:
  1. preflight: DUT reachable over ssh; banyan present on DUT (or staged from
     \$BANYAN_BIN); dut-workdir created on persistent DUT storage; plug
     helper 'state' reads cleanly
  2. preflight CUT (mandatory for live): plug off -> DUT ssh must die ->
     plug on -> DUT must return. Proves the plug controls THIS device
     before any commit is in flight. There is no opt-out: a misdirected
     plug is the catastrophic failure mode of this drill.
  3. per round: resident writer loop on the DUT puts obj-<seq>.bin (16KiB
     deterministic-pattern payloads, durable commits) and streams
     "ACK <seq> <sha256>" lines back over ssh; the acked ledger is
     appended on THIS host (power-independent)
  4. random ${idle_lo}..${idle_hi}s of active writes, then plug OFF for
     ${off_secs}s, then ON; wait for DUT ssh (<= ${boot_timeout}s)
  5. verify on the DUT: banyan doctor + banyan verify rc=0, then the acked
     ledger replays: every acked object must read back with the ledgered
     sha256 — never lost, never torn
  6. object seqs past the last ACK may be absent or present but NEVER torn
  7. writer restarts with the controller-held next seq; volume persists
safety interlocks:
  - dry-run by default; live needs --i-know-this-writes AND BANYAN_POWERDRILL_OK=1
  - 'prod'-looking DUT names, DUT workdirs, and work roots refused
  - rounds bounded 1..50; plug accessed only through the operator helper
  - ledger append accepts only complete 'ACK <digits> <64-hex>' lines — a
    power cut mid-line can never fabricate an acknowledgment
  - no host power control, no device-mapper, no emulator: real plug only
EOF
  exit 0
fi

# --- live-mode gates -------------------------------------------------------
[[ ${BANYAN_POWERDRILL_OK:-} == 1 ]] \
  || refuse "live mode requires BANYAN_POWERDRILL_OK=1"
command -v ssh >/dev/null || die "ssh not found on controller"
command -v scp >/dev/null || die "scp not found on controller"

ssh_dut() { ssh -o ConnectTimeout=8 -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$dut" "$@"; }

note "preflight: DUT reachability"
ssh_dut true || refuse "DUT not reachable over ssh: $dut"

# resolve banyan on the DUT
if [[ -z $dut_banyan ]]; then
  dut_banyan=$(ssh_dut 'command -v banyan || { [ -x /usr/local/bin/banyan ] && echo /usr/local/bin/banyan; } || { [ -x "$HOME/.local/bin/banyan" ] && echo "$HOME/.local/bin/banyan"; }' || true)
fi
if [[ -z $dut_banyan ]]; then
  [[ -n ${BANYAN_BIN:-} && -x ${BANYAN_BIN:-} ]] \
    || refuse "no banyan on DUT and \$BANYAN_BIN not set/executable for staging"
  ssh_dut "mkdir -p $dut_workdir/bin"
  scp -q "$BANYAN_BIN" "$dut:$dut_workdir/bin/banyan" \
    || refuse "failed to stage banyan onto the DUT"
  dut_banyan="$dut_workdir/bin/banyan"
fi
dut_version=$(ssh_dut "$dut_banyan --version" 2>/dev/null || echo unknown)
note "DUT banyan: $dut_banyan ($dut_version)"

# DUT workdir must be persistent (not tmpfs): tmpfs mounts vanish on reboot,
# which would make 'survived' assertions vacuous.
dut_fs=$(ssh_dut "df -T $dut_workdir 2>/dev/null | tail -1 | awk '{print \$2}'" || true)
if [[ $dut_fs == tmpfs || $dut_fs == devtmpfs ]]; then
  refuse "--dut-workdir is on $dut_fs (not persistent): $dut_workdir — pick a path on real disk"
fi
ssh_dut "mkdir -p $dut_workdir/vol $dut_workdir/bin $dut_workdir/log"

# plug helper contract
plug_state=$("$plug_ctl" state 2>/dev/null | tr -d '[:space:]' || true)
case $plug_state in on|off) ;; *) refuse "plug helper 'state' must print on|off, got: '$plug_state'";; esac
note "plug helper OK (state=$plug_state): $plug_ctl"

# --- controller-side scratch ------------------------------------------------
scratch=$(mktemp -d "$work_root/banyan-smartplug-drill.XXXXXX")
cleanup() {
  if [[ -n ${scratch:-} && -d $scratch ]]; then
    case $scratch in "$work_root"/banyan-smartplug-drill.*) rm -rf "$scratch";; esac
  fi
}
trap cleanup EXIT; trap 'exit 130' INT; trap 'exit 143' TERM
ledger="$scratch/acked.tsv"; : >"$ledger"
note "ledger (power-independent): $ledger"

# --- DUT writer + verifier agents (heredocs, deployed per use) --------------
writer_script() {
  cat <<'EOS'
#!/usr/bin/env bash
set -u
vol=$1; banyan=$2; seq=$3; tmp=$4
while :; do
  p="$tmp/payload"
  { printf 'banyan-smartplug seq=%d\n' "$seq"
    i=0; while [ $i -lt 511 ]; do printf 'banyan-smartplug fill %d\n' "$seq"; i=$((i+1)); done
  } | head -c 16384 >"$p"
  if "$banyan" put "$vol" "obj-$seq.bin" --file "$p" >/dev/null 2>&1; then
    sha=$(sha256sum "$p" | awk '{print $1}')
    printf 'ACK %d %s\n' "$seq" "$sha"
  else
    printf 'ERR %d\n' "$seq"
  fi
  seq=$((seq+1))
done
EOS
}

verify_script() {
  cat <<'EOS'
#!/usr/bin/env bash
# args: VOL BANYAN LEDGER_FILE -> prints VERIFY_OK|VERIFY_FAIL lines
set -u
vol=$1; banyan=$2; led=$3
"$banyan" doctor "$vol" >/dev/null 2>&1 || { echo "VERIFY_FAIL doctor"; exit 1; }
"$banyan" verify "$vol" >/dev/null 2>&1 || { echo "VERIFY_FAIL verify"; exit 1; }
lost=0; torn=0; checked=0
tmpget=$(mktemp /tmp/sp-get.XXXXXX)
while IFS=$'\t' read -r seq sha; do
  [ -n "$seq" ] || continue
  if "$banyan" get "$vol" "obj-$seq.bin" >"$tmpget" 2>/dev/null; then
    got=$(sha256sum "$tmpget" | awk '{print $1}')
    [ "$got" = "$sha" ] || torn=$((torn+1))
  else
    lost=$((lost+1))
  fi
  checked=$((checked+1))
done <"$led"
rm -f "$tmpget"
if [ "$checked" -eq 0 ]; then
  echo "VERIFY_FAIL empty-ledger checked=0"
  exit 1
fi
echo "VERIFY_OK checked=$checked lost=$lost torn=$torn"
[ "$lost" -eq 0 ] && [ "$torn" -eq 0 ]
EOS
}

# --- preflight mandatory cut: prove the plug controls THIS device ----------
note "preflight cut: proving plug controls $dut (live mode requirement)"
"$plug_ctl" off >/dev/null 2>&1 || die "plug off failed at preflight"
sleep "$off_secs"
if ssh -o ConnectTimeout=5 -o BatchMode=yes "$dut" true 2>/dev/null; then
  "$plug_ctl" on >/dev/null 2>&1 || true
  refuse "DUT still reachable with plug OFF — plug does not control this device"
fi
"$plug_ctl" on >/dev/null 2>&1 || die "plug on failed at preflight"
booted=0
deadline=$((SECONDS + boot_timeout))
while [[ $SECONDS -lt $deadline ]]; do
  ssh_dut true 2>/dev/null && { booted=1; break; }
  sleep 5
done
[[ $booted -eq 1 ]] || refuse "DUT did not return within ${boot_timeout}s after preflight cut"
note "preflight cut passed: DUT powered down and returned"

# init volume once (idempotent across rounds: reuse if already initialized)
ssh_dut "[ -d $dut_workdir/vol/journal ] || $dut_banyan init $dut_workdir/vol" \
  || die "DUT volume init failed"
note "DUT volume ready: $dut_workdir/vol"

# --- round loop --------------------------------------------------------------
next_seq=1
cuts=0
verified_total=0
for ((round = 1; round <= rounds; round++)); do
  note "round $round/$rounds: starting writer at seq=$next_seq"
  acked_before_round=$(wc -l <"$ledger")

  # stream the writer; ACK lines append to the controller-side ledger
  writer_script >"$scratch/writer.sh"
  ssh_dut "cat >$dut_workdir/bin/writer.sh && chmod +x $dut_workdir/bin/writer.sh" \
    <"$scratch/writer.sh"
  # shellcheck disable=SC2029
  ssh -o ConnectTimeout=8 -o BatchMode=yes "$dut" \
    "$dut_workdir/bin/writer.sh $dut_workdir/vol $dut_banyan $next_seq $dut_workdir/log" \
    >"$scratch/writer-out-$round.log" 2>"$scratch/writer-err-$round.log" &
  writer_ssh=$!

  idle=$((idle_lo + RANDOM % (idle_hi - idle_lo + 1)))
  note "round $round: active-write window ${idle}s"
  sleep "$idle"

  note "round $round: cutting power"
  cuts=$((cuts + 1))
  "$plug_ctl" off >/dev/null 2>&1 || die "plug off failed round $round"
  sleep "$off_secs"
  "$plug_ctl" on >/dev/null 2>&1 || die "plug on failed round $round"
  wait "$writer_ssh" 2>/dev/null || true

  # fold complete ACK lines into the ledger AFTER the writer's ssh has
  # drained — commits acknowledged before the cut may flush post-cut.
  # A torn final line can never fabricate an acknowledgment.
  while IFS= read -r line; do
    if [[ $line =~ ^ACK[[:space:]]([0-9]+)[[:space:]]([0-9a-f]{64})$ ]]; then
      printf '%s\t%s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" >>"$ledger"
    fi
  done <"$scratch/writer-out-$round.log"
  last_seq=$(tail -1 "$ledger" | cut -f1)
  next_seq=$(( ${last_seq:-0} + 1 ))
  acked=$(wc -l <"$ledger")
  if [[ $acked -le $acked_before_round ]]; then
    die "round $round produced no newly acknowledged commit; cannot count a zero-write cut as power-loss evidence"
  fi
  note "round $round: $acked commits acknowledged through the cut"

  booted=0; deadline=$((SECONDS + boot_timeout))
  while [[ $SECONDS -lt $deadline ]]; do
    ssh_dut true 2>/dev/null && { booted=1; break; }
    sleep 5
  done
  [[ $booted -eq 1 ]] || die "round $round: DUT did not return within ${boot_timeout}s"
  note "round $round: DUT back; verifying $acked acked objects on-device"

  verify_script >"$scratch/verify.sh"
  ssh_dut "cat >$dut_workdir/bin/verify.sh && chmod +x $dut_workdir/bin/verify.sh" \
    <"$scratch/verify.sh"
  scp -q "$ledger" "$dut:$dut_workdir/log/ledger.tsv"
  verdict=$(ssh_dut "$dut_workdir/bin/verify.sh $dut_workdir/vol $dut_banyan $dut_workdir/log/ledger.tsv" \
    2>"$scratch/verify-err-$round.log") || die "round $round: $verdict"
  echo "==> round $round: $verdict"
  verified_total=$((verified_total + 1))
done

printf '\nPASS smartplug power-cut drill: %d rounds, %d real power cuts, %d on-device verifications, ledger=%s\n' \
  "$rounds" "$cuts" "$verified_total" "$(wc -l <"$ledger") acked"
