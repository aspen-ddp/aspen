#!/usr/bin/env bash
# Checks that the kernel's TCMU target passes ALUA commands (REPORT TARGET PORT GROUPS, SET TARGET PORT GROUPS) through
# to amoeba-disk serve. Run as root after setup.sh, against a running server. The disk may be mounted but should be
# idle: nothing is written to it. Puts the LUN in a new port group, aspen_check, sends each command COUNT times, and
# reads the device's uio event counter, which the kernel raises once for each command it queues to the server. What the
# server answers does not matter. Two controls show that the counter can be trusted: TEST UNIT READY, which the kernel
# passes through, must raise it by COUNT, and REPORT LUNS, which the kernel answers itself, must not. Then reads one
# block with O_DIRECT, to show that the kernel does not reject I/O in a group at its default state. On exit, however it
# ends, the LUN goes back to default_tg_pt_gp and the new group is removed.
#
# Variables (see common.sh for defaults): DISK, IQN, BLOCK_SIZE, COUNT (times each command is sent, default 20).
set -euo pipefail

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

COUNT="${COUNT:-20}"
GROUP=aspen_check
LUN_GROUP_FILE="/sys/kernel/config/target/iscsi/$IQN/tpgt_1/lun/lun_0/alua_tg_pt_gp"

require_root
command -v sg_raw >/dev/null || die "sg_raw not found; install sg3_utils"
server_pid >/dev/null || die "amoeba-disk serve is not running (setup.sh)"
bs="$(backstore_dir)" || die "no backstore $DISK under /sys/kernel/config/target/core/user_*"
[[ -w $LUN_GROUP_FILE ]] || die "$LUN_GROUP_FILE not found; is $IQN set up (setup.sh)?"
dev="$(wait_for_device)"

# The uio device is named tcm-user/<host>/<backstore>/<cfgstring>
uio=""
for d in /sys/class/uio/uio*; do
  if [[ -r $d/name && "$(<"$d/name")" == tcm-user/*/"$DISK"/aspen/* ]]; then
    uio="$d"
  fi
done
[[ -n $uio ]] || die "no uio device for backstore $DISK"

GROUP_DIR="$bs/alua/$GROUP"
[[ ! -e $GROUP_DIR ]] || die "$GROUP_DIR exists from an earlier run; write default_tg_pt_gp to $LUN_GROUP_FILE and rmdir it"
WORK="$(mktemp -d)"
GROUP_CREATED=0
GROUP_ASSIGNED=0

# Always puts the LUN back in the default group, even when a step failed part way. Failures here are reported, and
# the remaining steps still run.
cleanup() {
  local status=$?
  trap - EXIT
  set +e
  if ((GROUP_ASSIGNED)); then
    echo default_tg_pt_gp >"$LUN_GROUP_FILE" || echo "warning: could not write default_tg_pt_gp to $LUN_GROUP_FILE" >&2
  fi
  if ((GROUP_CREATED)); then
    rmdir "$GROUP_DIR" || echo "warning: could not remove $GROUP_DIR" >&2
  fi
  rm -rf "$WORK"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir "$GROUP_DIR"
GROUP_CREATED=1
echo 1 >"$GROUP_DIR/tg_pt_gp_id"
# Set before the write: if it fails part way, writing the default back is harmless
GROUP_ASSIGNED=1
echo "$GROUP" >"$LUN_GROUP_FILE"

# Opened read-only (-R): closing a writable descriptor makes udev probe the disk, which would raise the counter too
send() {
  sg_raw -R -t 10 "${@:2}" >"$WORK/$1.out" 2>&1
}

# Moving the LUN to another group leaves a unit attention, which the kernel reports for the next command instead of
# passing that command on
for ((i = 0; i < 10; i++)); do
  send drain "$dev" 00 00 00 00 00 00 && break
done
((i < 10)) || { cat "$WORK/drain.out"; die "TEST UNIT READY keeps failing"; }

# How much the counter rose over COUNT sends of one command
events() {
  local before i
  before="$(<"$uio/event")"
  for ((i = 0; i < COUNT; i++)); do
    send "$@" || true
  done
  echo $(($(<"$uio/event") - before))
}

# STPG with one target port group descriptor: active/optimized for group 0
printf '\x00\x00\x00\x00\x00\x00\x00\x00' >"$WORK/stpg.data"

tur="$(events tur "$dev" 00 00 00 00 00 00)"
luns="$(events luns -r 4096 "$dev" a0 00 00 00 00 00 00 00 10 00 00 00)"
rtpg="$(events rtpg -r 128 "$dev" a3 0a 00 00 00 00 00 00 00 80 00 00)"
stpg="$(events stpg -s 8 -i "$WORK/stpg.data" "$dev" a4 0a 00 00 00 00 00 00 00 08 00 00)"

echo "--- last sg_raw RTPG"
cat "$WORK/rtpg.out"
echo "--- last sg_raw STPG"
cat "$WORK/stpg.out"
echo "--- commands queued to the server, of $COUNT sent: TUR $tur, REPORT LUNS $luns, RTPG $rtpg, STPG $stpg"

failed=()
((tur >= COUNT)) || failed+=("control: TEST UNIT READY did not raise $uio/event, so this check proves nothing")
((luns < COUNT)) || failed+=("control: REPORT LUNS raised $uio/event; is the disk busy? This check proves nothing")
((rtpg >= COUNT)) || failed+=("RTPG (0xa3) did not reach the server")
((stpg >= COUNT)) || failed+=("STPG (0xa4) did not reach the server")

# Reads, never writes
if ! dd if="$dev" of=/dev/null iflag=direct bs="$BLOCK_SIZE" count=1 status=none 2>"$WORK/dd.err"; then
  failed+=("direct read in port group $GROUP failed: $(cat "$WORK/dd.err")")
fi

if [[ -r $bs/attrib/alua_support ]]; then
  echo "attrib/alua_support: $(cat "$bs/attrib/alua_support")"
else
  echo "attrib/alua_support: not present"
fi

if ((${#failed[@]} == 0)); then
  echo "PASS"
else
  printf 'FAIL: %s\n' "${failed[@]}"
  exit 1
fi
