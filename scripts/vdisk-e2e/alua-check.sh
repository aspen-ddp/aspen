#!/usr/bin/env bash
# Checks that the kernel's TCMU target passes ALUA commands (REPORT TARGET PORT GROUPS, SET TARGET PORT GROUPS) through
# to vdisk serve. Run as root after setup.sh, against a running server. The disk may be mounted: nothing is written to
# it. Puts the LUN in a new port group, aspen_check, sends one RTPG and one STPG, and looks for both opcodes in the
# server's log (the server logs one debug line per SCSI command, with op=0x<hex>). Today's server rejects both with
# INVALID COMMAND OPERATION CODE, which is enough: only the kernel's pass-through is checked. Then reads one block
# with O_DIRECT, to show that the kernel does not reject I/O in a group at its default state. On exit, however it
# ends, the LUN goes back to default_tg_pt_gp and the new group is removed.
#
# Variables (see common.sh for defaults): DISK, IQN, BLOCK_SIZE, LOG, ALUA_TIMEOUT (seconds to wait for the log
# lines, default 10).
set -euo pipefail

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

ALUA_TIMEOUT="${ALUA_TIMEOUT:-10}"
GROUP=aspen_check
LUN_GROUP_FILE="/sys/kernel/config/target/iscsi/$IQN/tpgt_1/lun/lun_0/alua_tg_pt_gp"

require_root
command -v sg_raw >/dev/null || die "sg_raw not found; install sg3_utils"
[[ -r $LOG ]] || die "$LOG not found; is vdisk serve running (setup.sh)?"
bs="$(backstore_dir)" || die "no backstore $DISK under /sys/kernel/config/target/core/user_*"
[[ -w $LUN_GROUP_FILE ]] || die "$LUN_GROUP_FILE not found; is $IQN set up (setup.sh)?"
dev="$(wait_for_device)"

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

lines="$(wc -l <"$LOG")"

# The commands' own status is ignored: today's server answers INVALID COMMAND OPERATION CODE to both
# RTPG, allocation length 128
sg_raw -t 10 -r 128 "$dev" a3 0a 00 00 00 00 00 00 00 80 00 00 >"$WORK/rtpg.out" 2>&1 || true
# STPG with one target port group descriptor header: 8 bytes, the last one 01
printf '\x00\x00\x00\x00\x00\x00\x00\x01' >"$WORK/stpg.data"
sg_raw -t 10 -s 8 -i "$WORK/stpg.data" "$dev" a4 0a 00 00 00 00 00 00 00 08 00 00 >"$WORK/stpg.out" 2>&1 || true

# The log is written asynchronously
seen_rtpg=0
seen_stpg=0
deadline=$((SECONDS + ALUA_TIMEOUT))
while :; do
  new="$(tail -n "+$((lines + 1))" "$LOG")"
  grep -q 'op=0xa3' <<<"$new" && seen_rtpg=1
  grep -q 'op=0xa4' <<<"$new" && seen_stpg=1
  ((seen_rtpg && seen_stpg)) && break
  ((SECONDS < deadline)) || break
  sleep 0.2
done

echo "--- sg_raw RTPG"
cat "$WORK/rtpg.out"
echo "--- sg_raw STPG"
cat "$WORK/stpg.out"
echo "--- new $LOG lines with op=0xa3 or op=0xa4"
grep -E 'op=0xa[34]' <<<"$new" || true

failed=()
((seen_rtpg)) || failed+=("RTPG (op=0xa3) did not reach the server")
((seen_stpg)) || failed+=("STPG (op=0xa4) did not reach the server")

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
