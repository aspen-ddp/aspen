#!/usr/bin/env bash
# Failover test of a disk that two hosts serve (alua-host.sh). Run as root on the initiator, logged in to both hosts.
# DESTROYS THE DISK'S CONTENT. Writes only to the multipath device named by MPATH_DEV, after asking for confirmation.
#
# Three times, fio writes through the multipath device with crc32c headers while the operator breaks the host that
# serves it: kill -9 of its amoeba-disk serve, then its initiator network cut, then its Aspen network cut. Each time the
# script checks that I/O moves to the other host, that fio sees no error, and that every block written reads back as
# written in that round: each round has its own random seed, so a block left from an earlier one fails too. The operator
# runs the commands it prints on the hosts. It changes nothing there or in this machine's multipath and iSCSI
# configuration.
#
# Variables: MPATH_DEV (required, /dev/mapper/<name>), IO_SIZE (MiB written in each round, default 2048), RATE (MiB/s,
# default 8: the operator has IO_SIZE/RATE seconds to break the host), RESUME_TIMEOUT (seconds I/O may take to move to
# the other host, default 180) and PATH_TIMEOUT (seconds a repaired path may take to come back, default 180).
set -euo pipefail

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

MPATH_DEV="${MPATH_DEV:-}"
IO_SIZE="${IO_SIZE:-2048}"
RATE="${RATE:-8}"
RESUME_TIMEOUT="${RESUME_TIMEOUT:-180}"
PATH_TIMEOUT="${PATH_TIMEOUT:-180}"

require_root
for c in fio dmsetup lsblk blockdev; do
  command -v "$c" >/dev/null || die "$c not found"
done
[[ -n $MPATH_DEV ]] || die "set MPATH_DEV to the multipath device of the disk, /dev/mapper/<name> (multipath -ll)"
[[ $MPATH_DEV == /dev/mapper/* && -b $MPATH_DEV ]] || die "$MPATH_DEV is not a block device under /dev/mapper"

# Held open for the whole run, so that the device cannot be removed and its dm-N given to another one
exec 9<"$MPATH_DEV"
DEV="$(readlink -f "$MPATH_DEV")"
[[ $DEV == /dev/dm-* ]] || die "$MPATH_DEV is $DEV, not a device-mapper device"
SYS="/sys/block/${DEV#/dev/}"
NAME="$(<"$SYS/dm/name")"
[[ "$(dmsetup table "$NAME")" =~ ^[0-9]+\ [0-9]+\ multipath\  ]] || die "$MPATH_DEV is not a multipath device"
[[ -z "$(ls "$SYS/holders")" ]] || die "$MPATH_DEV is in use by $(ls "$SYS/holders")"
[[ -z "$(lsblk -nro MOUNTPOINT "$DEV" | tr -d '[:space:]')" ]] || die "$MPATH_DEV is mounted"
(($(blockdev --getsize64 "$DEV") >= IO_SIZE * 1024 * 1024)) || die "$MPATH_DEV is smaller than IO_SIZE, $IO_SIZE MiB"

# The path devices, sdX
paths() {
  ls "$SYS/slaves"
}

# The iSCSI session number of a path
session() {
  [[ "$(readlink -f "/sys/block/$1/device")" =~ /session([0-9]+)/ ]] || return 1
  echo "${BASH_REMATCH[1]}"
}

# The host of a path, 1 or 2: alua-host.sh makes it the portal group
host_of() {
  local s
  s="$(session "$1")" || return 1
  cat "/sys/class/iscsi_session/session$s/tpgt"
}

address_of() {
  local s
  s="$(session "$1")" || return 1
  cat "/sys/class/iscsi_connection/connection$s:0/persistent_address"
}

declare -A ADDRESS=()
for p in $(paths); do
  [[ "$(<"/sys/block/$p/device/vendor")" =~ ^LIO-ORG && "$(<"/sys/block/$p/device/model")" =~ ^TCMU\ device ]] ||
    die "path $p of $MPATH_DEV is not a disk of a TCMU target"
  host="$(host_of "$p")" || die "path $p of $MPATH_DEV is not an iSCSI disk"
  [[ $host == 1 || $host == 2 ]] || die "path $p is in portal group $host, not 1 or 2"
  [[ -z ${ADDRESS[$host]:-} ]] || die "two paths of $MPATH_DEV lead to host $host"
  ADDRESS[$host]="$(address_of "$p")"
done
[[ ${#ADDRESS[@]} == 2 ]] || die "$MPATH_DEV has no path to each of the two hosts; log in to both"

completed_ios() {
  local stat
  read -r -a stat <"/sys/block/$1/stat"
  echo $((stat[0] + stat[4]))
}

# The host whose path completed the most I/O over two seconds, or nothing if none completed more than 20: a failing path
# can complete a few, with errors
active_host() {
  local -A before=()
  local p n best=20 host=""
  for p in $(paths); do
    before[$p]="$(completed_ios "$p")"
  done
  sleep 2
  for p in $(paths); do
    n=$(($(completed_ios "$p") - ${before[$p]:-0}))
    if [[ -n ${before[$p]:-} ]] && ((n > best)); then
      best=$n
      host="$(host_of "$p")"
    fi
  done
  echo "$host"
}

# Waits until device-mapper uses both paths again. Its status shows each as <major>:<minor> A, or F if it has failed
wait_for_paths() {
  local deadline=$((SECONDS + PATH_TIMEOUT))
  until [[ "$(dmsetup status "$NAME" | grep -oE ' [0-9]+:[0-9]+ A ' | wc -l)" == 2 ]]; do
    ((SECONDS < deadline)) ||
      die "a path of $MPATH_DEV is still failed after ${PATH_TIMEOUT}s: $(dmsetup status "$NAME")"
    sleep 1
  done
}

pause() {
  read -r -p "$1 " _ || die "no answer"
}

WORK="$(mktemp -d)"
FIO_PID=""
cleanup() {
  local status=$?
  trap - EXIT
  # A failure must not leave fio writing to the disk
  [[ -z $FIO_PID ]] || kill "$FIO_PID" 2>/dev/null || true
  ((status == 0)) || echo "fio's output is in $WORK" >&2
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_fio() {
  # --allow_file_create=0: never a regular file where the device should be
  (cd "$WORK" && exec fio --name=alua-failover --filename="$DEV" --allow_file_create=0 --ioengine=libaio --direct=1 \
    --iodepth=8 --rw=randwrite --bs=64k --size="${IO_SIZE}m" --rate=",${RATE}m" \
    --randseed=$((RANDOM * 32768 + RANDOM + 1)) --verify=crc32c --verify_fatal=1 --verify_state_save=0 \
    --eta=never) </dev/null >"$WORK/$1.log" 2>&1 &
  FIO_PID=$!
}

fio_failed() {
  cat "$WORK/$1.log" >&2
  die "$2"
}

# round <name> <what breaks> <commands that break host $host> <commands that repair it>. The commands are functions that
# print them, given the host.
round() {
  local name=$1 what=$2 break_it=$3 repair_it=$4 host now started deadline
  echo
  echo "=== $what"
  wait_for_paths
  start_fio "$name"
  # The first I/O activates a host, which may take 25 s
  deadline=$((SECONDS + 60))
  host=""
  while [[ -z $host ]]; do
    kill -0 "$FIO_PID" 2>/dev/null || fio_failed "$name" "fio ended early"
    ((SECONDS < deadline)) || die "no I/O on either path after 60 s"
    host="$(active_host)"
  done
  echo "Host $host (${ADDRESS[$host]}) serves the disk. Now, on host $host:"
  "$break_it" "$host"
  pause "Press Enter as soon as that is done."
  started=$SECONDS
  kill -0 "$FIO_PID" 2>/dev/null || fio_failed "$name" "fio ended before the host was broken; raise IO_SIZE"
  now=""
  while [[ -z $now || $now == "$host" ]]; do
    kill -0 "$FIO_PID" 2>/dev/null || fio_failed "$name" "fio ended before I/O moved to the other host"
    ((SECONDS - started < RESUME_TIMEOUT)) || die "I/O did not move to the other host within ${RESUME_TIMEOUT}s"
    now="$(active_host)"
  done
  echo "I/O goes on through host $now (${ADDRESS[$now]}), $((SECONDS - started)) s after Enter."
  echo "Waiting for fio to write the rest and to verify all of it."
  wait "$FIO_PID" || { FIO_PID=""; fio_failed "$name" "fio saw an I/O error or wrong data"; }
  FIO_PID=""
  echo "PASS: $what"
  echo "Now repair host $host. There:"
  "$repair_it" "$host"
  pause "Press Enter when that is done."
  wait_for_paths
}

kill_server_commands() {
  echo "  sudo pkill -9 -f '$SERVER_PATTERN'"
}

restart_server_commands() {
  echo "  run alua-host.sh $1 again, with the same settings as before"
}

# Rules for iSCSI only, so that a login to the host over the same network survives
cut_initiator_commands() {
  echo "  sudo iptables -I INPUT -p tcp --dport 3260 -j DROP"
  echo "  sudo iptables -I OUTPUT -p tcp --sport 3260 -j DROP"
}

restore_initiator_commands() {
  echo "  sudo iptables -D INPUT -p tcp --dport 3260 -j DROP"
  echo "  sudo iptables -D OUTPUT -p tcp --sport 3260 -j DROP"
}

# Aspen's messages are QUIC, over UDP
cut_aspen_commands() {
  echo "  for each address <a> of an Aspen host:"
  echo "  sudo iptables -I INPUT -p udp -s <a> -j DROP"
  echo "  sudo iptables -I OUTPUT -p udp -d <a> -j DROP"
}

restore_aspen_commands() {
  echo "  for each address <a> of an Aspen host:"
  echo "  sudo iptables -D INPUT -p udp -s <a> -j DROP"
  echo "  sudo iptables -D OUTPUT -p udp -d <a> -j DROP"
}

cat <<INFO
$MPATH_DEV ($DEV, $(lsblk -dnro SIZE "$DEV")), with paths to
  host 1: ${ADDRESS[1]}
  host 2: ${ADDRESS[2]}

THIS DESTROYS THE CONTENT OF THE DISK BEHIND $MPATH_DEV.
INFO
read -r -p "Type $MPATH_DEV to go on: " answer || die "no answer"
[[ $answer == "$MPATH_DEV" ]] || die "not confirmed; nothing was written"

round kill-server "the active host's amoeba-disk serve is killed" kill_server_commands restart_server_commands
round initiator-network "the active host loses its initiator network" cut_initiator_commands restore_initiator_commands
round aspen-network "the active host loses its Aspen network" cut_aspen_commands restore_aspen_commands

rm -rf "$WORK"
echo
echo "PASS: all three. What the kernel logged about the port groups (dmesg):"
dmesg | grep -i 'alua' | tail -n 40 || true
