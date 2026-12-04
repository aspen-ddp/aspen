#!/usr/bin/env bash
# Configures this machine as host 1 or host 2 of a disk that two hosts serve, with explicit ALUA failover between them.
# Run as root, once on each host: alua-host.sh 1 on one, alua-host.sh 2 on the other. Idempotent: it does only the steps
# not yet done, so run it again to restart a killed amoeba-disk serve or after a reboot, with the same settings except
# SIZE, if the disk has grown. It does not save the targetcli configuration, which has no place for the relative target
# port ids.
#
# The Aspen disk must exist, with access mode alua: amoeba-disk create ... --access alua. Nothing here changes its
# settings. A machine set up by setup.sh is refused: run teardown.sh there first.
#
# Both hosts get the same target name and, in the same order, portal groups 1 and 2, a LUN in each, and the disk's port
# groups host1 (id 1, with portal group 1's LUN) and host2 (id 2, with portal group 2's). Host N enables only portal
# group N, on its own address: that is how amoeba-disk serve knows which port group is its own.
#
# Variables. Required: CLIENT_CONFIG; HOST_IP, this host's IPv4 address on the initiator's network; INITIATOR_IQN, the
# InitiatorName in the initiator's /etc/iscsi/initiatorname.iscsi. The same on both hosts (see common.sh for defaults):
# DISK, SIZE, BLOCK_SIZE, CONTROL, IQN. Also: AMOEBA_DISK, NETWORK_CACHE_DIR, LOG, START_TIMEOUT.
#
# SIZE must be the disk's current Aspen size, also after a grow. A larger one would grow the disk for good, and with a
# smaller one I/O past it would fail after a failover. It is compared with `amoeba-disk list`, which rounds to 0.1 of a
# unit (0.1 GiB for a disk of some GiB), so a smaller difference is not noticed: give the exact size, in bytes if need
# be.
set -euo pipefail

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

HOST="${1:-}"
[[ $# == 1 && ($HOST == 1 || $HOST == 2) ]] || die "usage: alua-host.sh 1|2"
OTHER=$((3 - HOST))
HOST_IP="${HOST_IP:-}"
INITIATOR_IQN="${INITIATOR_IQN:-}"
TARGET=/sys/kernel/config/target

require_root
[[ -n $CLIENT_CONFIG ]] || die "set CLIENT_CONFIG to the aspen-client-config.yaml to use"
[[ -f $CLIENT_CONFIG ]] || die "client config $CLIENT_CONFIG not found"
[[ -n $HOST_IP ]] || die "set HOST_IP to this host's address on the initiator's network"
[[ -n $INITIATOR_IQN ]] ||
  die "set INITIATOR_IQN to the InitiatorName in the initiator's /etc/iscsi/initiatorname.iscsi"
[[ -n "$(ip -4 -o addr show to "$HOST_IP/32")" ]] || die "HOST_IP $HOST_IP is not an address of this machine"
refuse_tcmu_runner

tpg_dir() {
  echo "$TARGET/iscsi/$IQN/tpgt_$1"
}

tpg_enabled() {
  [[ "$(<"$(tpg_dir "$1")/enable")" != 0 ]]
}

# configfs names portals <ip>:<port>, with IPv6 addresses in brackets
delete_portals() {
  local np portal ip
  for np in "$(tpg_dir "$1")/np/"*; do
    [[ -e $np ]] || continue
    portal="$(basename "$np")"
    ip="${portal%:*}"
    ip="${ip#[}"
    targetcli "/iscsi/$IQN/tpg$1/portals" delete "${ip%]}" "${portal##*:}"
  done
}

# amoeba-disk serve reads a disk's settings when its device is added. A backstore that setup.sh made may have been added
# before the disk became alua, and would still be served as single, possibly write-back. This script creates both portal
# groups before the backstore and any LUN, so one without them is not its own, even after an interrupted run.
refuse_foreign_setup() {
  if [[ -d "$(tpg_dir 1)" && -d "$(tpg_dir 2)" ]]; then
    return 0
  fi
  if backstore_dir >/dev/null || [[ -d "$(tpg_dir 1)/lun/lun_0" ]]; then
    die "this machine already has a backstore $DISK or a LUN in $IQN that this script did not make (setup.sh?);" \
      "run teardown.sh first, with the DISK, IQN and MOUNT it was set up with"
  fi
}

# SIZE in bytes: digits with an optional K, M, G or T, as amoeba-disk create takes it
size_bytes() {
  local shift=0
  [[ $1 =~ ^([0-9]+)([KkMmGgTt]?)$ ]] || die "SIZE $1 is not a byte count with an optional K, M, G or T suffix"
  case "${BASH_REMATCH[2]}" in
    [Kk]) shift=10 ;;
    [Mm]) shift=20 ;;
    [Gg]) shift=30 ;;
    [Tt]) shift=40 ;;
  esac
  echo $((10#${BASH_REMATCH[1]} << shift))
}

# A byte count as `amoeba-disk list` shows it (CommandSupport.formatBytes): one decimal, rounded half up
listed_size() {
  local n=$1 unit=1024 tenths name
  if ((n < 1024)); then
    echo "$n B"
    return 0
  fi
  for name in KiB MiB GiB TiB PiB; do
    if ((n / 1024 < unit)) || [[ $name == PiB ]]; then
      break
    fi
    unit=$((unit * 1024))
  done
  tenths=$((n / unit * 10 + (n % unit * 10 + unit / 2) / unit))
  echo "$((tenths / 10)).$((tenths % 10)) $name"
}

# Checks the disk's line in the output of `amoeba-disk list`:
#   <name>  10.0 GiB  block 4096  object <n>  write-through  alua  <disk id>
check_disk() {
  local access listed bytes given
  access="$(awk -v d="$DISK" '$1 == d { print $(NF - 1) }' <<<"$1")"
  [[ -n $access ]] ||
    die "no disk $DISK; create it with: amoeba-disk create $CLIENT_CONFIG $DISK $SIZE --group <group> --access alua"
  [[ $access == alua ]] || die "disk $DISK has access mode $access, not alua; create one with --access alua"
  listed="$(awk -v d="$DISK" '$1 == d { print $2, $3 }' <<<"$1")"
  bytes="$(size_bytes "$SIZE")" || exit 1
  given="$(listed_size "$bytes")"
  [[ $given == "$listed" ]] ||
    die "SIZE $SIZE ($given) is not the size of disk $DISK, $listed; set SIZE to the disk's current size"
}

refuse_foreign_setup

# The other host's portal group must never be served from here
if [[ -d "$(tpg_dir "$OTHER")/lun/lun_0" ]] && tpg_enabled "$OTHER"; then
  die "portal group $OTHER of $IQN is enabled here, so this machine is host $OTHER; run teardown.sh first"
fi

disks="$("$AMOEBA_DISK" list "$CLIENT_CONFIG")" || die "amoeba-disk list failed:"$'\n'"$disks"
check_disk "$disks"

modprobe target_core_user
modprobe iscsi_target_mod

# The bus policy that lets root own org.kernel.TCMUService1 and targetcli call it
install -m 0644 "$REPO/deploy/dbus/org.kernel.TCMUService1.conf" /etc/dbus-1/system.d/
busctl call org.freedesktop.DBus /org/freedesktop/DBus org.freedesktop.DBus ReloadConfig

# Both portal groups, before the backstore and any LUN: refuse_foreign_setup relies on that order. targetcli enables
# each new one and may give it a portal on every address
[[ -d $TARGET/iscsi/$IQN ]] || targetcli /iscsi create "$IQN"
for n in 1 2; do
  [[ -d "$(tpg_dir "$n")" ]] || targetcli "/iscsi/$IQN" create "$n"
  if [[ ! -d "$(tpg_dir "$n")/lun/lun_0" ]]; then
    if tpg_enabled "$n"; then
      targetcli "/iscsi/$IQN/tpg$n" disable
    fi
    delete_portals "$n"
  fi
done

start_server
check_dbus
create_backstore "$SIZE"
bs="$(backstore_dir)" || die "no backstore $DISK under $TARGET/core/user_*"

# Relative target port ids must be the same on both hosts, and different for the two portal groups. A kernel with this
# attribute otherwise picks one when a portal group is enabled, which would be the same one on both hosts. An older one
# numbers a device's LUNs as they are created, which the order below makes 1 and 2.
# The id can be set only while the portal group is disabled. One restored from a saved configuration is enabled and may
# have the wrong id; it is enabled again below. The kernel may print the id in hexadecimal.
set_rtpi() {
  local rtpi
  rtpi="$(tpg_dir "$1")/rtpi"
  [[ -e $rtpi ]] || return 0
  if tpg_enabled "$1"; then
    if (($(<"$rtpi") == $1)); then
      return 0
    fi
    targetcli "/iscsi/$IQN/tpg$1" disable
  fi
  echo "$1" >"$rtpi"
}
for n in 1 2; do
  set_rtpi "$n"
done

for n in 1 2; do
  tpg="/iscsi/$IQN/tpg$n"
  if [[ ! -d "$(tpg_dir "$n")/lun/lun_0" ]]; then
    targetcli "$tpg/luns" create "/backstores/user:aspen/$DISK"
  fi
  if ! targetcli "$tpg/acls/$INITIATOR_IQN" ls >/dev/null 2>&1; then
    targetcli "$tpg/acls" create "$INITIATOR_IQN" add_mapped_luns=true
  fi
done

# The groups' ALUA states are left as the kernel sets them, active/optimized: amoeba-disk serve keeps the real state,
# and the kernel would reject I/O in a group it believes to be in standby
for n in 1 2; do
  group="$bs/alua/host$n"
  [[ -d $group ]] || mkdir "$group"
  if [[ "$(<"$group/tg_pt_gp_id")" != "$n" ]]; then
    echo "$n" >"$group/tg_pt_gp_id"
  fi
done
for n in 1 2; do
  lun_group="$(tpg_dir "$n")/lun/lun_0/alua_tg_pt_gp"
  if [[ "$(sed -n 's/^TG Port Alias: *//p' "$lun_group")" != "host$n" ]]; then
    echo "host$n" >"$lun_group"
  fi
done

if [[ ! -d "$(tpg_dir "$HOST")/np/$HOST_IP:3260" ]]; then
  delete_portals "$HOST"
  targetcli "/iscsi/$IQN/tpg$HOST/portals" create "$HOST_IP"
fi
if ! tpg_enabled "$HOST"; then
  targetcli "/iscsi/$IQN/tpg$HOST" enable
fi

# Prints "<group> <id> <relative target port id> <enabled>" for each LUN in a port group of the backstore, read as
# amoeba-disk serve does (Configfs.portGroups). Its own group is the one with an enabled port. The kernel ends each line
# of `members` with a NUL too.
port_groups() {
  local group line fabric tpg lun
  for group in "$bs"/alua/*; do
    [[ -d $group && ${group##*/} != default_tg_pt_gp ]] || continue
    while IFS= read -r line; do
      [[ -n $line ]] || continue
      [[ $line =~ ^([^/]+)/([^/]+)/tpgt_([0-9]+)/lun_([0-9]+)$ ]] || die "cannot parse $group/members: $line"
      fabric="${BASH_REMATCH[1]}"
      [[ $fabric != iSCSI ]] || fabric=iscsi
      tpg="$TARGET/$fabric/${BASH_REMATCH[2]}/tpgt_${BASH_REMATCH[3]}"
      lun="$tpg/lun/lun_${BASH_REMATCH[4]}"
      echo "${group##*/} $(<"$group/tg_pt_gp_id") $(<"$lun/statistics/scsi_port/indx") $(<"$tpg/enable")"
    done < <(tr -d '\0' <"$group/members")
  done
}

found="$(port_groups | sort)"
expected="host1 1 1 $((HOST == 1))"$'\n'"host2 2 2 $((HOST == 2))"
if [[ $found != "$expected" ]]; then
  printf '%s\n' "port groups (group, id, relative target port id, enabled):" "$found" "expected:" "$expected" >&2
  die "wrong port groups; dmesg may say why. To start over, run teardown.sh and then this script again"
fi

cat <<INFO

This machine is host $HOST of $DISK: $IQN, portal group $HOST, on $HOST_IP:3260. It is in standby until the initiator
activates it, also after a restart of amoeba-disk serve.

Next:
  1. Run alua-host.sh $OTHER on the other host, with the same DISK, SIZE, BLOCK_SIZE, CONTROL, IQN and
     INITIATOR_IQN, and its own HOST_IP.
  2. On the initiator, with multipath.conf as in docs/amoeba-disk-tcmu-setup.md, for the address of each host:
       iscsiadm -m discovery -t st -p <address>
     then log in to both, and look for one multipath device with two paths:
       iscsiadm -m node -T $IQN --login
       multipath -ll
  3. On the initiator: MPATH_DEV=/dev/mapper/<name> alua-failover.sh. It destroys the disk's content.
INFO
