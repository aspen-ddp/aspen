#!/bin/bash
#
# Stands up a three-host Aspen system on this machine, real processes talking QUIC over loopback, and drives it with
# the load-test program (io.github.aspen_ddp.aspen.loadtest.LoadTest) to look for slow and hung operations.
#
#   scripts/stability/cluster.sh up        bootstrap host-a, add host-b and host-c with one device each, spread the
#                                          bootstrap pool over the three devices, create pool group load-pool
#                                          and its pool load-pool-1
#   scripts/stability/cluster.sh load ...  run the load test; extra arguments go to "LoadTest run"
#                                          (e.g. --duration 120 --concurrency 32)
#   scripts/stability/cluster.sh report    summarize slow/stuck/warn/error lines from every log
#   scripts/stability/cluster.sh down      kill the hosts (crash-only: there is no clean shutdown)
#   scripts/stability/cluster.sh restart   kill and restart the hosts, keeping their data
#   scripts/stability/cluster.sh all ...   down, wipe, up, load, report
#
# Everything lives under $STABILITY_DIR (default /tmp/aspen-stability). Host output goes to <dir>/host-X.out (the
# hosts also write <dir>/host-X/logs/host.log); load-test output goes to <dir>/load-<n>.log.
#
# Hosts run from the classpath the ./aspen launcher caches; run "sbt compile" after changing sources.
set -u

repo_root="$(cd -P "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
dir="${STABILITY_DIR:-/tmp/aspen-stability}"
aspen="$repo_root/aspen"
client="$dir/aspen-client-config.yaml"
hosts=(host-a host-b host-c)
declare -A port=([host-a]=6750 [host-b]=6760 [host-c]=6770)

log() { echo "[cluster $(date +%T)] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# Quiet the JVM's Unsafe deprecation noise in command output
run_aspen() { "$aspen" "$@" 2> >(grep -v '^WARNING: ' >&2); }

java_cmd() {
  # Make sure the launcher's classpath cache exists
  [[ -s $repo_root/target/aspen-classpath ]] || "$aspen" --help > /dev/null 2>&1
  local java_bin="${JAVA_HOME:+$JAVA_HOME/bin/java}"
  [[ -x $java_bin ]] || java_bin="$(command -v java)"
  echo "$java_bin" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xmx2g -cp "$(cat "$repo_root/target/aspen-classpath")"
}

pidfile() { echo "$dir/$1.pid"; }

start_host() {
  local h=$1
  local pf; pf=$(pidfile "$h")
  if [[ -f $pf ]] && kill -0 "$(cat "$pf")" 2> /dev/null; then
    log "$h already running (pid $(cat "$pf"))"
    return
  fi
  # shellcheck disable=SC2046
  $(java_cmd) io.github.aspen_ddp.aspen.cmdline.Main host "$dir/$h" >> "$dir/$h.out" 2>&1 &
  echo $! > "$pf"
  log "started $h (pid $!)"
}

wait_http() {
  local h=$1 p=$(( ${port[$1]} + 1 ))
  for _ in $(seq 1 120); do
    curl -sf "http://127.0.0.1:$p/bootstrap" > /dev/null && return 0
    sleep 0.5
  done
  die "$h did not answer on its HTTP port $p"
}

stop_hosts() {
  for h in "${hosts[@]}"; do
    local pf; pf=$(pidfile "$h")
    if [[ -f $pf ]]; then
      kill -9 "$(cat "$pf")" 2> /dev/null && log "killed $h"
      rm -f "$pf"
    fi
  done
}

# Prints the store-to-device assignment of a pool, one "<index> <device>" line per store
pool_devices() {
  run_aspen show-pool --config "$client" "$1" 2> /dev/null
}

cmd_up() {
  [[ -e $dir/host-a ]] && die "$dir already holds a system; use 'down' and remove it, or 'all'"
  mkdir -p "$dir"
  log "bootstrapping host-a in $dir"
  run_aspen bootstrap "$dir/host-a" host-a 127.0.0.1 replication 2 2 3 \
    --data-port ${port[host-a]} --http-port $(( ${port[host-a]} + 1 )) --store-transfer-port $(( ${port[host-a]} + 2 )) \
    --output-client-config "$client" || die "bootstrap failed"
  start_host host-a
  wait_http host-a

  for h in host-b host-c; do
    log "adding $h"
    run_aspen add-host --config "$client" "$dir/$h" "$h" 127.0.0.1 \
      --data-port ${port[$h]} --http-port $(( ${port[$h]} + 1 )) --store-transfer-port $(( ${port[$h]} + 2 )) \
      || die "add-host $h failed"
    start_host "$h"
    wait_http "$h"
    mkdir -p "$dir/$h/storage-devices/dev0"
    run_aspen create-storage-device --config "$client" "$dir/$h" dev0 bootstrap || die "create-storage-device $h failed"
  done

  local set_id
  set_id=$(run_aspen list-device-sets --config "$client" | awk '$1 == "bootstrap" {print $2}')
  [[ -n $set_id ]] || set_id=$(run_aspen list-device-sets --config "$client" | grep -oE '[0-9a-f-]{36}' | head -1)
  log "rebalancing the bootstrap set ($set_id)"
  run_aspen rebalance --config "$client" "$set_id" || die "rebalance failed"

  # The bootstrap pool's stores move one at a time, each waiting for the last to catch up on what it missed
  log "waiting for the bootstrap pool to spread over three hosts"
  local hosts_used=0
  for _ in $(seq 1 120); do
    hosts_used=$(run_aspen show-pool --config "$client" aspen-bootstrap 2> /dev/null | grep -oE '\] host [0-9a-f-]+' | sort -u | wc -l)
    [[ $hosts_used -ge 3 ]] && break
    sleep 5
  done
  [[ $hosts_used -ge 3 ]] || die "the bootstrap pool did not spread over three hosts within 10 minutes"
  log "bootstrap pool spread over $hosts_used hosts"

  log "creating pool group load-pool (replication, width 3, read 2, write 2) and its pool load-pool-1"
  run_aspen create-pool-group --config "$client" load-pool replication 3 2 2 bootstrap \
    --purpose "Objects of the load test" || die "create-pool-group failed"
  run_aspen create-pool --config "$client" load-pool || die "create-pool failed"
  run_aspen show-pool --config "$client" load-pool-1
  log "system is up"
}

cmd_load() {
  mkdir -p "$dir"
  local n=1
  while [[ -e $dir/load-$n.log ]]; do n=$((n + 1)); done
  log "load test -> $dir/load-$n.log"
  # shellcheck disable=SC2046
  $(java_cmd) io.github.aspen_ddp.aspen.loadtest.LoadTest run --config "$client" "$@" 2>&1 | grep -v '^WARNING: ' \
    | tee "$dir/load-$n.log"
  local rc=${PIPESTATUS[0]}
  log "load test exit status $rc"
  return "$rc"
}

cmd_report() {
  local pattern='SLOW|Stuck|HUNG|LOADTEST (FAILED|RESULT)|PAUSE|GC pause|lag|delay| WARN | ERROR |Exception'
  for f in "$dir"/host-?.out "$dir"/load-*.log; do
    [[ -f $f ]] || continue
    echo "=== $f: $(grep -cE "$pattern" "$f") matching lines"
    # Group by message shape: strip timestamps, ids and numbers
    grep -E "$pattern" "$f" | sed -E 's/^[0-9.: -]+//; s/[0-9a-f]{8}-[0-9a-f-]{27}/<id>/g; s/[0-9]+(\.[0-9]+)?/N/g' \
      | cut -c1-200 | sort | uniq -c | sort -rn | head -25
  done
}

cmd=${1:-all}
shift || true
case $cmd in
  up) cmd_up ;;
  load) cmd_load "$@" ;;
  report) cmd_report ;;
  down) stop_hosts ;;
  restart) stop_hosts; for h in "${hosts[@]}"; do start_host "$h"; done; for h in "${hosts[@]}"; do wait_http "$h"; done ;;
  start) for h in "${hosts[@]}"; do start_host "$h"; done; for h in "${hosts[@]}"; do wait_http "$h"; done ;;
  all)
    stop_hosts
    rm -rf "$dir"
    cmd_up || exit 1
    cmd_load "$@"
    rc=$?
    cmd_report
    exit $rc
    ;;
  *) die "unknown command $cmd" ;;
esac
