#!/bin/bash
# One cachebench server arm, inside the hv02 guest. Environment (from the
# spec's parameters): RUNTIME (ringline|tokio|tokio-pc|tokio-uring|multiring),
# POLLED (0|1), TLS (0|1), TIER (memory|disk), VALUE, RAM, DISK_SIZE, WORKERS,
# ZERO_COPY (0|1), SERVER_IP, DONE_PORT, BUDGET_GB. Writes under /tmp/job.
#
# Sets every knob the arm depends on at its start: the CPU mask, the memlock
# limit, and for the disk tier the drive's poll queues. Prints them at the
# start and the end.
#
# CPU per operation comes from rezolus in phase 2 (BENCHMARKS.md uses
# rezolus cpu_usage, never /proc/stat), so this script samples nothing.
set -uo pipefail
J=/tmp/job
mkdir -p $J
exec > >(tee $J/setup.log) 2>&1
B=$HOME/bins

say() { echo "== $*"; }
# The server runs as root, so kill -0 from this user fails with EPERM.
alive() { [ -d "/proc/$1" ]; }
state() {
  say "state $1"
  uname -r
  nproc
  if [ "$TIER" = disk ]; then
    cat /sys/module/nvme/parameters/poll_queues
    cat /sys/block/nvme0n1/queue/io_poll 2>/dev/null
    cat /sys/block/nvme0n1/queue/write_cache 2>/dev/null
    cat /sys/class/nvme/nvme0/hwmon*/temp1_input 2>/dev/null
  fi
  echo "mask=$MASK"
}

sudo ip addr add "$SERVER_IP/24" dev bond0 || true

units() { sudo nvme smart-log /dev/nvme0 -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["data_units_written"])'; }

if [ "$TIER" = disk ]; then
  # Guard: exactly one NVMe controller, the 990 PRO, nothing mounted from
  # it, root not on it, before anything writes to it.
  n=$(ls -d /sys/class/nvme/nvme* | wc -l)
  model=$(cat /sys/class/nvme/nvme0/model)
  if [ "$n" != 1 ] || ! echo "$model" | grep -q "990 PRO"; then
    echo "refusing: $n controllers, model '$model'"
    exit 1
  fi
  if grep -q "^/dev/nvme0" /proc/mounts || findmnt -n -o SOURCE / | grep -q nvme0; then
    echo "refusing: nvme0 is mounted"
    exit 1
  fi
  # Poll queues are read when the driver probes the controller: unbind it
  # and bind it again. Every disk arm runs with them, so the device is
  # configured the same whichever server runs.
  BDF=$(basename "$(readlink -f /sys/class/nvme/nvme0/device)")
  echo 4 | sudo tee /sys/module/nvme/parameters/poll_queues >/dev/null
  echo "$BDF" | sudo tee /sys/bus/pci/drivers/nvme/unbind >/dev/null
  echo "$BDF" | sudo tee /sys/bus/pci/drivers/nvme/bind >/dev/null
  for i in $(seq 1 300); do
    if [ -b /dev/nvme0n1 ] && [ "$(cat /sys/block/nvme0n1/queue/io_poll 2>/dev/null)" = 1 ]; then break; fi
    sleep 0.1
  done
  if [ "$(cat /sys/block/nvme0n1/queue/io_poll 2>/dev/null)" != 1 ]; then
    echo "refusing: io_poll is not 1 after rebinding $BDF"
    exit 1
  fi
fi

# The first hardware thread of each core, the first WORKERS+2 of them: the
# workers, multiring's SQ thread, and one more. Every server runs in it, and
# every server that pins puts worker i on the i-th CPU of the mask.
MASK=$(for c in /sys/devices/system/cpu/cpu[0-9]*; do
         cut -d, -f1 "$c/topology/thread_siblings_list" | cut -d- -f1
       done | sort -n | uniq | head -n $((WORKERS + 2)) | paste -sd,)
state start

if [ "$TIER" = disk ]; then
  U0=$(units)
  say "data_units_written start $U0 (512000 bytes each), budget $BUDGET_GB GB"
fi

args=(--listen 0.0.0.0:6379 --workers "$WORKERS" --segment-size 32M --ram "$RAM"
      --read-hint "$VALUE" --read-ram 2G --hash-power 22)
if [ "$TIER" = disk ]; then args+=(--disk /dev/nvme0n1 --disk-size "$DISK_SIZE"); fi
if [ "$TLS" = 1 ]; then args+=(--tls-cert $B/certs/cert.pem --tls-key $B/certs/key.pem); fi
if [ "$ZERO_COPY" = 1 ]; then args+=(--zero-copy); fi
if [ "$POLLED" = 1 ]; then args+=(--polled); fi
say "cachebench-$RUNTIME ${args[*]}"
sudo prlimit --memlock=unlimited --nofile=65536:65536 -- taskset -c "$MASK" "$B/cachebench-$RUNTIME" "${args[@]}" > $J/server.log 2>&1 &
sleep 2
# sudo, prlimit and taskset exec in turn, so the newest process whose
# command line starts with the binary's path is the server. The anchor keeps
# cachebench-tokio from matching cachebench-tokio-pc.
PID=$(pgrep -n -f "^$B/cachebench-$RUNTIME( |\$)")
if [ -z "$PID" ] || ! alive "$PID"; then
  say "server did not start"; cat $J/server.log; exit 1
fi
say "server pid $PID"
say "threads: $(ls /proc/$PID/task | wc -l)"

if [ "$TIER" = disk ]; then
  # The write budget: stop the server at the start reading plus BUDGET_GB.
  (
    limit=$((U0 + BUDGET_GB * 1000000000 / 512000))
    while alive "$PID"; do
      if [ "$(units)" -gt "$limit" ]; then
        say "write budget reached, stopping the server"; sudo kill "$PID"; break
      fi
      sleep 1
    done
  ) &
fi

# Wait for the client to say it is done.
python3 - "$DONE_PORT" <<'PY'
import socket, sys
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("0.0.0.0", int(sys.argv[1]))); s.listen(1); s.settimeout(3000)
try:
    s.accept(); print("== client signalled done")
except Exception as e:
    print("== handshake timed out:", e)
PY

alive=0
if alive "$PID"; then alive=1; fi
sudo kill "$PID" 2>/dev/null
for i in $(seq 1 50); do alive "$PID" || break; sleep 0.1; done
say "server alive at the end: $alive"
if [ "$TIER" = disk ]; then
  U1=$(units)
  say "data_units_written end $U1, arm wrote $(( (U1 - U0) * 512000 / 1000000 )) MB"
fi
state end
tail -20 $J/server.log
if [ $alive = 1 ]; then exit 0; else exit 1; fi
