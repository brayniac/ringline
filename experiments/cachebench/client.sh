#!/bin/bash
# The load for one cachebench arm, inside the hv01 guest: wait for the
# server, run cachebench-check (CHECK=1), prefill and run cachecannon, signal
# the server, and write the verdict. Environment: SERVER_IP, CLIENT_IP,
# DONE_PORT, TLS (0|1), VALUE, KEYS, GET, SET, CONNS, PIPELINE, THREADS,
# WARMUP, DURATION, CHECK, MIN_HIT_PCT. Writes under /tmp/job;
# /tmp/job/status is 0 only when the checks before and after the load passed
# (or were skipped), and cachecannon reported no errors, no failed
# connections, a nonzero number of responses and a hit rate of at least
# MIN_HIT_PCT. The check after the load also fails if the server died.
set -uo pipefail
J=/tmp/job
mkdir -p $J
echo 1 > $J/status
exec > >(tee $J/client.log) 2>&1
B=$HOME/bins

sudo ip addr add "$CLIENT_IP/24" dev bond0 || true
uname -r; nproc

# The server cannot announce readiness from its guest: retry its port.
up=0
for i in $(seq 1 900); do
  if (exec 3<>"/dev/tcp/$SERVER_IP/6379") 2>/dev/null; then up=1; break; fi
  sleep 1
done
signal() { (exec 3<>"/dev/tcp/$SERVER_IP/$DONE_PORT") 2>/dev/null || true; }
if [ $up = 0 ]; then echo "server never listened"; signal; exit 1; fi

# Correctness first, on a fresh server: values read back on another
# connection must match what was written.
check=skipped
if [ "$CHECK" = 1 ]; then
  tlsflag=""
  if [ "$TLS" = 1 ]; then tlsflag=--tls; fi
  "$B/cachebench-check" verify --server "$SERVER_IP:6379" $tlsflag > $J/check.log 2>&1
  rc=$?
  cat $J/check.log
  if [ $rc = 0 ]; then check=ok; else check=failed; fi
fi

tls=""
if [ "$TLS" = 1 ]; then
  # The certificate is self-signed and not verified (cachebench-check cert).
  tls="tls = true
tls_hostname = \"cachebench\"
tls_verify = false"
fi
cat > $J/cachecannon.toml <<EOT
[general]
duration = "$DURATION"
warmup = "$WARMUP"
threads = $THREADS

[target]
endpoints = ["$SERVER_IP:6379"]
protocol = "resp"
$tls

[connection]
connections = $CONNS
pipeline_depth = $PIPELINE

[workload]
prefill = true
prefill_timeout = "1200s"

[workload.keyspace]
length = 16
count = $KEYS
distribution = "uniform"

[workload.commands]
get = $GET
set = $SET

[workload.values]
length = $VALUE

[admin]
format = "json"
EOT
cat $J/cachecannon.toml

# cachecannon's rings need more locked memory than the default 8 MiB.
sudo prlimit --pid $$ --memlock=unlimited:unlimited --nofile=65536:65536
"$B/cachecannon" $J/cachecannon.toml > $J/result.jsonl 2> $J/cachecannon.err
rc=$?

# Again after the load, smaller: the server is still up and still correct.
after=skipped
if [ "$CHECK" = 1 ]; then
  "$B/cachebench-check" verify --server "$SERVER_IP:6379" $tlsflag --keys 20 --sizes 64,4096 \
    > $J/check-after.log 2>&1
  crc=$?
  cat $J/check-after.log
  if [ $crc = 0 ]; then after=ok; else after=failed; fi
fi
signal
echo "cachecannon exited $rc"
tail -c 2000 $J/result.jsonl; echo
grep -E "ERROR|WARN" $J/cachecannon.err | tail -20

python3 - "$J/result.jsonl" "$rc" "$check" "$after" "$MIN_HIT_PCT" <<'PY'
import json, sys
path, rc, check, after, min_hit = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], float(sys.argv[5])
result = None
for line in open(path):
    try:
        row = json.loads(line)
    except ValueError:
        continue
    if row.get("type") == "result":
        result = row
problems = []
if check == "failed":
    problems.append("cachebench-check failed")
if after == "failed":
    problems.append("cachebench-check after the load failed")
if rc != 0:
    problems.append(f"cachecannon exited {rc}")
if result is None:
    problems.append("no result line")
else:
    if result["errors"] != 0:
        problems.append(f"errors={result['errors']}")
    if result["conns_failed"] != 0:
        problems.append(f"conns_failed={result['conns_failed']}")
    if result["responses"] == 0:
        problems.append("no responses")
    if result["hit_pct"] < min_hit:
        problems.append(f"hit_pct={result['hit_pct']:.2f} below {min_hit}")
summary = "" if result is None else (
    f"throughput={result['throughput']} responses={result['responses']} "
    f"errors={result['errors']} conns_failed={result['conns_failed']} "
    f"hit_pct={result['hit_pct']:.2f} get_p50_us={result['get']['p50_us']} "
    f"get_p99_us={result['get']['p99_us']} set_count={result['set']['count']}")
verdict = "pass" if not problems else "fail"
print(f"VERDICT {verdict} check={check} check_after={after} {summary} {'; '.join(problems)}")
open("/tmp/job/status", "w").write("0\n" if not problems else "1\n")
PY
