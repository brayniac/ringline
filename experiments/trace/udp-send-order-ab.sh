#!/usr/bin/env bash
# RINGLINE-48: interleaved A/B of io_uring UDP send order, as-is against the
# ordered-send prototype (RINGLINE_UDP_ORDERED=1), plus a bpftrace of which
# sends are overtaken. Run from the ringline checkout by
# experiments/udp-send-order-ab.toml. Needs root via sudo.
#
# Env: ROUNDS, COUNT, RATE, TRACE_RATE, OUT (results file), TRACE_OUT,
# BIN (test binary), TRACE_ONLY=1 to run only the traced runs.
set -u -o pipefail
: "${ROUNDS:=6}" "${COUNT:=200000}" "${RATE:=2gbit}" "${TRACE_RATE:=500mbit}"
: "${OUT:=/home/anvil/order.out}" "${TRACE_OUT:=/home/anvil/trace.out}"
: "${BIN:?test binary}"

# one LABEL VARIANT PREFIX: one run; VARIANT is asis, asis2, ordered
# (queue), linked (queue and link chains), adaptive (links after an
# -EAGAIN), slots1 (as-is with one send slot) or std. VARIANTS overrides the
# ringline variants a round runs after asis, ordered, asis2.
one() {
	local label=$1 variant=$2 prefix=$3 envs="UDP_SEND_ORDER_COUNT=$COUNT"
	case $variant in
	ordered) envs="$envs RINGLINE_UDP_ORDERED=1" ;;
	linked) envs="$envs RINGLINE_UDP_ORDERED=2" ;;
	adaptive) envs="$envs RINGLINE_UDP_ORDERED=3" ;;
	slots1) envs="$envs UDP_SEND_ORDER_SLOTS=1" ;;
	std) envs="$envs UDP_SEND_ORDER_STD=1" ;;
	esac
	env $envs $prefix "$BIN" --ignored --nocapture udp_send_order_with_a_full_send_buffer 2>&1 |
		grep -E "udp-send-order:|panicked|FAILED" | sed "s/^/$label variant=$variant /" | tee -a "$OUT"
}

# round LABEL PREFIX WITH_STD I
round() {
	local label=$1 prefix=$2 with_std=$3 i=$4
	local v
	for v in ${VARIANTS:-asis ordered asis2 linked adaptive}; do
		one "$label run=$i" "$v" "$prefix"
	done
	if [ "$with_std" = 1 ]; then one "$label run=$i" std "$prefix"; fi
}

trace() {
	local label=$1 variant=$2 prefix=$3
	sudo bpftrace experiments/trace/udp-send-order.bt >/tmp/bt.out 2>&1 &
	local bt=$!
	for _ in $(seq 120); do grep -q attached /tmp/bt.out && break; sleep 0.5; done
	grep -q attached /tmp/bt.out || { echo "BPFTRACE DID NOT ATTACH"; cat /tmp/bt.out; return 1; }
	OUT=$TRACE_OUT one "$label" "$variant" "$prefix"
	sudo pkill -INT -x bpftrace
	wait $bt
	{ echo "== trace $label variant=$variant"; cat /tmp/bt.out; } | tee -a "$TRACE_OUT"
}

: >"$OUT"
: >"$TRACE_OUT"
sudo tc qdisc del dev lo root 2>/dev/null
sudo tc qdisc show dev lo
[ "${TRACE_ONLY:-0}" = 1 ] && ROUNDS=0
for i in $(seq "$ROUNDS"); do
	round noq "" 0 "$i"
	round pin-noq "taskset -c 0" 0 "$i"
done
sudo tc qdisc add dev lo root tbf rate "$RATE" burst 64kb limit 8mb || { echo "TC FAILED"; exit 1; }
sudo tc qdisc show dev lo
for i in $(seq "$ROUNDS"); do
	round tbf "" 1 "$i"
	round pin "taskset -c 0" 1 "$i"
done
# The probes slow the sender below RATE, so the traced runs use a lower
# rate to keep the send buffer full.
if command -v bpftrace >/dev/null; then
	sudo tc qdisc change dev lo root tbf rate "$TRACE_RATE" burst 64kb limit 8mb || echo "TC CHANGE FAILED"
	sudo tc qdisc show dev lo
	for v in asis ordered linked adaptive; do
		trace pin "$v" "taskset -c 0"
		trace tbf "$v" ""
	done
else
	echo "NO BPFTRACE"
fi
sudo tc -s qdisc show dev lo
sudo tc qdisc del dev lo root

# Totals per case and variant. rate = received datagrams per second of the
# receiver's span (first receive call to last datagram).
awk '{
	key = $1 " " $3
	for (i = 1; i <= NF; i++) {
		split($i, kv, "=")
		if (kv[1] == "received") rec[key] += kv[2]
		if (kv[1] == "inversions") inv[key] += kv[2]
		if (kv[1] == "max_displacement" && kv[2] > md[key]) md[key] = kv[2]
		if (kv[1] == "last_arrival_us") { span[key] += kv[2]; r = kv[2] }
		if (kv[1] == "send_us") snd[key] += kv[2]
		if (kv[1] == "received") got = kv[2]
	}
	n[key]++
}
END {
	for (k in n) printf "RESULT case=%s runs=%d received=%d inversions=%d max_displacement=%d mean_span_ms=%.1f mean_send_ms=%.1f\n", k, n[k], rec[k], inv[k], md[k], span[k] / n[k] / 1000, snd[k] / n[k] / 1000
}' "$OUT" | sort
