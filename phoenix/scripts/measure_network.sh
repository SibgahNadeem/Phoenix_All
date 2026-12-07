#!/usr/bin/env bash
# Week-1 network measurement between the two computers (run on B):  scripts/measure_network.sh [deploy/.env]
# Records ping RTT (mean / p99 over 200 probes) and iperf3 bandwidth both ways into results/network.txt.
# On A first start:  iperf3 -s   (or: docker run --rm --network host phoenix/node iperf3 -s, if NETTOOLS=1)
set -euo pipefail
cd "$(dirname "$0")/.."
ENVF=${1:-deploy/.env}; set -a; . "$ENVF"; set +a
OUT=results/network.txt; mkdir -p results
{
  echo "# network measurement $(date -u +%FT%TZ)  A=$HOST_A  B=$HOST_B  (run on $(hostname))"
  echo "## ping (200 probes, 0.2 s interval)"
  ping -c 200 -i 0.2 "$HOST_A" | tee /tmp/phx_ping.txt | tail -3
  grep -o 'time=[0-9.]*' /tmp/phx_ping.txt | cut -d= -f2 | sort -n | awk '{a[NR]=$1; s+=$1} END {
      printf "RTT mean %.3f ms  p50 %.3f ms  p99 %.3f ms  max %.3f ms  (n=%d)\n", s/NR, a[int(NR*0.5)], a[int(NR*0.99)], a[NR], NR}'
  echo "## iperf3 B -> A (10 s)"
  iperf3 -c "$HOST_A" -t 10 | tail -4
  echo "## iperf3 A -> B (10 s, reverse)"
  iperf3 -c "$HOST_A" -t 10 -R | tail -4
} | tee -a "$OUT"
echo "saved to $OUT - use RTT p99 and jitter to choose T_rpc / T_suspect (T_suspect >= ~10x jitter)"
