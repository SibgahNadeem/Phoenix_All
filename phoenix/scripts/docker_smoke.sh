#!/usr/bin/env bash
# Single-machine Docker verification (host networking): start, gossip, kill/start, volume wipe, heal, checker.
#   scripts/docker_smoke.sh            (uses deploy/compose.single-hostnet.yml, needs ports 7001-7006, 8080 free)
set -euo pipefail
cd "$(dirname "$0")/.."
DOCKER=${DOCKER:-docker}
F=deploy/compose.single-hostnet.yml
P=phoenix-hostnet
ENVF=$(mktemp)
cp deploy/.env.example "$ENVF"
sed -i 's/^PHOENIX_T_DEAD=.*/PHOENIX_T_DEAD=15/; s/^PHOENIX_T_AE=.*/PHOENIX_T_AE=3/; s/^WORKLOAD_DURATION=.*/WORKLOAD_DURATION=40/; s/^WORKLOAD_KEYS=.*/WORKLOAD_KEYS=60/; s/^WORKLOAD_CLIENTS_PER_ZONE=.*/WORKLOAD_CLIENTS_PER_ZONE=3/' "$ENVF"
C="$DOCKER compose --env-file $ENVF -f $F"
ts() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }
log() { echo "$(ts) $*"; curl -s -m 2 -X POST localhost:8080/api/event -H 'content-type: application/json' -d "{\"kind\":\"$1\",\"detail\":\"$2\",\"source\":\"docker_smoke\"}" >/dev/null || true; }
mkdir -p results/single-hostnet
$C down -v >/dev/null 2>&1 || true
log up "6 nodes + dashboard"; $C up -d n1 n2 n3 n4 n5 n6 dashboard
for i in $(seq 1 30); do
  n=$(curl -s -m 2 localhost:7001/health | python3 -c "import json,sys; v=json.load(sys.stdin)['membership_view']; print(sum(1 for x in v.values() if x['state']=='ALIVE'))" 2>/dev/null || echo 0)
  [ "$n" = "6" ] && break; sleep 1
done
echo "$(ts) gossip: n1 sees $n ALIVE members"; [ "$n" = "6" ] || { echo "gossip failed"; exit 1; }
curl -s -X PUT localhost:7001/kv/smoke -H 'content-type: application/json' -d '{"value":{"hello":"phoenix"}}'; echo
curl -s localhost:7005/kv/smoke; echo
$C run --rm -T workload-gen > results/single-hostnet/workload.log 2>&1 &
WL=$!
sleep 8;  log kill n2;  $DOCKER kill $P-n2-1 >/dev/null
sleep 8;  log start n2; $DOCKER start $P-n2-1 >/dev/null
sleep 6;  log wipe n5;  $DOCKER rm -f $P-n5-1 >/dev/null; $DOCKER volume rm ${P}_n5-data >/dev/null; $C up -d n5 >/dev/null 2>&1
wait $WL; tail -3 results/single-hostnet/workload.log
log quiet "checker"
$C run --rm -T healing-checker | tee results/single-hostnet/checker.txt
curl -s localhost:8080/api/state > results/single-hostnet/dashboard_state.json
echo "$(ts) keys on wiped node n5: $(curl -s localhost:7005/health | python3 -c 'import json,sys; print(json.load(sys.stdin).get("keys_local"))')"
[ "${KEEP:-0}" = "1" ] || $C down -v
