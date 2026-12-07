#!/usr/bin/env bash
# Run scripts/chaos.sh against the single-machine host-network Docker deployment, with the workload
# generator running concurrently, then the healing checker.   scripts/docker_chaos_local.sh SEED DURATION
set -uo pipefail
cd "$(dirname "$0")/.."
SEED=${1:-1}; DUR=${2:-90}
DOCKER=${DOCKER:-docker}
F=deploy/compose.single-hostnet.yml
ENVF=results/single-hostnet/test.env
mkdir -p results/single-hostnet
cp deploy/.env.example "$ENVF"
sed -i "s/^HOST_A=.*/HOST_A=127.0.0.1/; s/^HOST_B=.*/HOST_B=127.0.0.1/; s/^PHOENIX_T_DEAD=.*/PHOENIX_T_DEAD=20/; s/^PHOENIX_T_AE=.*/PHOENIX_T_AE=3/; s/^WORKLOAD_DURATION=.*/WORKLOAD_DURATION=$((DUR+10))/; s/^WORKLOAD_KEYS=.*/WORKLOAD_KEYS=100/; s/^WORKLOAD_SEED=.*/WORKLOAD_SEED=$SEED/" "$ENVF"
C="$DOCKER compose --env-file $ENVF -f $F"
$C down -v >/dev/null 2>&1; $C up -d n1 n2 n3 n4 n5 n6 dashboard >/dev/null 2>&1
sleep 5
$C run --rm -T workload-gen > results/single-hostnet/chaos-workload-seed$SEED.log 2>&1 &
WL=$!
sleep 3
SSH_A=local SSH_B=local DOCKER="$DOCKER" COMPOSE_A=$F COMPOSE_B=$F DASHBOARD=127.0.0.1:8080 \
  scripts/chaos.sh --seed "$SEED" --duration "$DUR" --env "$ENVF" --project phoenix-hostnet \
  --partition api --lossy api --log results/single-hostnet/chaos-seed$SEED.log
wait $WL
$C run --rm -T healing-checker | tee results/single-hostnet/checker-seed$SEED.txt
curl -s localhost:8080/api/state > results/single-hostnet/dashboard-seed$SEED.json
[ "${KEEP:-0}" = 1 ] || $C down -v >/dev/null 2>&1
grep -q "RESULT: PASS" results/single-hostnet/checker-seed$SEED.txt
