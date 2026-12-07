#!/usr/bin/env bash
# Phoenix chaos script: a seeded random fault schedule across both computers.
#
#   scripts/chaos.sh --seed S --duration D [--env deploy/.env] [--project phoenix]
#                    [--partition iptables|api] [--lossy tc|api] [--log results/chaos-S.log] [--dry-run]
#
# Runs on ONE machine (default: computer B, next to the workload generator, so all timestamps share a clock).
# Commands for zone-A nodes run on HOST_A via ssh ("$SSH_A", default "ssh $SSH_USER@$HOST_A"); zone-B nodes run
# locally. Set SSH_A=local / SSH_B=local to run a host's commands locally (single-machine testing).
#
# Faults (one every 3-10 s, chosen with bash $RANDOM seeded by S, so the schedule is reproducible):
#   kill <node>       docker kill            (at most 2 nodes down at once)
#   start <node>      docker start           (old disk)
#   wipe <node>       docker rm -f + volume rm + compose up -d   (empty disk, max one per run)
#   partition A|B     iptables DROP between HOST_A and HOST_B on B (or the /admin/faults API), held 5-20 s
#   lossy <node>      tc netem delay 80ms 30ms loss 3% inside the container (or /admin/faults), held 5-15 s
# At the end every fault is healed (partition lifted, netem removed, every down node started) and a final
# "quiet" event is logged; then run the healing checker.
# Single machine (deploy/compose.single-hostnet.yml): SSH_A=local COMPOSE_A=COMPOSE_B=deploy/compose.single-hostnet.yml
#   --project phoenix-hostnet --partition api --lossy api   (NEVER use tc with host networking: eth0 is the host NIC).
# Every action is logged with a UTC timestamp to the log file and posted to the dashboard (/api/event).
set -uo pipefail
cd "$(dirname "$0")/.."
SEED=1; DURATION=120; ENVF=deploy/.env; PROJECT=phoenix; PART=iptables; LOSSY=tc; LOG=""; DRY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --seed) SEED=$2; shift 2;; --duration) DURATION=$2; shift 2;; --env) ENVF=$2; shift 2;;
    --project) PROJECT=$2; shift 2;; --partition) PART=$2; shift 2;; --lossy) LOSSY=$2; shift 2;;
    --log) LOG=$2; shift 2;; --dry-run) DRY=1; shift;;
    -h|--help) sed -n 2,22p "$0"; exit 0;;
    *) echo "unknown arg $1"; exit 2;;
  esac
done
[ -f "$ENVF" ] && { set -a; . "$ENVF"; set +a; }
: "${HOST_A:?HOST_A not set (deploy/.env)}"; : "${HOST_B:?HOST_B not set (deploy/.env)}"
SSH_USER=${SSH_USER:-$USER}
SSH_A=${SSH_A:-"ssh -o BatchMode=yes $SSH_USER@$HOST_A"}
SSH_B=${SSH_B:-local}
DOCKER=${DOCKER:-docker}
DASH=${DASHBOARD:-$HOST_A:8080}
LOG=${LOG:-results/chaos-seed$SEED.log}
mkdir -p "$(dirname "$LOG")"
RANDOM=$SEED

ZONE_A=(n1 n2 n3); ZONE_B=(n4 n5 n6); ALL=(n1 n2 n3 n4 n5 n6)
port() { echo $((7000 + ${1#n})); }
zone() { case $1 in n1|n2|n3) echo A;; *) echo B;; esac; }
host() { [ "$(zone "$1")" = A ] && echo "$HOST_A" || echo "$HOST_B"; }
compose_file() { [ "$(zone "$1")" = A ] && echo "${COMPOSE_A:-deploy/compose.zone-a.yml}" || echo "${COMPOSE_B:-deploy/compose.zone-b.yml}"; }
ts() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }

on() {  # on A|B <command...>
  local where=$1; shift
  local via; [ "$where" = A ] && via=$SSH_A || via=$SSH_B
  if [ "$DRY" = 1 ]; then echo "    [dry-run $where] $*"; return 0; fi
  if [ "$via" = local ]; then bash -c "$*"; else $via "cd ${REMOTE_DIR:-~/Phoenix} && $*"; fi
}
log() {  # log kind detail
  local line="$(ts) seed=$SEED $1 $2"
  echo "$line" | tee -a "$LOG"
  [ "$DRY" = 1 ] || curl -s -m 2 -X POST "http://$DASH/api/event" -H 'content-type: application/json' \
      -d "{\"kind\":\"$1\",\"detail\":\"$2\",\"source\":\"chaos.sh seed=$SEED\"}" >/dev/null 2>&1 || true
}
api_faults() {  # api_faults <node> <json|DELETE>
  local n=$1 body=$2 addr="$(host "$1"):$(port "$1")"
  [ "$DRY" = 1 ] && { echo "    [dry-run] faults $n $body"; return; }
  if [ "$body" = DELETE ]; then curl -s -m 3 -X DELETE "http://$addr/admin/faults" >/dev/null
  else curl -s -m 3 -X POST "http://$addr/admin/faults" -H 'content-type: application/json' -d "$body" >/dev/null; fi
}

declare -A DOWN=(); WIPED=0; PARTITIONED=0; PART_UNTIL=0; declare -A LOSSY_UNTIL=()
ndown() { echo ${#DOWN[@]}; }

do_kill()  { log kill "$1";  on "$(zone "$1")" "$DOCKER kill ${PROJECT}-$1-1 >/dev/null"; DOWN[$1]=1; }
do_start() { log start "$1"; on "$(zone "$1")" "$DOCKER start ${PROJECT}-$1-1 >/dev/null"; unset "DOWN[$1]"; }
do_wipe()  {
  log wipe "$1"
  on "$(zone "$1")" "$DOCKER rm -f ${PROJECT}-$1-1 >/dev/null; $DOCKER volume rm ${PROJECT}_$1-data >/dev/null; \
     $DOCKER compose --env-file $ENVF -f $(compose_file "$1") up -d $1 >/dev/null 2>&1"
  unset "DOWN[$1]"; WIPED=1
}
part_on() {
  log partition "A|B"
  if [ "$PART" = iptables ]; then
    on B "sudo iptables -I INPUT -s $HOST_A -j DROP && sudo iptables -I OUTPUT -d $HOST_A -j DROP"
  else
    for n in "${ZONE_A[@]}"; do api_faults "$n" '{"drop":["zone:B"]}'; done
    for n in "${ZONE_B[@]}"; do api_faults "$n" '{"drop":["zone:A"]}'; done
  fi
  PARTITIONED=1
}
part_off() {
  log heal_partition "A|B"
  if [ "$PART" = iptables ]; then
    on B "sudo iptables -D INPUT -s $HOST_A -j DROP; sudo iptables -D OUTPUT -d $HOST_A -j DROP"
  else
    for n in "${ALL[@]}"; do api_faults "$n" DELETE; done
  fi
  PARTITIONED=0
}
lossy_on() {
  log lossy "$1"
  if [ "$LOSSY" = tc ]; then on "$(zone "$1")" "$DOCKER exec ${PROJECT}-$1-1 tc qdisc add dev eth0 root netem delay 80ms 30ms loss 3%"
  else api_faults "$1" '{"delay_ms":80,"jitter_ms":30,"loss":0.03}'; fi
}
lossy_off() {
  log heal_lossy "$1"
  if [ "$LOSSY" = tc ]; then on "$(zone "$1")" "$DOCKER exec ${PROJECT}-$1-1 tc qdisc del dev eth0 root 2>/dev/null || true"
  else api_faults "$1" DELETE; fi
}

log chaos_start "duration=${DURATION}s partition=$PART lossy=$LOSSY project=$PROJECT"
START=$(date +%s); now() { echo $(( $(date +%s) - START )); }
while [ "$(now)" -lt "$DURATION" ]; do
  # expire timed faults
  if [ "$PARTITIONED" = 1 ] && [ "$(now)" -ge "$PART_UNTIL" ]; then part_off; fi
  for n in "${!LOSSY_UNTIL[@]}"; do
    if [ "$(now)" -ge "${LOSSY_UNTIL[$n]}" ]; then lossy_off "$n"; unset "LOSSY_UNTIL[$n]"; fi
  done
  r=$((RANDOM % 100)); n=${ALL[$((RANDOM % 6))]}
  if   [ $r -lt 30 ]; then   # kill
    if [ -z "${DOWN[$n]:-}" ] && [ "$(ndown)" -lt 2 ]; then do_kill "$n"; fi
  elif [ $r -lt 55 ]; then   # start a down node
    for d in "${!DOWN[@]}"; do do_start "$d"; break; done
  elif [ $r -lt 65 ]; then   # wipe
    if [ "$WIPED" = 0 ] && [ -z "${DOWN[$n]:-}" ] && [ "$(ndown)" -lt 2 ]; then do_wipe "$n"; fi
  elif [ $r -lt 82 ]; then   # partition
    if [ "$PARTITIONED" = 0 ]; then PART_UNTIL=$(( $(now) + 5 + RANDOM % 16 )); part_on; fi
  else                       # lossy link
    if [ -z "${DOWN[$n]:-}" ] && [ -z "${LOSSY_UNTIL[$n]:-}" ]; then LOSSY_UNTIL[$n]=$(( $(now) + 5 + RANDOM % 11 )); lossy_on "$n"; fi
  fi
  sleep $((3 + RANDOM % 8))
done
# heal everything
[ "$PARTITIONED" = 1 ] && part_off
for n in "${!LOSSY_UNTIL[@]}"; do lossy_off "$n"; done
for d in "${!DOWN[@]}"; do do_start "$d"; done
log quiet "all faults healed; run the healing checker now"
