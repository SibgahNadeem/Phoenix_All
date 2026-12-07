# Deploying Phoenix on two computers (Option A: Docker Compose per computer, published ports)

Zone A = computer A runs `n1`-`n3` and the dashboard. Zone B = computer B runs `n4`-`n6`, the workload
generator and the healing checker. Every node advertises `HOST_x:port`, which the other computer can reach,
and never its container IP.

## 1. Prerequisites (both computers)
- Docker Engine with the compose plugin (`docker compose version`).
- The repository is checked out at the same path on both computers (default `~/Phoenix`, used by `scripts/chaos.sh` over ssh).
- Ports 7001-7006/tcp and 8080/tcp are open in the host firewall. Wi-Fi client isolation is off (a wired LAN is preferred).
- The IP addresses are static or DHCP-reserved.

## 2. Configure
```bash
cp deploy/.env.example deploy/.env      # on both computers, identical file
# edit HOST_A / HOST_B, and the timeouts once you have measured the network (step 4)
```
Every address and parameter comes from `deploy/.env`; there are no hardcoded IPs.

## 3. Build the images (on both computers, or build once and `docker save | ssh B docker load`)
```bash
docker build --target node      -t phoenix/node:latest .
docker build --target dashboard -t phoenix/dashboard:latest .
docker build --target tools     -t phoenix/tools:latest .
# no apt access on the build host? add --build-arg NETTOOLS=0 (the image then has no tc/iptables;
# use chaos.sh --partition api --lossy api)
```

## 4. Measure the network (week-1 requirement)
```bash
# on A:  iperf3 -s
# on B:
scripts/measure_network.sh deploy/.env       # appends RTT mean/p99 and bandwidth to results/network.txt
```
Choose `PHOENIX_T_RPC` well above the RTT p99, and `PHOENIX_T_SUSPECT` at 10x the RTT jitter or more
(see X1). The minimum rebuild time is roughly data size / bandwidth (see X5).

## 5. Start
```bash
# computer A
docker compose --env-file deploy/.env -f deploy/compose.zone-a.yml up -d
# computer B
docker compose --env-file deploy/.env -f deploy/compose.zone-b.yml up -d n4 n5 n6
```
Open `http://HOST_A:8080` to see the dashboard: the health meter, the ring, nodes per zone, pending hints,
repair traffic per mechanism and the event timeline.
Check membership: `curl -s HOST_A:7001/health | python3 -m json.tool | grep -A3 '"n4"'` should show `ALIVE`.

## 6. Run the workload, chaos and the checker (all on B, so every timestamp comes from one clock)
```bash
docker compose --env-file deploy/.env -f deploy/compose.zone-b.yml run --rm -d workload-gen
SSH_A="ssh user@$HOST_A" scripts/chaos.sh --seed 7 --duration 120 --env deploy/.env
docker compose --env-file deploy/.env -f deploy/compose.zone-b.yml run --rm healing-checker
```
The history is written to `results/deployment/history.jsonl`, the chaos log to `results/chaos-seed7.log`
and the checker report to `results/deployment/checker.json`. The checker prints the spec 05 format and `RESULT: PASS|FAIL`.

## 7. Manual fault injection (spec 03 §4)
| Fault | Command |
|---|---|
| Crash a node | `docker kill phoenix-n2-1` |
| Return with its old disk | `docker start phoenix-n2-1` |
| Return with an empty disk | `docker rm -f phoenix-n2-1 && docker volume rm phoenix_n2-data && docker compose --env-file deploy/.env -f deploy/compose.zone-a.yml up -d n2` |
| Crash computer B | `docker compose --env-file deploy/.env -f deploy/compose.zone-b.yml kill` |
| Partition A and B (on B) | `sudo iptables -I INPUT -s $HOST_A -j DROP; sudo iptables -I OUTPUT -d $HOST_A -j DROP` (undo with `-D`) |
| Partition without root | `curl -XPOST HOST:700x/admin/faults -d '{"drop":["zone:A"]}'` on every B node (and `zone:B` on A nodes); `curl -XDELETE .../admin/faults` heals it |
| Slow or lossy link | `docker exec phoenix-n2-1 tc qdisc add dev eth0 root netem delay 80ms 30ms loss 3%` |

`restart: "no"` keeps crashed containers down. Never use `docker compose down -v` between runs unless you intend to wipe all data.

## 8. Single-machine variants
- `deploy/compose.single.yml`: all 6 nodes plus the dashboard and tools on one Docker host. Nodes advertise their service names.
- `deploy/compose.single-hostnet.yml`: host networking on 127.0.0.1:7001-7006 (Linux). Used by
  `scripts/docker_smoke.sh` (start, gossip, kill/start, volume wipe, checker) and by `scripts/docker_chaos_local.sh SEED DURATION`
  (chaos.sh with `--partition api --lossy api` plus the workload and checker). Never use `tc` with host networking,
  because `eth0` would be the host's NIC.

## Week-1 checklist
- [ ] Docker runs on both computers. The image builds on both, or is moved with `docker save`/`load`.
- [ ] `ping` and `iperf3` between the hosts work. RTT and bandwidth are recorded in `results/network.txt`.
- [ ] A container on A reaches a container on B: `curl HOST_B:7004/health` from A, and all 6 nodes are `ALIVE` in `/health`.
- [ ] All addresses and parameters come from `deploy/.env`.
- [ ] `docker kill` + `docker start` keeps the data (`keys_local` in `/health` is unchanged). Deleting the volume really empties the node (`keys_local` = 0 right after start, then the node is rebuilt).
- [ ] This README lets another team reproduce the setup.

## Troubleshooting
| Symptom | Likely cause |
|---|---|
| Nodes on A and B never see each other | Wi-Fi client isolation, host firewall, or a wrong `HOST_A`/`HOST_B` |
| Nodes keep flipping to SUSPECT | `PHOENIX_T_SUSPECT` too small for the measured jitter |
| Data gone after a restart | `docker compose down -v`, or the volume is not mounted at `/data` |
| A killed node comes back by itself | A restart policy other than `"no"` |
