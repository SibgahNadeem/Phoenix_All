# Experiments

| Script | Experiment | Modes | Output (results/eval/) |
|---|---|---|---|
| `x1_failure_detection.py` | X1 detection latency, false SUSPECT/DEAD per hour vs T_suspect, T_gossip, jitter | sim, local | `x1_*.csv` |
| `x2_reachability.py` | X2 success rate per zone: 0/1/2 nodes down, computer B down, A\|B partition; strict vs sloppy | sim, local | `x2_*` |
| `x3_transient_healing.py` | X3 time-to-heal, stale reads, repair bytes vs outage length; hints on/off | sim, local | `x3_*` |
| `x4_antientropy.py` | X4 Merkle bytes vs divergent keys and depth; naive full-range baseline | sim | `x4_*` |
| `x5_rebuild.py` | X5 rebuild of a wiped node vs data size, throttle on/off; X7b (E8) throttle-rate trade-off | local | `x5_*`, `x7b_*` |
| `x6_staleness.py` | X6 PBS: P(stale) vs time since write, R/W, strict/sloppy; after a failure | sim | `x6_*` |
| `x7a_crdt.py` | X7a (E2) CRDT vs sibling merge through a partition: lost adds, resurrected removes, lost increments | sim | `x7a_*` |
| `health_timeseries.py` | Key figure: health meter through kill → restart → partition → heal → wipe, events marked | sim, local | `health_*` |
| `n5_throughput.py` | N5 ops/s, 80/20, 1 KB, closed loop | local | `n5_*` |
| `n3_n4_heal.py` | N3 (60 s outage, 100k records, heal ≤ 30 s), N4 (permanent loss, N replicas ≤ 5 min) | local | `n3_n4_*` |
| `make_figures.py` | regenerates every PNG in `results/figures/` | | |
| `summarize.py` | writes `results/SUMMARY.md` (tables of the numbers) | | |

Modes:
- `--mode sim`: the deterministic simulated network in virtual time.
- `--mode local`: 6 real node processes on 127.0.0.1. This is a single machine: the partition is injected with
  `/admin/faults` and all processes share the CPU and disk.
- **2-computer runs (`deploy`):** start the deployment (`deploy/README.md`). Then:
  - run the workload with `docker compose ... run workload-gen` (history in `results/deployment/`);
  - inject the scenario of X1/X2/X3/X5 with `scripts/chaos.sh` or the manual commands in `deploy/README.md`;
  - check with `healing-checker`.
  The `local` code paths (`LocalEnv` in `common.py`) are the reference for what to measure. Point a `PhoenixClient` at
  `HOST_A:7001…HOST_B:7006` and replace `lc.kill(n)` with `docker kill` over ssh. For N5 against the deployment, run
  `python -m phoenix.workload_cli bench --seeds HOST_A:7001 --duration 30 --concurrency 64`.

Use at least 5 repetitions (`--reps 5`, the default). Every CSV row has `mode` and `rep` columns.
