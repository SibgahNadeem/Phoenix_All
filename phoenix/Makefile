# Phoenix - common tasks.  PY can point at a venv:  make test PY=.venv/bin/python
PY ?= python3
RUNS ?= 200
SEED ?= 1
REPS ?= 5

.PHONY: help install test test-fast chaos-suite chaos-one experiments experiments-sim experiments-local summary figures \
        docker-build docker-smoke docker-chaos-local local-cluster clean

help:
	@echo "make install | test | chaos-suite [RUNS=200 SEED=1] | chaos-one SEED=S | experiments | figures"
	@echo "make docker-build | docker-smoke | docker-chaos-local SEED=S"

install:
	$(PY) -m pip install -r requirements-dev.txt

# all spec-05 tests (§2.1-2.6, mutation tests, 10 chaos seeds, storage, HTTP integration); < 10 min
test:
	$(PY) -m pytest -q

test-fast:
	$(PY) -m pytest -q -x --ignore=tests/test_chaos.py --ignore=tests/test_integration_http.py

# TestChaosHeal N times (default 200) with a pass-rate report; replay a seed with `make chaos-one SEED=S`
chaos-suite:
	$(PY) -m phoenix.sim.chaos --runs $(RUNS) --seed $(SEED) --out results/chaos/chaos_runs.jsonl | tee results/chaos/chaos_suite_$(RUNS).txt

chaos-one:
	$(PY) -m phoenix.sim.chaos --runs 1 --seed $(SEED)

experiments-sim:
	$(PY) eval/x1_failure_detection.py --mode sim --reps $(REPS)
	$(PY) eval/x2_reachability.py      --mode sim --reps $(REPS)
	$(PY) eval/x3_transient_healing.py --mode sim --reps $(REPS)
	$(PY) eval/x4_antientropy.py       --mode sim --reps $(REPS)
	$(PY) eval/x6_staleness.py         --mode sim --reps $(REPS)
	$(PY) eval/x7a_crdt.py             --mode sim --reps $(REPS)
	$(PY) eval/health_timeseries.py    --mode sim --reps $(REPS)

# real processes on this machine (single machine); takes ~1.5 h
experiments-local:
	$(PY) eval/x5_rebuild.py           --mode local --reps $(REPS) --which all
	$(PY) eval/health_timeseries.py    --mode local --reps $(REPS)
	$(PY) eval/n5_throughput.py        --mode local --reps $(REPS)
	$(PY) eval/n3_n4_heal.py           --mode local --reps 3
	$(PY) eval/x1_failure_detection.py --mode local --reps $(REPS)
	$(PY) eval/x3_transient_healing.py --mode local --reps $(REPS)
	$(PY) eval/x2_reachability.py      --mode local --reps $(REPS)

experiments: experiments-sim experiments-local summary figures

summary:
	$(PY) eval/summarize.py

figures:
	$(PY) eval/make_figures.py

docker-build:
	docker build --target node      -t phoenix/node:latest .
	docker build --target dashboard -t phoenix/dashboard:latest .
	docker build --target tools     -t phoenix/tools:latest .

docker-smoke:
	scripts/docker_smoke.sh

docker-chaos-local:
	scripts/docker_chaos_local.sh $(SEED) 90

# 6 local node processes on 127.0.0.1:7001-7006 + dashboard on :8080 (Ctrl-C to stop)
local-cluster:
	$(PY) -c "import time; from phoenix.localcluster import LocalCluster; lc=LocalCluster('data/local'); lc.start(); print('nodes on 7001-7006'); time.sleep(10**9)" & \
	sleep 2; $(PY) -m phoenix.dashboard.server --listen 127.0.0.1:8080 --seeds 127.0.0.1:7001

clean:
	rm -rf .pytest_cache **/__pycache__ data
