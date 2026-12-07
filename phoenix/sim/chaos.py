"""TestChaosHeal: random crashes, restarts, wipes, partitions and loss for
60 s (virtual) under a mixed cart workload, then heal and run the checker."""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import random
import sys
import time
import asyncio

from ..checker import check, format_report
from ..runtime import run_sim
from ..workload import CartWorkload
from .cluster import SimCluster, sim_config


async def _chaos(seed, duration=60.0, heal_bound=60.0, cfg_overrides=None, verbose=False, keys=30,
                 rate=4.0, allow_wipe=True, allow_permanent=True):
    rng = random.Random(seed)
    cfg = sim_config(**(cfg_overrides or {}))
    cl = SimCluster(seed=seed, cfg=cfg)
    await cl.start()
    clients = []
    by_zone = {}
    for z, ns in cl.zones.items():
        for i in range(3):
            cid = f"c{z}{i}"
            clients.append((cid, z, ns))
            by_zone.setdefault(z, []).append(cid)
    wl = CartWorkload(cl.client_call, clients, lambda: cl.now, keys=keys, rate=rate, seed=seed)
    t_start = cl.now
    wl_task = asyncio.get_running_loop().create_task(wl.run(duration))
    nodes = list(cl.zone_of)
    wiped = False
    partitioned_until = None
    lossy_until = None
    down_since = {}
    end = t_start + duration
    while cl.now < end - 2:
        await asyncio.sleep(rng.uniform(2.0, 6.0))
        if cl.now >= end - 2:
            break
        if partitioned_until and cl.now >= partitioned_until:
            cl.heal_partition()
            partitioned_until = None
        if lossy_until and cl.now >= lossy_until:
            cl.net.set_conditions(latency=0.0005, jitter=0.0002, loss=0.0)
            cl.log("net-normal")
            lossy_until = None
        r = rng.random()
        down = sorted(cl.down)
        up = [n for n in nodes if n not in cl.down]
        if r < 0.30 and len(down) < 2:
            n = rng.choice(up)
            await cl.crash(n)
            down_since[n] = cl.now
        elif r < 0.55 and down:
            n = rng.choice(down)
            await cl.restart(n)
        elif r < 0.65 and allow_wipe and not wiped and len(down) < 2:
            n = rng.choice(up)
            await cl.wipe(n)
            wiped = True
            await asyncio.sleep(rng.uniform(1.0, 4.0))
            await cl.restart(n)
        elif r < 0.80 and partitioned_until is None:
            cl.partition_zones(by_zone)
            partitioned_until = cl.now + rng.uniform(4.0, 15.0)
        elif r < 0.92 and lossy_until is None:
            cl.net.set_conditions(latency=0.002, jitter=0.2, loss=0.05)
            cl.log("net-lossy", "200ms jitter, 5% loss")
            lossy_until = cl.now + rng.uniform(3.0, 10.0)
    await wl_task
    t_stop = cl.now
    # ---- heal: stop all faults
    if partitioned_until:
        cl.heal_partition()
    cl.net.set_conditions(latency=0.0005, jitter=0.0002, loss=0.0)
    permanent = None
    if allow_permanent and cl.down and rng.random() < 0.25:
        permanent = sorted(cl.down)[0]          # this node never comes back
        cl.log("permanent-loss", permanent)
    for n in sorted(cl.down):
        if n != permanent:
            await cl.restart(n)
    exclude = {permanent} if permanent else set()
    tth = await cl.wait_converged(timeout=heal_bound, exclude=exclude)
    # grace period for temporary-replica GC and hint drain
    for _ in range(120):
        st = cl.state(exclude)
        hints = sum(len(cl.nodes[n].store.hints) for n in cl.running_nodes())
        if st["orphans"] == 0 and not st["under"] and not st["diverged"] and (hints == 0 or permanent):
            break
        await asyncio.sleep(1.0)
    live = [n for n in cl.running_nodes() if n not in exclude]
    rep = check(wl.history, cl.dumps(live), cl.members(exclude=exclude), cfg.N, cfg.V,
                time_to_heal=tth, heal_bound=heal_bound, repair_bytes=cl.repair_bytes(),
                run_name=f"chaos-seed-{seed}", t_stop=t_stop)
    rep["fault_log"] = cl.events
    rep["permanent_loss"] = permanent
    rep["sim_time"] = cl.now
    await cl.stop()
    return rep


def run_chaos(seed, **kw):
    return run_sim(_chaos, seed, **kw)


def _worker(args):
    seed, kw = args
    t0 = time.time()
    try:
        rep = run_chaos(seed, **kw)
    except Exception as e:  # report crashes of the harness as failures
        import traceback
        rep = {"run": f"chaos-seed-{seed}", "result": "ERROR", "error": traceback.format_exc()}
    rep["wall_s"] = round(time.time() - t0, 2)
    return rep


def suite(n_runs=200, first_seed=1, procs=None, out=None, **kw):
    procs = procs or max(1, (os.cpu_count() or 2))
    seeds = list(range(first_seed, first_seed + n_runs))
    with mp.get_context("fork").Pool(procs) as pool:
        reps = pool.map(_worker, [(s, kw) for s in seeds], chunksize=1)
    passed = sum(1 for r in reps if r.get("result") == "PASS")
    summary = {"runs": n_runs, "passed": passed, "pass_rate": passed / n_runs,
               "failed_seeds": [r["run"] for r in reps if r.get("result") != "PASS"]}
    if out:
        os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
        with open(out, "w") as f:
            for r in reps:
                f.write(json.dumps({k: v for k, v in r.items()}, default=str) + "\n")
    return summary, reps


def main(argv=None):
    ap = argparse.ArgumentParser(description="Phoenix simulated chaos suite (TestChaosHeal)")
    ap.add_argument("--runs", type=int, default=200)
    ap.add_argument("--seed", type=int, default=1, help="first seed (or the single seed with --runs 1)")
    ap.add_argument("--procs", type=int, default=None)
    ap.add_argument("--out", default="results/chaos/chaos_runs.jsonl")
    ap.add_argument("--duration", type=float, default=60.0)
    a = ap.parse_args(argv)
    t0 = time.time()
    if a.runs == 1:
        rep = run_chaos(a.seed, duration=a.duration)
        print(format_report(rep))
        print("fault log:", rep["fault_log"])
        return 0 if rep["result"] == "PASS" else 1
    summary, reps = suite(a.runs, a.seed, a.procs, a.out, duration=a.duration)
    for r in reps:
        if r.get("result") != "PASS":
            print("----", r.get("run"), r.get("result"))
            if "error" in r:
                print(r["error"])
            else:
                print(format_report(r))
    tth = sorted(r["time_to_heal"] for r in reps if r.get("time_to_heal") is not None)
    print(f"\nTestChaosHeal: {summary['passed']}/{summary['runs']} runs PASS "
          f"(pass rate {100 * summary['pass_rate']:.1f}%), wall {time.time() - t0:.0f}s")
    if tth:
        print(f"time_to_heal (virtual s): median {tth[len(tth) // 2]:.1f}  p95 {tth[int(0.95 * (len(tth) - 1))]:.1f}  max {tth[-1]:.1f}")
    print("replay a failed seed with: python -m phoenix.sim.chaos --runs 1 --seed <S>")
    return 0 if summary["pass_rate"] >= 0.99 else 1


if __name__ == "__main__":
    sys.exit(main())
