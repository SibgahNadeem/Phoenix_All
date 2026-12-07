"""X3 Healing after a transient failure: outage duration (5/30/120 s) x hinted handoff on/off.

Measures: time-to-heal (restart -> every key fully replicated and not diverged), stale-read rate during
healing (probe reads at R=1 plus the workload's R=2 reads), repair bytes per mechanism during healing.
"Hints off" also disables the handoff push of fallback copies (T_handoff_gc=3600 s), so that only
read repair and Merkle anti-entropy remain - the classic "no hints" baseline.
Uses the real defaults T_ae=10 s, T_dead=60 s (so the 120 s outage also triggers re-replication).
"""
import asyncio
import random

from common import parser, write_csv, SimEnv, LocalEnv, local_cluster

from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.vclock import descends
from phoenix.workload import CartWorkload


def latest_acked(history, key, t):
    best = None
    for h in history:
        if h["key"] == key and h["op"] in ("put", "del") and h["status"] == "ok" and h["t1"] < t:
            if best is None or h["t1"] > best["t1"]:
                best = h
    return best


def stale_rate(reads, history):
    n = stale = 0
    for r in reads:
        if r["status"] != "ok":
            continue
        w = latest_acked(history, r["key"], r["t0"])
        if not w:
            continue
        n += 1
        if not descends(r.get("ctx") or {}, w["vc"]):
            stale += 1
    return stale, n


async def experiment(env, outage, victim="n5", heal_timeout=240.0):
    clients = [(f"c{z}{i}", z, env.zone_nodes(z)) for z in ("A", "B") for i in range(3)]
    wl = CartWorkload(env.caller, clients, env.now, keys=150, rate=5.0, seed=7, write_frac=0.4, delete_frac=0.0,
                      coord_tries=3)
    total = 10 + outage + heal_timeout
    task = asyncio.get_running_loop().create_task(wl.run(total))
    await asyncio.sleep(10)
    await env.kill(victim)
    await asyncio.sleep(outage)
    if env.mode == "local":      # the victim is down, so its counters are not included
        rb0 = dict((await env.health())["repair_bytes"])
    else:                        # exclude the crashed node object; its restarted replacement starts from 0
        rb0 = {}
        for n, nd in env.cl.nodes.items():
            if n != victim:
                for m, b in nd.repair_bytes.items():
                    rb0[m] = rb0.get(m, 0) + b
    await env.start(victim)
    t_restart = env.now()
    probes = []
    rng = random.Random(3)
    all_nodes = env.zone_nodes("A") + env.zone_nodes("B")
    t_heal = None
    last_check = 0
    while env.now() - t_restart < heal_timeout:
        # probe read at R=1 through a random coordinator
        key = f"cart:{rng.randrange(150)}"
        node = rng.choice(all_nodes)
        t0 = env.now()
        try:
            res = await env.caller("probe", node, "client_get", {"key": key, "R": 1})
            probes.append({"key": key, "t0": t0, "status": "ok" if res.get("status") in ("ok", "not_found") else "fail",
                           "ctx": res.get("context", {})})
        except (ConnectionError, TimeoutError):
            pass
        await asyncio.sleep(0.05)
        if env.now() - last_check >= 0.5:
            last_check = env.now()
            h = await env.health()
            if h["under"] == 0 and h["diverged"] == 0 and h["keys"] > 0:
                t_heal = env.now() - t_restart
                break
    rb1 = dict((await env.health())["repair_bytes"]) if env.mode == "local" else dict(env.cl.repair_bytes())
    wl.stop_flag = True
    await task
    missed = sum(1 for h in wl.history if h["op"] == "put" and h["status"] == "ok" and t_restart - outage <= h["t0"] < t_restart)
    window_end = t_restart + (t_heal if t_heal is not None else heal_timeout)
    s1, n1 = stale_rate(probes, wl.history)
    wreads = [h for h in wl.history if h["op"] == "get" and t_restart <= h["t0"] < window_end]
    s2, n2 = stale_rate(wreads, wl.history)
    row = {"outage_s": outage, "time_to_heal_s": None if t_heal is None else round(t_heal, 2),
           "writes_missed": missed, "probe_reads_R1": n1, "stale_R1": s1,
           "stale_rate_R1": round(s1 / n1, 4) if n1 else None,
           "workload_reads_R2": n2, "stale_R2": s2, "stale_rate_R2": round(s2 / n2, 4) if n2 else None}
    for m in ("hints", "readrepair", "antientropy", "rereplication", "handoff"):
        row[f"bytes_{m}"] = rb1.get(m, 0) - rb0.get(m, 0)
    return row


def run_sim_mode(a):
    rows = []
    durs = [5, 30, 120] if not a.quick else [5, 30]
    for rep in range(a.reps):
        for hints in (True, False):
            for d in durs:
                async def sc():
                    cfg = sim_config(T_dead=60.0, T_ae=10.0, hinted_handoff=hints,
                                     T_handoff_gc=5.0 if hints else 3600.0)
                    cl = SimCluster(seed=a.seed + rep, cfg=cfg)
                    await cl.start()
                    r = await experiment(SimEnv(cl), d)
                    await cl.stop()
                    return r
                r = run_sim(sc)
                r.update({"mode": "sim", "rep": rep, "hints": hints})
                print(r, flush=True)
                rows.append(r)
    write_csv("x3_transient_healing_sim.csv", rows)


async def run_local_mode(a):
    rows = []
    durs = [5, 30] if not a.quick else [5]
    for rep in range(a.reps):
        for hints in (True, False):
            for d in durs:
                env = {"PHOENIX_T_DEAD": "60", "PHOENIX_T_AE": "10", "PHOENIX_HINTED_HANDOFF": "1" if hints else "0",
                       "PHOENIX_T_HANDOFF_GC": "5" if hints else "3600"}
                async with local_cluster(env=env, base_port=a.base_port) as (lc, client):
                    r = await experiment(LocalEnv(lc, client), d)
                r.update({"mode": "local", "rep": rep, "hints": hints})
                print(r, flush=True)
                rows.append(r)
    write_csv("x3_transient_healing_local.csv", rows)


if __name__ == "__main__":
    a = parser("X3 transient healing").parse_args()
    if a.mode == "sim":
        run_sim_mode(a)
    elif a.mode == "local":
        asyncio.run(run_local_mode(a))
    else:
        raise SystemExit("deploy mode: see eval/README.md")
