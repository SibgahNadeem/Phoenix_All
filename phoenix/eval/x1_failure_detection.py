"""X1 Failure detection: detection latency and false SUSPECT/DEAD per hour vs T_suspect, T_gossip and jitter.

sim mode:   virtual time; each configuration: (a) crash n4 and time SUSPECT/DEAD at every observer,
            (b) run 600 s (virtual) with injected jitter + 2% loss and count false transitions -> per hour.
local mode: real processes on one machine: SIGKILL n4 and poll the other nodes' membership views (50 ms).
"""
import asyncio
import time

from common import parser, write_csv, local_cluster

from phoenix.membership import DEAD, SUSPECT
from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config


def sim_detect(seed, T_gossip, T_suspect, T_dead, jitter):
    cfg = sim_config(T_gossip=T_gossip, T_suspect=T_suspect, T_dead=T_dead)

    async def sc():
        cl = SimCluster(seed=seed, cfg=cfg)
        cl.net.set_conditions(latency=0.001, jitter=jitter, loss=0.0)
        await cl.start(settle=max(3.0, 4 * T_gossip))
        await cl.crash("n4")
        t0 = cl.now
        s, d = {}, {}
        while cl.now - t0 < T_dead + 10 * T_gossip + 5:
            for n in cl.running_nodes():
                st = cl.nodes[n].membership.state("n4")
                if st in (SUSPECT, DEAD) and n not in s:
                    s[n] = cl.now - t0
                if st == DEAD and n not in d:
                    d[n] = cl.now - t0
            if len(d) == 5:
                break
            await asyncio.sleep(0.02)
        await cl.stop()
        return s, d
    return run_sim(sc)


def sim_false(seed, T_gossip, T_suspect, T_dead, jitter, loss, duration):
    cfg = sim_config(T_gossip=T_gossip, T_suspect=T_suspect, T_dead=T_dead)

    async def sc():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start(settle=max(3.0, 4 * T_gossip))
        cl.net.set_conditions(latency=0.001, jitter=jitter, loss=loss)
        n0 = {n: len(cl.nodes[n].membership.events) for n in cl.nodes}
        await asyncio.sleep(duration)
        evs = [e for n in cl.nodes for e in cl.nodes[n].membership.events[n0[n]:]]
        await cl.stop()
        return evs
    evs = run_sim(sc)
    return sum(1 for e in evs if e[3] == SUSPECT), sum(1 for e in evs if e[3] == DEAD)


def run_sim_mode(a):
    rows_d, rows_f = [], []
    T_dead = 10.0
    grid_ts = [0.5, 1.0, 2.0, 3.0, 6.0]
    grid_tg = [0.25, 0.5, 1.0]
    jitters = [0.0, 0.05, 0.2, 0.5, 1.0]
    dur = 600.0 if not a.quick else 120.0
    for rep in range(a.reps):
        seed = a.seed + rep
        for tg, ts in [(0.5, x) for x in grid_ts] + [(g, 3.0) for g in grid_tg if g != 0.5]:
            s, d = sim_detect(seed, tg, ts, T_dead, 0.0)
            for n in s:
                rows_d.append({"mode": "sim", "rep": rep, "T_gossip": tg, "T_suspect": ts, "T_dead": T_dead,
                               "observer": n, "t_suspect_s": round(s[n], 3), "t_dead_s": round(d.get(n, float("nan")), 3)})
        for j in jitters:
            for ts in grid_ts:
                fs, fd = sim_false(seed, 0.5, ts, T_dead, j, 0.02, dur)
                rows_f.append({"mode": "sim", "rep": rep, "T_gossip": 0.5, "T_suspect": ts, "jitter_ms": int(j * 1000),
                               "loss": 0.02, "duration_s": dur, "false_suspect": fs, "false_dead": fd,
                               "false_suspect_per_hour": round(fs * 3600 / dur, 1),
                               "false_dead_per_hour": round(fd * 3600 / dur, 1)})
                print(rows_f[-1], flush=True)
    write_csv("x1_detection_sim.csv", rows_d)
    write_csv("x1_false_suspicion_sim.csv", rows_f)


async def run_local_mode(a):
    rows = []
    for rep in range(a.reps):
        env = {"PHOENIX_T_SUSPECT": "3", "PHOENIX_T_DEAD": "10", "PHOENIX_T_GOSSIP": "0.5"}
        async with local_cluster(env=env, base_port=a.base_port) as (lc, client):
            await asyncio.sleep(2)
            lc.kill("n4")
            t0 = time.time()
            s, d = {}, {}
            others = ["n1", "n2", "n3", "n5", "n6"]
            while time.time() - t0 < 20 and len(d) < 5:
                async def poll(n):
                    try:
                        v = (await client.json(lc.addr(n), "/health"))["membership_view"]["n4"]["state"]
                    except Exception:
                        return
                    t = time.time() - t0
                    if v in ("SUSPECT", "DEAD") and n not in s:
                        s[n] = t
                    if v == "DEAD" and n not in d:
                        d[n] = t
                await asyncio.gather(*[poll(n) for n in others])
                await asyncio.sleep(0.05)
            for n in others:
                rows.append({"mode": "local", "rep": rep, "T_gossip": 0.5, "T_suspect": 3.0, "T_dead": 10.0,
                             "observer": n, "t_suspect_s": round(s.get(n, float("nan")), 3),
                             "t_dead_s": round(d.get(n, float("nan")), 3)})
            print(rows[-5:], flush=True)
    write_csv("x1_detection_local.csv", rows)


if __name__ == "__main__":
    a = parser("X1 failure detection").parse_args()
    if a.mode == "sim":
        run_sim_mode(a)
    elif a.mode == "local":
        asyncio.run(run_local_mode(a))
    else:
        raise SystemExit("deploy mode: use --mode local code path against the 2-computer cluster (see eval/README.md)")
