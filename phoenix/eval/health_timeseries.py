"""Key figure: the cluster health meter (% of keys fully replicated) over time while the workload runs
through kill -> restart -> A|B partition -> heal -> disk wipe (Phoenix rebuild), with fault events marked.

local mode: 6 real node processes on ONE machine; the partition is injected with each node's
/admin/faults hook (zone drop), because iptables between two hosts is not available on one machine.
sim mode:   the same schedule on the simulated network (virtual time).
"""
import asyncio
import time

from common import parser, write_csv, SimEnv, LocalEnv, local_cluster

from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.workload import CartWorkload

SCHEDULE = [(15, "kill", "n2"), (35, "start", "n2"), (55, "partition", "A|B"), (75, "heal", "A|B"),
            (95, "wipe", "n5"), (140, "end", "")]


async def run(env, rep, rows, evrows):
    clients = [(f"c{z}{i}", z, env.zone_nodes(z)) for z in ("A", "B") for i in range(3)]
    wl = CartWorkload(env.caller, clients, env.now, keys=300, rate=5.0, seed=rep + 1, pad=200, coord_tries=3)
    t0 = env.now()
    task = asyncio.get_running_loop().create_task(wl.run(SCHEDULE[-1][0] - 5))

    async def sampler():
        while env.now() - t0 < SCHEDULE[-1][0]:
            h = await env.health()
            rb = h.get("repair_bytes") or (env.cl.repair_bytes() if env.mode == "sim" else {})
            rows.append({"mode": env.mode, "rep": rep, "t_s": round(env.now() - t0, 2), "health_pct": round(h["pct"], 2),
                         "keys": h["keys"], "under": h["under"], "diverged": h["diverged"],
                         "hints": h.get("hints", sum(len(env.cl.nodes[n].store.hints) for n in env.cl.running_nodes())
                                        if env.mode == "sim" else None),
                         **{f"bytes_{m}": rb.get(m, 0) for m in ("hints", "readrepair", "antientropy", "rereplication", "handoff")}})
            await asyncio.sleep(1.0)
    st = asyncio.get_running_loop().create_task(sampler())
    for t, action, target in SCHEDULE:
        await asyncio.sleep(max(0.0, t0 + t - env.now()))
        if action == "kill":
            await env.kill(target)
        elif action == "start":
            await env.start(target)
        elif action == "partition":
            await env.partition()
        elif action == "heal":
            await env.heal()
        elif action == "wipe":
            await env.wipe(target)
        evrows.append({"mode": env.mode, "rep": rep, "t_s": round(env.now() - t0, 2), "event": action, "target": target})
    await task
    await st
    ok = sum(1 for h in wl.history if h["status"] == "ok")
    print(f"rep {rep}: ops={len(wl.history)} ok={ok}", flush=True)


def main(a):
    rows, ev = [], []
    if a.mode == "sim":
        for rep in range(a.reps):
            async def sc():
                cl = SimCluster(seed=a.seed + rep, cfg=sim_config(T_dead=60.0, T_ae=5.0, T_health=1.0))
                await cl.start()
                await run(SimEnv(cl), rep, rows, ev)
                await cl.stop()
            run_sim(sc)
        write_csv("health_timeseries_sim.csv", rows)
        write_csv("health_events_sim.csv", ev)
    else:
        async def loc():
            for rep in range(a.reps):
                env = {"PHOENIX_T_DEAD": "60", "PHOENIX_T_AE": "5"}
                async with local_cluster(env=env, base_port=a.base_port) as (lc, client):
                    await run(LocalEnv(lc, client), rep, rows, ev)
                write_csv("health_timeseries_local.csv", rows)
                write_csv("health_events_local.csv", ev)
        asyncio.run(loc())


if __name__ == "__main__":
    main(parser("health meter time series").parse_args())
