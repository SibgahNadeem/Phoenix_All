"""X2 Reachability under faults: read/write success rate per zone over time.

Scenarios: none, 1 node down, 2 nodes down (same zone), 2 down (one per zone), computer B down, A|B partition;
each with sloppy and strict quorum (N=3, R=2, W=2).  Phases: 10 s baseline, 20 s fault, 10 s after recovery.
Clients: 3 per zone, each only talks to coordinators in its own zone (as a generator on that computer would).
With "computer B down" the zone-B clients are counted as unavailable too (they run on B).
"""
import asyncio

from common import parser, write_csv, SimEnv, LocalEnv, local_cluster

from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.workload import CartWorkload

SCEN = {
    "none": [],
    "1_down": ["n4"],
    "2_down_same_zone": ["n4", "n5"],
    "2_down_cross_zone": ["n2", "n5"],
    "computer_B_down": ["n4", "n5", "n6"],
    "partition_AB": "partition",
}
PH = (10.0, 20.0, 10.0)


async def scenario(env, name, sloppy, seed, rows_ts, rows_sum, rep, rate=5.0):
    clients = [(f"c{z}{i}", z, env.zone_nodes(z)) for z in ("A", "B") for i in range(3)]
    wl = CartWorkload(env.caller, clients, env.now, keys=40, rate=rate, seed=seed, sloppy=sloppy,
                      coord_tries=3)   # a client tries every coordinator of its own zone
    t0 = env.now()
    task = asyncio.get_running_loop().create_task(wl.run(sum(PH)))
    await asyncio.sleep(PH[0])
    f = SCEN[name]
    t_fault = env.now()
    if f == "partition":
        await env.partition()
    else:
        for n in f:
            await env.kill(n)
    await asyncio.sleep(max(0.0, PH[1] - (env.now() - t_fault)))
    t_rec = env.now()
    if f == "partition":
        await env.heal()
    else:
        for n in f:
            await env.start(n)
    await task
    q = "sloppy" if sloppy else "strict"
    for h in wl.history:
        h["rel"] = h["t0"] - t0
    # time series (1 s bins)
    nb = int(sum(PH)) + 1
    for z in ("A", "B"):
        for kind in ("reads", "writes"):
            ops = [h for h in wl.history if h["zone"] == z and (h["op"] == "get") == (kind == "reads")]
            dead_clients = name == "computer_B_down" and z == "B"
            for b in range(nb):
                inb = [h for h in ops if b <= h["rel"] < b + 1]
                if dead_clients and t_fault - t0 <= b < t_rec - t0:
                    succ = 0.0
                else:
                    succ = (sum(1 for h in inb if h["status"] == "ok") / len(inb)) if inb else None
                rows_ts.append({"mode": env.mode, "scenario": name, "quorum": q, "rep": rep, "zone": z, "kind": kind,
                                "t_s": b, "success": succ, "n": len(inb)})
            for ph, (lo, hi) in (("before", (0, t_fault - t0)), ("fault", (t_fault - t0, t_rec - t0)),
                                 ("after", (t_rec - t0, 1e9))):
                inp = [h for h in ops if lo <= h["rel"] < hi]
                ok = sum(1 for h in inp if h["status"] == "ok")
                if dead_clients and ph == "fault":
                    ok = 0
                rows_sum.append({"mode": env.mode, "scenario": name, "quorum": q, "rep": rep, "zone": z,
                                 "kind": kind, "phase": ph, "ops": len(inp), "ok": ok,
                                 "success": round(ok / len(inp), 4) if inp else None,
                                 "note": "zone-B clients run on computer B (down)" if dead_clients and ph == "fault" else ""})


def run_sim_mode(a):
    rows_ts, rows_sum = [], []
    for rep in range(a.reps):
        for name in SCEN:
            for sloppy in (True, False):
                async def sc():
                    cl = SimCluster(seed=a.seed + rep, cfg=sim_config(T_dead=60.0))
                    await cl.start()
                    await scenario(SimEnv(cl), name, sloppy, a.seed + rep, rows_ts, rows_sum, rep)
                    await cl.stop()
                run_sim(sc)
            print("rep", rep, name, "done", flush=True)
    write_csv("x2_reachability_sim_timeseries.csv", rows_ts)
    write_csv("x2_reachability_sim_summary.csv", rows_sum)


async def run_local_mode(a):
    rows_ts, rows_sum = [], []
    for rep in range(a.reps):
        for name in SCEN:
            for sloppy in (True, False):
                async with local_cluster(env={"PHOENIX_T_DEAD": "60"}, base_port=a.base_port) as (lc, client):
                    await scenario(LocalEnv(lc, client), name, sloppy, a.seed + rep, rows_ts, rows_sum, rep)
                print("rep", rep, name, sloppy, "done", flush=True)
    write_csv("x2_reachability_local_timeseries.csv", rows_ts)
    write_csv("x2_reachability_local_summary.csv", rows_sum)


if __name__ == "__main__":
    a = parser("X2 reachability").parse_args()
    if a.mode == "sim":
        run_sim_mode(a)
    elif a.mode == "local":
        asyncio.run(run_local_mode(a))
    else:
        raise SystemExit("deploy mode: run the workload-gen container while chaos.sh injects the scenario; "
                         "eval/x2_reachability.py --mode local shows the analysis code")
