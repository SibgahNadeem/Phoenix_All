"""X6 Staleness (PBS): probability that a read misses the latest acknowledged write.

(a) no faults: write a fresh version (quorum W) of a fresh key, wait t, read it (quorum R) through a random
    coordinator; stale = the read's context does not descend the acked write's clock.
    Network: 1 ms + uniform 0-20 ms one-way delay per message (Wi-Fi-like), so replicas lag.
(b) recovery: n4 is down while 600 keys are written (W=2), then restarts; keys are read with R=1 at time t
    after the restart (each key read once).  Sloppy: hints exist and are delivered; strict: no hints, only
    read repair / Merkle anti-entropy (T_ae=10 s) repair n4.
"""
import asyncio
import random

from common import parser, write_csv

from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.vclock import descends

NODES = ["n1", "n2", "n3", "n4", "n5", "n6"]


def part_a(seed, trials):
    ts = [0.0, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.5]
    combos = [(1, 1), (1, 2), (2, 1), (2, 2), (1, 3), (3, 1)]

    async def sc():
        cl = SimCluster(seed=seed, cfg=sim_config(), latency=0.001, jitter=0.02)
        await cl.start()
        rng = random.Random(seed)
        rows = []
        kid = 0
        for R, W in combos:
            for sloppy in (True, False):
                for t in ts:
                    stale = n = 0
                    for _ in range(trials):
                        kid += 1
                        key = f"pbs:{kid}"
                        try:
                            w = await cl.put(key, {"x": kid}, None, via=rng.choice(NODES), W=W, sloppy=sloppy)
                        except (ConnectionError, TimeoutError):
                            continue
                        await asyncio.sleep(t)
                        try:
                            r = await cl.get(key, via=rng.choice(NODES), R=R, sloppy=sloppy)
                        except (ConnectionError, TimeoutError):
                            continue
                        n += 1
                        if not descends(r.get("context") or {}, w["context"]):
                            stale += 1
                    rows.append({"part": "no_faults", "R": R, "W": W, "R+W>N": R + W > 3,
                                 "quorum": "sloppy" if sloppy else "strict", "t_ms": t * 1000,
                                 "reads": n, "stale": stale, "p_stale": round(stale / n, 4) if n else None})
                    await asyncio.sleep(0.6)   # let in-flight replication finish between cells
        await cl.stop()
        return rows
    return run_sim(sc)


def part_b(seed, sloppy):
    ts = [0.0, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0]
    per = 75

    async def sc():
        cfg = sim_config(T_ae=10.0, T_dead=60.0, T_hint=1.0, T_handoff_gc=5.0)
        cl = SimCluster(seed=seed, cfg=cfg, latency=0.001, jitter=0.02)
        await cl.start()
        rng = random.Random(seed)
        # only keys that n4 replicates matter
        keys = [k for k in (f"rec:{i}" for i in range(20000)) if "n4" in cl.nodes["n1"].ring.lookup(k)[0]][:per * len(ts)]
        await cl.crash("n4")
        await asyncio.sleep(1.0)
        acked = {}
        for k in keys:
            try:
                w = await cl.put(k, {"k": k}, None, via=rng.choice(["n1", "n2", "n3", "n5", "n6"]), W=2, sloppy=sloppy)
                acked[k] = w["context"]
            except (ConnectionError, TimeoutError):
                pass
        await cl.restart("n4")
        t0 = cl.now
        rows = []
        for i, t in enumerate(ts):
            await asyncio.sleep(max(0.0, t0 + t - cl.now))
            batch = [k for k in keys[i * per:(i + 1) * per] if k in acked]

            async def rd(k):
                try:
                    r = await cl.get(k, via="n4", R=1, sloppy=sloppy)
                    return not descends(r.get("context") or {}, acked[k])
                except (ConnectionError, TimeoutError):
                    return None
            res = [x for x in await asyncio.gather(*[rd(k) for k in batch]) if x is not None]
            rows.append({"part": "recovery", "R": 1, "W": 2, "quorum": "sloppy" if sloppy else "strict",
                         "t_since_restart_s": t, "reads": len(res), "stale": sum(res),
                         "p_stale": round(sum(res) / len(res), 4) if res else None,
                         "writes_acked": len(acked), "writes_tried": len(keys)})
        await cl.stop()
        return rows
    return run_sim(sc)


def main(a):
    rows_a, rows_b = [], []
    for rep in range(a.reps):
        for r in part_a(a.seed + rep, 40 if a.quick else 150):
            r.update({"mode": "sim", "rep": rep})
            rows_a.append(r)
        for sloppy in (True, False):
            for r in part_b(a.seed + rep, sloppy):
                r.update({"mode": "sim", "rep": rep})
                rows_b.append(r)
                print(r, flush=True)
        write_csv("x6_staleness_sim.csv", rows_a)
        write_csv("x6_staleness_recovery_sim.csv", rows_b)


if __name__ == "__main__":
    main(parser("X6 staleness").parse_args())
