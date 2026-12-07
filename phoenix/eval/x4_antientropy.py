"""X4 Anti-entropy efficiency: bytes exchanged and sync time vs number of divergent keys and Merkle depth,
compared with a naive full-range exchange (ship every key's digest, then fetch the differing keys).

Two replicas (n1 in zone A, n2 in zone B, N=2) are loaded with K identical keys; d keys are then updated on
n1 only.  n1 runs one real anti-entropy round (n1 < n2 initiates) (ae_roots, then sync_range over the ae_level/ae_leaves/ae_fetch RPCs) against n1 on
the simulated network; the byte count is the JSON payload size of every request+response.  The naive
baseline calls the real range_digests RPC for every range and fetches the same differing keys.
Sync time = wall-clock CPU time of the sync in this process (network latency excluded, see the RTT note).
"""
import asyncio
import time

from common import parser, write_csv

from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config


def ver(i, n, actor="w.1"):
    return {"v": {"item": i, "pad": "x" * 100}, "c": {actor: n}, "d": False, "t": None, "ts": 1.0}


def one(seed, K, d, depth):
    cfg = sim_config(N=2, R=1, W=1, merkle_depth=depth, anti_entropy=False, read_repair=False,
                     hinted_handoff=False, T_handoff_gc=3600.0, T_gc=1e9)

    async def sc():
        cl = SimCluster(seed=seed, cfg=cfg, zones={"A": ["n1"], "B": ["n2"]})
        await cl.start()
        n1, n2 = cl.nodes["n1"], cl.nodes["n2"]
        for i in range(K):
            k = f"k{i}"
            v = [ver(i, 1)]
            await n1.store.apply(k, v)
            await n2.store.apply(k, v)
        for i in range(0, K, max(1, K // d))[:d]:
            await n1.store.apply(f"k{i}", [ver(i, 2)])
        ranges = n2.ring.ranges_for("n2")
        # --- Merkle
        t0 = time.perf_counter()
        k0 = n1.counters["ae_keys_exchanged"]
        b0 = n1.repair_bytes["antientropy"]
        await n1.anti_entropy_round()          # the real round (lower id initiates): ae_roots, then sync_range
        exchanged = n1.counters["ae_keys_exchanged"] - k0
        t_merkle = time.perf_counter() - t0
        merkle_bytes = n1.repair_bytes["antientropy"] - b0
        # restore divergence for the naive baseline
        for i in range(0, K, max(1, K // d))[:d]:
            n2.store.data.pop(f"k{i}", None)
            await n2.store.apply(f"k{i}", [ver(i, 1)])
        b0 = n2.repair_bytes["antientropy"]
        t0 = time.perf_counter()
        differ = []
        for r in ranges:
            res = await n2.call("n1", "range_digests", {"start": str(r[0]), "end": str(r[1])}, mech="antientropy")
            for k, dg in res["keys"].items():
                if n2.store.digest_of(k) != dg:
                    differ.append(k)
        for i in range(0, len(differ), cfg.ae_batch_keys):
            res = await n2.call("n1", "ae_fetch", {"keys": differ[i:i + cfg.ae_batch_keys]}, mech="antientropy")
            for k, vs in res["items"].items():
                await n2.store.apply(k, vs)
        t_naive = time.perf_counter() - t0
        naive_bytes = n2.repair_bytes["antientropy"] - b0
        await cl.stop()
        return {"K": K, "divergent": d, "depth": depth, "ranges": len(ranges), "keys_exchanged": exchanged,
                "merkle_bytes": merkle_bytes, "naive_bytes": naive_bytes,
                "merkle_s": round(t_merkle, 4), "naive_s": round(t_naive, 4)}
    return run_sim(sc)


def main(a):
    rows = []
    K = a.K if not a.quick else 10000
    ds = [10, 100, 1000, 10000, a.K] if not a.quick else [10, 100, 1000]
    for rep in range(a.reps):
        for depth in (6, 8, 10, 12):
            for d in ds:
                if d > K:
                    continue
                r = one(a.seed + rep, K, d, depth)
                r.update({"mode": "sim", "rep": rep})
                print(r, flush=True)
                rows.append(r)
        # bytes vs total data size at fixed divergence (d = 100, depth 10)
        for k2 in ([10000, 30000, a.K] if not a.quick else [2000, 10000]):
            r = one(a.seed + rep, k2, 100, 10)
            r.update({"mode": "sim", "rep": rep, "series": "vs_K"})
            print(r, flush=True)
            rows.append(r)
    write_csv(a.out, rows)


if __name__ == "__main__":
    ap = parser("X4 anti-entropy efficiency")
    ap.add_argument("--K", type=int, default=50000)
    ap.add_argument("--out", default="x4_antientropy_sim.csv")
    a = ap.parse_args()
    main(a)
