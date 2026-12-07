"""N5: throughput of a 6-node cluster, mixed 80/20 read/write, 1 KB records (closed loop).

local mode = 6 node processes + the load generator on ONE machine (they share CPU cores);
deploy mode = run against the 2-computer deployment.
"""
import asyncio
import os
import platform
import random
import time

from common import parser, local_cluster, write_csv, pct

NOTE = "single-machine: 6 nodes + load generator share one host's CPUs (loopback network)"


async def bench(client, addrs, concurrency, duration, keys, seed, value_size=1024, read_frac=0.8):
    value = {"pad": "x" * value_size}
    ctxs = {}
    sem = asyncio.Semaphore(64)

    async def pre(i):
        async with sem:
            r = await client.put(f"bench:{i}", value, None, node=addrs[i % len(addrs)])
            ctxs[i] = r.get("context", {})
    await asyncio.gather(*[pre(i) for i in range(keys)])
    lat_g, lat_p, errors = [], [], 0
    end = time.time() + duration
    count = 0
    err_kinds = {}

    async def worker(w):
        nonlocal errors, count
        r = random.Random(seed * 1000 + w)
        while time.time() < end:
            i = r.randrange(keys)
            node = addrs[r.randrange(len(addrs))]
            t = time.perf_counter()
            try:
                if r.random() < read_frac:
                    res = await client.get(f"bench:{i}", node=node)
                    ok = res.get("status") in ("ok", "not_found")
                    if ok:
                        ctxs[i] = res.get("context", ctxs.get(i, {}))
                        lat_g.append(time.perf_counter() - t)
                else:
                    res = await client.put(f"bench:{i}", value, ctxs.get(i, {}), node=node)
                    ok = res.get("status") == "ok"
                    if ok:
                        ctxs[i] = res["context"]
                        lat_p.append(time.perf_counter() - t)
                if not ok:
                    errors += 1
                    st = str(res.get("status"))
                    err_kinds[st] = err_kinds.get(st, 0) + 1
                else:
                    count += 1          # throughput counts successful operations only
            except (ConnectionError, TimeoutError) as e:
                errors += 1
                k = type(e).__name__
                err_kinds[k] = err_kinds.get(k, 0) + 1
    t0 = time.time()
    await asyncio.gather(*[worker(w) for w in range(concurrency)])
    el = time.time() - t0
    return {"ops": count, "seconds": round(el, 2), "ops_per_s": round(count / el, 1), "errors": errors,
            "error_kinds": ";".join(f"{k}={v}" for k, v in sorted(err_kinds.items())),
            "get_p50_ms": round(1000 * pct(lat_g, 50), 2), "get_p99_ms": round(1000 * pct(lat_g, 99), 2),
            "put_p50_ms": round(1000 * pct(lat_p, 50), 2), "put_p99_ms": round(1000 * pct(lat_p, 99), 2)}


async def main(a):
    rows = []
    concs = [8, 32, 64] if not a.quick else [16]
    dur = 15 if not a.quick else 5
    for sync in (["FULL", "OFF"] if not a.quick else ["FULL"]):
        for rep in range(a.reps):
            async with local_cluster(base_port=a.base_port, sync=sync) as (lc, client):
                addrs = lc.all_addrs()
                for c in concs:
                    r = await bench(client, addrs, c, dur, 2000, a.seed + rep)
                    r.update({"mode": "local", "sqlite_sync": sync, "rep": rep, "concurrency": c,
                              "cpus": os.cpu_count(), "host": platform.node(), "note": NOTE})
                    print(r, flush=True)
                    rows.append(r)
    write_csv("n5_throughput.csv", rows)


if __name__ == "__main__":
    ap = parser("N5 throughput")
    asyncio.run(main(ap.parse_args()))
