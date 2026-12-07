"""Workload generator for a real deployment (runs in the workload-gen container on computer B).

Cart mode (history for the checker):
    python -m phoenix.workload_cli cart --seeds HOST_A:7001,HOST_B:7004 --duration 120 --history /results/history.jsonl
Bench mode (N5 throughput: 80/20 read/write, 1 KB records, closed loop):
    python -m phoenix.workload_cli bench --seeds ... --duration 30 --concurrency 64
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import time

import aiohttp

from .client import PhoenixClient
from .checker import availability
from .workload import CartWorkload


async def discover(session, seeds):
    for s in seeds:
        try:
            async with session.get(f"http://{s}/health", timeout=aiohttp.ClientTimeout(total=3)) as r:
                h = await r.json()
                return {n: (v["addr"], v["zone"]) for n, v in h["membership_view"].items()}
        except Exception:
            continue
    raise SystemExit("no seed reachable")


async def run_cart(a):
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=256)) as s:
        nodes = await discover(s, a.seeds.split(","))
        zones = sorted({z for _, z in nodes.values()})
        c = PhoenixClient([ad for ad, _ in nodes.values()], timeout=a.timeout, session=s)
        clients = []
        for z in zones:
            addrs = [ad for ad, zz in nodes.values() if zz == z]
            for i in range(a.clients_per_zone):
                clients.append((f"c{z}{i}", z, addrs))
        wl = CartWorkload(c.caller, clients, time.time, keys=a.keys, rate=a.rate, seed=a.seed, pad=a.pad)
        t0 = time.time()
        print(f"cart workload: {len(clients)} clients over zones {zones}, {a.rate} ops/s each, {a.duration}s", flush=True)
        task = asyncio.get_running_loop().create_task(wl.run(a.duration))
        while not task.done():
            await asyncio.sleep(5)
            recent = [h for h in wl.history if h["t1"] > time.time() - 5]
            ok = sum(1 for h in recent if h["status"] == "ok")
            print(f"t={time.time() - t0:6.1f}s ops(last 5s)={len(recent)} ok={ok}", flush=True)
        await task
        t_stop = time.time()
        os.makedirs(os.path.dirname(os.path.abspath(a.history)), exist_ok=True)
        with open(a.history, "w") as f:
            f.write(json.dumps({"meta": {"t_start": t0, "t_stop": t_stop, "seed": a.seed}}) + "\n")
            for h in wl.history:
                f.write(json.dumps(h) + "\n")
        print("availability:", json.dumps(availability(wl.history)))
        print(f"history written to {a.history} (t_stop={t_stop:.3f})")


async def run_bench(a):
    """Closed-loop throughput benchmark: mixed 80/20 read/write, 1 KB values."""
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0)) as s:
        nodes = await discover(s, a.seeds.split(","))
        addrs = [ad for ad, _ in nodes.values()]
        c = PhoenixClient(addrs, timeout=a.timeout, session=s)
        rng = random.Random(a.seed)
        value = {"pad": "x" * a.value_size}
        ctxs = {}
        # preload
        sem = asyncio.Semaphore(a.concurrency)

        async def pre(i):
            async with sem:
                r = await c.put(f"bench:{i}", value, None, node=addrs[i % len(addrs)])
                ctxs[i] = r.get("context", {})
        await asyncio.gather(*[pre(i) for i in range(a.keys)])
        lat = {"get": [], "put": []}
        errors = 0
        end = time.time() + a.duration
        count = 0

        async def worker(w):
            nonlocal errors, count
            r = random.Random(a.seed * 1000 + w)
            while time.time() < end:
                i = r.randrange(a.keys)
                node = addrs[r.randrange(len(addrs))]
                t = time.perf_counter()
                try:
                    if r.random() < a.read_frac:
                        res = await c.get(f"bench:{i}", node=node)
                        if res.get("status") in ("ok", "not_found"):
                            ctxs[i] = res.get("context", ctxs.get(i, {}))
                            lat["get"].append(time.perf_counter() - t)
                        else:
                            errors += 1
                    else:
                        res = await c.put(f"bench:{i}", value, ctxs.get(i, {}), node=node)
                        if res.get("status") == "ok":
                            ctxs[i] = res["context"]
                            lat["put"].append(time.perf_counter() - t)
                        else:
                            errors += 1
                    count += 1
                except (ConnectionError, TimeoutError):
                    errors += 1
        t0 = time.time()
        await asyncio.gather(*[worker(w) for w in range(a.concurrency)])
        el = time.time() - t0

        def pct(xs, p):
            xs = sorted(xs)
            return 1000 * xs[min(len(xs) - 1, int(p / 100 * len(xs)))] if xs else None
        out = {"ops": count, "seconds": el, "ops_per_s": count / el, "errors": errors,
               "get_p50_ms": pct(lat["get"], 50), "get_p99_ms": pct(lat["get"], 99),
               "put_p50_ms": pct(lat["put"], 50), "put_p99_ms": pct(lat["put"], 99),
               "concurrency": a.concurrency, "value_size": a.value_size, "read_frac": a.read_frac}
        print(json.dumps(out))
        if a.out:
            with open(a.out, "a") as f:
                f.write(json.dumps(out) + "\n")
        return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="mode", required=True)
    for name in ("cart", "bench"):
        p = sub.add_parser(name)
        p.add_argument("--seeds", default=os.environ.get("SEEDS", "127.0.0.1:7001"))
        p.add_argument("--duration", type=float, default=60)
        p.add_argument("--seed", type=int, default=1)
        p.add_argument("--timeout", type=float, default=5.0)
        p.add_argument("--keys", type=int, default=200 if name == "cart" else 10000)
        if name == "cart":
            p.add_argument("--clients-per-zone", type=int, default=4)
            p.add_argument("--rate", type=float, default=5.0)
            p.add_argument("--pad", type=int, default=0)
            p.add_argument("--history", default="results/history.jsonl")
        else:
            p.add_argument("--concurrency", type=int, default=64)
            p.add_argument("--value-size", type=int, default=1024)
            p.add_argument("--read-frac", type=float, default=0.8)
            p.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    asyncio.run(run_cart(a) if a.mode == "cart" else run_bench(a))


if __name__ == "__main__":
    main()
