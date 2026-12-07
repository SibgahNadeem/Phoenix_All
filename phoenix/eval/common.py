"""Shared helpers for the experiment scripts (eval/x*.py).

Modes
  sim     deterministic simulated network, virtual time (phoenix.sim) - one process
  local   6 real node processes on 127.0.0.1 (phoenix.localcluster) - SINGLE MACHINE, loopback network
  deploy  the real 2-computer deployment: pass --seeds HOST_A:7001,HOST_B:7004 (faults via scripts/chaos.sh
          actions or the /admin/faults API)
Every CSV row carries a `mode` column so single-machine results can never be mistaken for 2-computer results.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import csv
import json
import os
import shutil
import statistics
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
OUT = os.path.join(ROOT, "results", "eval")
os.makedirs(OUT, exist_ok=True)

import aiohttp  # noqa: E402

from phoenix.localcluster import LocalCluster  # noqa: E402
from phoenix.client import PhoenixClient  # noqa: E402


def parser(desc, reps=5):
    ap = argparse.ArgumentParser(description=desc)
    ap.add_argument("--mode", choices=["sim", "local", "deploy"], default="sim")
    ap.add_argument("--reps", type=int, default=reps)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--seeds", default=None, help="deploy mode: HOST_A:7001,HOST_B:7004")
    ap.add_argument("--quick", action="store_true", help="smaller scale (CI)")
    ap.add_argument("--base-port", type=int, default=7101)
    return ap


def write_csv(name, rows):
    path = os.path.join(OUT, name)
    if not rows:
        return path
    keys = []
    for r in rows:
        for k in r:
            if k not in keys:
                keys.append(k)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {path} ({len(rows)} rows)")
    return path


def write_json(name, obj):
    path = os.path.join(OUT, name)
    with open(path, "w") as f:
        json.dump(obj, f, indent=1, default=str)
    return path


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    k = (len(xs) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def mean_ci(xs):
    """mean and 95% CI half-width (t-distribution for small n)."""
    xs = [x for x in xs if x is not None]
    if not xs:
        return float("nan"), float("nan")
    m = statistics.mean(xs)
    if len(xs) < 2:
        return m, 0.0
    t = {2: 12.71, 3: 4.30, 4: 3.18, 5: 2.78, 6: 2.57, 7: 2.45, 8: 2.36, 9: 2.31, 10: 2.26}.get(len(xs), 2.0)
    return m, t * statistics.stdev(xs) / len(xs) ** 0.5


@contextlib.asynccontextmanager
async def local_cluster(env=None, base_port=7101, sync="FULL", keep=False):
    """Start 6 real node processes (single machine)."""
    wd = tempfile.mkdtemp(prefix="phx-eval-")
    e = {"PHOENIX_T_HEALTH": "1"}
    e.update(env or {})
    lc = LocalCluster(wd, env=e, base_port=base_port, sync=sync)
    lc.start()
    session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0))
    try:
        ok = await lc.wait_ready(session, timeout=40)
        if not ok:
            raise RuntimeError("local cluster did not become ready")
        client = PhoenixClient(lc.all_addrs(), timeout=5.0, session=session)
        yield lc, client
    finally:
        lc.stop()
        await session.close()
        if not keep:
            shutil.rmtree(wd, ignore_errors=True)


async def cluster_health(client, addrs, recompute=True):
    """Aggregate the per-node health reports (each node reports the ranges it leads)."""
    tot = {"fully": 0, "under": 0, "diverged": 0, "single_zone": 0, "hints": 0, "up": 0}
    rb = {}

    async def one(a):
        try:
            if recompute:
                h = await client.post_json(a, "/admin/health", {})
            h2 = await client.json(a, "/health")
            return h2
        except Exception:
            return None
    res = await asyncio.gather(*[one(a) for a in addrs])
    for h in res:
        if not h:
            continue
        tot["up"] += 1
        tot["fully"] += h.get("keys_fully_replicated", 0)
        tot["under"] += h.get("keys_under_replicated", 0)
        tot["diverged"] += h.get("keys_diverged", 0)
        tot["single_zone"] += h.get("single_zone_keys", 0)
        tot["hints"] += sum(h.get("hints_pending", {}).values())
        for m, b in h.get("repair_bytes_total", {}).items():
            rb[m] = rb.get(m, 0) + b
    k = tot["fully"] + tot["under"] + tot["diverged"]
    tot["keys"] = k
    tot["pct"] = 100.0 * tot["fully"] / k if k else 100.0
    tot["repair_bytes"] = rb
    return tot


async def wait_healed(client, addrs, timeout=180, step=0.5, need_up=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        h = await cluster_health(client, addrs)
        if h["under"] == 0 and h["diverged"] == 0 and h["keys"] > 0 and (need_up is None or h["up"] >= need_up):
            return time.time() - t0, h
        await asyncio.sleep(step)
    return None, await cluster_health(client, addrs)


class SimEnv:
    """Uniform fault/workload interface over SimCluster (virtual time)."""
    mode = "sim"

    def __init__(self, cl):
        self.cl = cl
        self.caller = cl.client_call

    def now(self):
        return self.cl.now

    def zone_nodes(self, z):
        return list(self.cl.zones[z])

    async def kill(self, n):
        await self.cl.crash(n)

    async def start(self, n):
        await self.cl.restart(n)

    async def wipe(self, n):
        await self.cl.wipe(n)
        await self.cl.restart(n)

    async def partition(self):
        self.cl.partition_zones()

    async def heal(self):
        self.cl.heal_partition()

    async def health(self):
        return self.cl.health_meter(exclude=self.cl.down)

    def events(self):
        return list(self.cl.events)


class LocalEnv:
    """Same interface over a LocalCluster of real processes (wall-clock time, single machine)."""
    mode = "local"

    def __init__(self, lc, client):
        self.lc, self.client = lc, client
        self.session = client._session
        self.caller = client.caller
        self.t0 = time.time()
        self.down = set()

    def now(self):
        return time.time()

    def zone_nodes(self, z):
        return [self.lc.addr(n) for n in self.lc.zone_nodes(z)]

    async def kill(self, n):
        self.lc.kill(n)
        self.down.add(n)

    async def start(self, n):
        self.lc.start_node(n)
        self.down.discard(n)
        await asyncio.sleep(1.0)

    async def wipe(self, n):
        self.lc.wipe(n)
        self.lc.start_node(n)
        self.down.discard(n)
        await asyncio.sleep(1.0)

    async def partition(self):
        await self.lc.partition_zones(self.session)

    async def heal(self):
        await self.lc.heal_partition(self.session)

    async def health(self):
        addrs = [self.lc.addr(n) for n, _, _ in self.lc.nodes if n not in self.down]
        return await cluster_health(self.client, addrs)

    def events(self):
        return list(self.lc.events)
