"""Healing checker for a real deployment (healing-checker container).

    python -m phoenix.checker_cli --seeds HOST_A:7001,HOST_B:7004 --history /results/history.jsonl --bound 60

1. Reads t_stop from the history file (end of the chaos/workload phase).
2. Polls /health on all nodes until every key is fully replicated and no key
   is diverged or under-replicated -> t_converged; time_to_heal = t_converged - t_stop.
3. Waits for temporary copies to be garbage-collected (grace period).
4. Dumps EVERY replica directly (GET /debug/dump, bypassing quorums) and runs C1-C8.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time

import aiohttp

from .checker import check, converged_state, format_report


async def main_async(a):
    hist, meta = [], {}
    with open(a.history) as f:
        for line in f:
            o = json.loads(line)
            if "meta" in o:
                meta = o["meta"]
            else:
                hist.append(o)
    t_stop = meta.get("t_stop", time.time())
    async with aiohttp.ClientSession() as s:
        async def get(addr, path, t=10):
            async with s.get(f"http://{addr}{path}", timeout=aiohttp.ClientTimeout(total=t)) as r:
                return await r.json()

        view = None
        for seed in a.seeds.split(","):
            try:
                view = (await get(seed, "/health"))["membership_view"]
                break
            except Exception:
                pass
        if view is None:
            raise SystemExit("no seed reachable")
        cfg = (await get(next(v["addr"] for v in view.values() if v["state"] == "ALIVE"), "/health"))["config"]
        t_conv = None
        deadline = time.time() + a.bound + a.extra
        while time.time() < deadline:
            hs = {}
            for n, v in view.items():
                try:
                    async with s.post(f"http://{v['addr']}/admin/health", timeout=aiohttp.ClientTimeout(total=30)) as r:
                        hs[n] = await r.json()
                except Exception:
                    pass
            under = sum(h.get("keys_under_replicated", 0) for h in hs.values())
            div = sum(h.get("keys_diverged", 0) for h in hs.values())
            if under == 0 and div == 0 and hs:
                t_conv = time.time()
                break
            print(f"waiting for convergence: under={under} diverged={div}", flush=True)
            await asyncio.sleep(1)
        tth = None if t_conv is None else max(0.0, t_conv - t_stop)
        await asyncio.sleep(a.grace)
        dumps, members, rb = {}, {}, {}
        view = (await get(view and next(v["addr"] for v in view.values() if v["state"] == "ALIVE"), "/health"))["membership_view"]
        for n, v in view.items():
            if v["state"] == "DEAD":
                continue
            try:
                d = await get(v["addr"], "/debug/dump", 120)
                dumps[n] = d["items"]
                members[n] = v["zone"]
                h = await get(v["addr"], "/health")
                for m, b in h["repair_bytes_total"].items():
                    rb[m] = rb.get(m, 0) + b
            except Exception as e:
                print(f"cannot dump {n}: {e}")
        rep = check(hist, dumps, members, cfg["N"], cfg["V"], time_to_heal=tth, heal_bound=a.bound,
                    repair_bytes=rb, run_name=a.name, t_stop=t_stop)
        print(format_report(rep))
        if a.out:
            with open(a.out, "w") as f:
                json.dump(rep, f, indent=1, default=str)
        return 0 if rep["result"] == "PASS" else 1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", required=True)
    ap.add_argument("--history", required=True)
    ap.add_argument("--bound", type=float, default=60.0)
    ap.add_argument("--extra", type=float, default=120.0, help="keep waiting this long past the bound before giving up")
    ap.add_argument("--grace", type=float, default=15.0, help="seconds to wait for temporary-replica GC before the check")
    ap.add_argument("--name", default="deployment")
    ap.add_argument("--out", default=None)
    raise SystemExit(asyncio.run(main_async(ap.parse_args(argv))))


if __name__ == "__main__":
    main()
