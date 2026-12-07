"""Phoenix dashboard (F12): plain HTML + polling.

Polls every node's /health once per second, aggregates the replication-health
meter, node states per computer (zone), pending hints, repair traffic per
mechanism and a fault timeline (membership changes reported by the nodes and
actions posted by scripts/chaos.sh to POST /api/event).

    python -m phoenix.dashboard.server --listen 0.0.0.0:8080 --seeds HOST_A:7001,HOST_B:7004
"""
from __future__ import annotations

import argparse
import asyncio
import os
import time

import aiohttp
from aiohttp import web

STATIC = os.path.join(os.path.dirname(__file__), "static")


class Dashboard:
    def __init__(self, seeds, interval=1.0, history_s=3600):
        self.seeds = seeds
        self.interval = interval
        self.history_s = history_s
        self.nodes = {}            # id -> addr
        self.latest = {}           # id -> health json (or None)
        self.history = []
        self.events = []
        self._seen_events = set()
        self.ring = None
        self.session = None

    async def start(self):
        self.session = aiohttp.ClientSession()
        asyncio.get_running_loop().create_task(self._loop())

    async def _fetch(self, addr, path, timeout=1.5):
        async with self.session.get(f"http://{addr}{path}", timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            return await r.json()

    async def _discover(self):
        for a in list(self.seeds) + list(self.nodes.values()):
            try:
                h = await self._fetch(a, "/health")
            except Exception:
                continue
            for n, v in h["membership_view"].items():
                self.nodes[n] = v["addr"]
            try:
                self.ring = await self._fetch(a, "/ring")
            except Exception:
                pass
            return

    async def _loop(self):
        tick = 0
        while True:
            try:
                if tick % 10 == 0 or not self.nodes:
                    await self._discover()
                await self.poll()
            except Exception as e:  # keep polling no matter what
                print("dashboard poll error", e)
            tick += 1
            await asyncio.sleep(self.interval)

    async def poll(self):
        async def one(n, a):
            try:
                return n, await self._fetch(a, "/health")
            except Exception:
                return n, None
        res = await asyncio.gather(*[one(n, a) for n, a in sorted(self.nodes.items())])
        self.latest = dict(res)
        now = time.time()
        fully = under = div = 0
        hints = 0
        rb = {}
        for n, h in self.latest.items():
            if not h:
                continue
            fully += h.get("keys_fully_replicated", 0) or 0
            under += h.get("keys_under_replicated", 0) or 0
            div += h.get("keys_diverged", 0) or 0
            hints += sum(h.get("hints_pending", {}).values())
            for m, b in h.get("repair_bytes_total", {}).items():
                rb[m] = rb.get(m, 0) + b
            for e in h.get("events", []):
                key = (round(e["t"], 3), e["node"], e["kind"], e["detail"])
                if key not in self._seen_events and e["kind"] in ("member", "start", "stale-wipe", "faults"):
                    self._seen_events.add(key)
                    self.events.append({"t": e["t"], "source": e["node"], "kind": e["kind"], "detail": e["detail"]})
        total = fully + under + div
        self.history.append({"t": now, "pct": 100.0 * fully / total if total else 100.0, "fully": fully,
                             "under": under, "diverged": div, "hints": hints, "repair": rb,
                             "up": sum(1 for h in self.latest.values() if h)})
        cutoff = now - self.history_s
        while self.history and self.history[0]["t"] < cutoff:
            self.history.pop(0)
        self.events = self.events[-500:]

    def state(self):
        nodes = {}
        for n, a in sorted(self.nodes.items()):
            h = self.latest.get(n)
            zone = h["zone"] if h else None
            views = [v["membership_view"].get(n, {}).get("state") for v in self.latest.values() if v]
            if zone is None:
                for v in self.latest.values():
                    if v and n in v["membership_view"]:
                        zone = v["membership_view"][n]["zone"]
            consensus = max(set(views), key=views.count) if views else "UNKNOWN"
            nodes[n] = {"addr": a, "zone": zone, "reachable": bool(h), "state": consensus if h is None else "ALIVE",
                        "view_state": consensus, "keys": h["keys_local"] if h else None,
                        "hints_pending": h["hints_pending"] if h else {}, "incarnation": h["incarnation"] if h else None,
                        "latency_ms": h["latency_ms"] if h else None, "counters": h["counters"] if h else None}
        return {"nodes": nodes, "history": self.history[-600:], "events": self.events[-200:],
                "ring": self.ring, "now": time.time()}


def create_app(dash: Dashboard):
    app = web.Application()

    async def index(req):
        return web.FileResponse(os.path.join(STATIC, "index.html"))

    async def api_state(req):
        return web.json_response(dash.state())

    async def api_event(req):
        b = await req.json()
        dash.events.append({"t": float(b.get("t", time.time())), "source": b.get("source", "chaos"),
                            "kind": b.get("kind", "fault"), "detail": b.get("detail", "")})
        return web.json_response({"ok": True})

    app.router.add_get("/", index)
    app.router.add_get("/api/state", api_state)
    app.router.add_post("/api/event", api_event)
    app.router.add_static("/static", STATIC)
    return app


async def amain(a):
    dash = Dashboard([s.strip() for s in a.seeds.split(",") if s.strip()], a.interval)
    await dash.start()
    runner = web.AppRunner(create_app(dash), access_log=None)
    await runner.setup()
    host, port = a.listen.rsplit(":", 1)
    await web.TCPSite(runner, host, int(port)).start()
    print(f"Phoenix dashboard on http://{a.listen}  seeds={dash.seeds}", flush=True)
    await asyncio.Event().wait()


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen", default=os.environ.get("DASHBOARD_LISTEN", "0.0.0.0:8080"))
    ap.add_argument("--seeds", default=os.environ.get("SEEDS", "127.0.0.1:7001"))
    ap.add_argument("--interval", type=float, default=1.0)
    asyncio.run(amain(ap.parse_args(argv)))


if __name__ == "__main__":
    main()
