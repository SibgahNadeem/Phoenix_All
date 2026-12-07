"""Workload generator with history recording (F13).

Shopping-cart workload: every write *adds a unique item* ``[clientId, seq]`` to
a cart after reading it (read -> merge siblings by union -> add -> put with the
read context), so the checker can trace every acknowledged write to the final
state.  A small fraction of writes deletes a cart (with the read context).

The workload is transport-agnostic: ``caller(client_id, node, method, payload)``
returns the node's JSON reply or raises ``ConnectionError`` (coordinator
unreachable -> try another coordinator) / ``TimeoutError`` (outcome unknown).
"""
from __future__ import annotations

import asyncio
import random


def merge_cart(siblings) -> dict:
    """Application-level sibling merge for carts: union of items."""
    items = set()
    for s in siblings:
        v = s.get("value") or {}
        for it in v.get("items", []):
            items.add(tuple(it))
    return {"items": sorted([list(i) for i in items])}


class CartWorkload:
    def __init__(self, caller, clients, now, keys=40, rate=5.0, seed=0, write_frac=0.2, delete_frac=0.08,
                 key_prefix="cart", pad=0, R=None, W=None, sloppy=None, coord_tries=2):
        """clients: list of (client_id, zone, [coordinator node ids])"""
        self.caller = caller
        self.clients = clients
        self.now = now
        self.keys = keys
        self.rate = rate
        self.rng = random.Random(seed)
        self.write_frac = write_frac
        self.delete_frac = delete_frac
        self.prefix = key_prefix
        self.pad = "x" * pad if pad else None
        self.history: list = []
        self.R, self.W, self.sloppy = R, W, sloppy
        self.stop_flag = False
        self.coord_tries = coord_tries   # how many coordinators a client tries on connection errors

    def _q(self, p):
        for k, v in (("R", self.R), ("W", self.W), ("sloppy", self.sloppy)):
            if v is not None:
                p[k] = v
        return p

    async def _call_any(self, cid, nodes, rng, method, payload):
        order = list(nodes)
        rng.shuffle(order)
        last = None
        for node in order[:self.coord_tries]:   # default: retry one other coordinator
            try:
                return await self.caller(cid, node, method, payload), node
            except ConnectionError as e:
                last = e
                continue
        raise ConnectionError(str(last))

    async def run(self, duration):
        end = self.now() + duration
        await asyncio.gather(*[self._client(c, end, i) for i, c in enumerate(self.clients)])

    async def _client(self, client, end, idx):
        cid, zone, nodes = client
        rng = random.Random(self.rng.random())
        seq = 0
        await asyncio.sleep(rng.random() / self.rate)
        while self.now() < end and not self.stop_flag:
            key = f"{self.prefix}:{rng.randrange(self.keys)}"
            r = rng.random()
            if r >= self.write_frac:
                await self.op_get(cid, zone, nodes, rng, key)
            elif rng.random() < self.delete_frac:
                await self.op_write(cid, zone, nodes, rng, key, None, delete=True)
            else:
                seq += 1
                await self.op_write(cid, zone, nodes, rng, key, [cid, seq])
            await asyncio.sleep(rng.expovariate(self.rate))

    async def op_get(self, cid, zone, nodes, rng, key):
        t0 = self.now()
        rec = {"op": "get", "key": key, "client": cid, "zone": zone, "t0": t0}
        try:
            res, node = await self._call_any(cid, nodes, rng, "client_get", self._q({"key": key}))
            rec["status"] = "ok" if res.get("status") in ("ok", "not_found") else "fail"
            rec["nsib"] = len(res.get("siblings", []))
            rec["node"] = node
            if rec["status"] == "ok":
                rec["ctx"] = res.get("context", {})
        except (ConnectionError, TimeoutError):
            rec["status"] = "fail"
        rec["t1"] = self.now()
        self.history.append(rec)
        return rec

    async def op_write(self, cid, zone, nodes, rng, key, item, delete=False):
        t0 = self.now()
        rec = {"op": "del" if delete else "put", "key": key, "client": cid, "zone": zone, "item": item, "t0": t0}
        try:
            g, node = await self._call_any(cid, nodes, rng, "client_get", self._q({"key": key}))
        except (ConnectionError, TimeoutError):
            g = None
        if not g or g.get("status") not in ("ok", "not_found"):
            rec["status"] = "fail"
            rec["ctx"] = None
            rec["t1"] = self.now()
            rec["phase"] = "read"
            self.history.append(rec)
            return rec
        ctx = g.get("context", {})
        rec["ctx"] = ctx
        rec["nsib"] = len(g.get("siblings", []))
        try:
            if delete:
                res = await self.caller(cid, node, "client_delete", self._q({"key": key, "context": ctx}))
            else:
                cart = merge_cart(g.get("siblings", []))
                cart["items"].append(item)
                if self.pad:
                    cart["pad"] = self.pad
                res = await self.caller(cid, node, "client_put", self._q({"key": key, "value": cart, "context": ctx}))
            if res.get("status") == "ok":
                rec["status"] = "ok"
                rec["vc"] = res["context"]
            else:
                rec["status"] = "fail"
        except TimeoutError:
            rec["status"] = "timeout"
        except ConnectionError:
            rec["status"] = "timeout"   # request may have reached the coordinator
        rec["t1"] = self.now()
        self.history.append(rec)
        return rec
