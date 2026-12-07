"""Peer RPC layer with a fault-injection hook.

Two implementations share one interface::

    await transport.call(src_id, dst_addr, method, payload, timeout) -> (result, nbytes)

* ``SimNetwork``  : in-process, deterministic (seeded) network for the test
  suite.  Supports latency, jitter, loss, partitions between groups of nodes
  (e.g. zone A | zone B), node isolation and crashed nodes.
* ``HttpTransport``: aiohttp client used by real nodes (JSON over HTTP POST to
  ``/peer/<method>``).  Its ``FaultInjector`` can drop/delay messages to chosen
  nodes or zones; it is driven through ``POST /admin/faults`` and used by the
  single-machine deployment and the local experiments where iptables between
  two physical computers is not available.

Messages are JSON-serialised in both cases, so the simulation exercises the
same encoding and counts the same bytes as the real system.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import random
import time


class RpcError(Exception):
    pass


class RpcTimeout(RpcError):
    pass


def _dumps(obj) -> str:
    return json.dumps(obj, separators=(",", ":"))


# ====================================================================== sim
class SimNetwork:
    def __init__(self, seed: int = 0, latency: float = 0.0005, jitter: float = 0.0002, loss: float = 0.0):
        self.rng = random.Random(seed)
        self.latency = latency
        self.jitter = jitter
        self.loss = loss
        self.nodes: dict = {}          # id -> Node (None when crashed)
        self.groups: dict = {}         # endpoint id -> partition group id (None = no partition)
        self.isolated: set = set()
        self.msgs = 0
        self.bytes = 0
        self.link_rules: dict = {}     # (src,dst) -> extra delay

    # ----- topology / faults
    def register(self, node_id, node):
        self.nodes[node_id] = node

    def crash(self, node_id):
        self.nodes[node_id] = None

    def partition(self, groups: list):
        """groups: list of iterables of endpoint ids. Endpoints in different groups can't talk."""
        self.groups = {}
        for gi, g in enumerate(groups):
            for e in g:
                self.groups[e] = gi

    def heal_partition(self):
        self.groups = {}

    def set_conditions(self, latency=None, jitter=None, loss=None):
        if latency is not None:
            self.latency = latency
        if jitter is not None:
            self.jitter = jitter
        if loss is not None:
            self.loss = loss

    def _blocked(self, a, b):
        if a in self.isolated or b in self.isolated:
            return True
        ga, gb = self.groups.get(a), self.groups.get(b)
        return ga is not None and gb is not None and ga != gb

    def _delay(self):
        return self.latency + (self.rng.random() * self.jitter if self.jitter else 0.0)

    def _lost(self):
        return self.loss > 0 and self.rng.random() < self.loss

    # ----- rpc
    async def call(self, src, dst, method, payload, timeout, dst_id=None):
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        req = _dumps(payload)
        nbytes = len(req)
        self.msgs += 1
        self.bytes += nbytes
        if self._blocked(src, dst) or self._lost():
            await asyncio.sleep(timeout)
            raise RpcTimeout(f"{src}->{dst} {method} timeout")
        await asyncio.sleep(self._delay())
        node = self.nodes.get(dst)
        if node is None or not node.running:
            # connection refused: fails fast (one RTT)
            await asyncio.sleep(self._delay())
            raise RpcError(f"{dst} down")
        task = node.spawn(node.handle_rpc(method, json.loads(req)))
        remaining = timeout - (loop.time() - t0)
        try:
            res = await asyncio.wait_for(asyncio.shield(task), max(remaining, 0.0))
        except asyncio.TimeoutError:
            raise RpcTimeout(f"{src}->{dst} {method} timeout")
        except asyncio.CancelledError:
            if task.cancelled() and asyncio.current_task().cancelling() == 0:
                raise RpcError(f"{dst} crashed during {method}")
            raise
        except Exception as e:
            raise RpcError(f"{dst} error {e!r}")
        resp = _dumps(res)
        nbytes += len(resp)
        self.bytes += len(resp)
        if self._blocked(dst, src) or self._lost():
            rem = timeout - (loop.time() - t0)
            await asyncio.sleep(max(rem, 0))
            raise RpcTimeout(f"{dst}->{src} {method} response lost")
        await asyncio.sleep(self._delay())
        return json.loads(resp), nbytes


# ===================================================================== http
class FaultInjector:
    """Outbound fault rules for a real node.

    rules: {"drop": [node ids or "zone:X"], "delay_ms": float, "jitter_ms": float, "loss": float}
    """

    def __init__(self):
        self.drop: set = set()
        self.delay = 0.0
        self.jitter = 0.0
        self.loss = 0.0
        self.rng = random.Random()

    def set(self, rules: dict):
        self.drop = set(rules.get("drop", []))
        self.delay = float(rules.get("delay_ms", 0)) / 1000.0
        self.jitter = float(rules.get("jitter_ms", 0)) / 1000.0
        self.loss = float(rules.get("loss", 0))

    def clear(self):
        self.set({})

    def as_dict(self):
        return {"drop": sorted(self.drop), "delay_ms": self.delay * 1000, "jitter_ms": self.jitter * 1000, "loss": self.loss}

    def blocks(self, dst_id, dst_zone):
        return dst_id in self.drop or (dst_zone is not None and f"zone:{dst_zone}" in self.drop)


def sign(secret: str, method: str, body: bytes, ts: str) -> str:
    msg = method.encode() + b"\n" + ts.encode() + b"\n" + hashlib.sha256(body).digest()
    return hmac.new(secret.encode(), msg, hashlib.sha256).hexdigest()


class HttpTransport:
    def __init__(self, secret: str = ""):
        self.session = None
        self.faults = FaultInjector()
        self.secret = secret
        self.msgs = 0
        self.bytes = 0
        self.zone_of = lambda node_id: None

    async def start(self):
        import aiohttp
        conn = aiohttp.TCPConnector(limit=256, limit_per_host=64, ttl_dns_cache=300)
        self.session = aiohttp.ClientSession(connector=conn)

    async def close(self):
        if self.session:
            await self.session.close()

    async def call(self, src, dst_addr, method, payload, timeout, dst_id=None):
        import aiohttp
        body = _dumps(payload).encode()
        nbytes = len(body)
        self.msgs += 1
        f = self.faults
        if dst_id is not None and f.blocks(dst_id, self.zone_of(dst_id)):
            await asyncio.sleep(timeout)
            raise RpcTimeout(f"{src}->{dst_id} dropped by fault injector")
        if f.loss and f.rng.random() < f.loss:
            await asyncio.sleep(timeout)
            raise RpcTimeout("lost by fault injector")
        if f.delay or f.jitter:
            await asyncio.sleep(f.delay + f.rng.random() * f.jitter)
        headers = {"Content-Type": "application/json", "X-Phoenix-From": src}
        if self.secret:
            ts = str(int(time.time()))
            headers["X-Phoenix-Ts"] = ts
            headers["X-Phoenix-Sig"] = sign(self.secret, method, body, ts)
        try:
            async with self.session.post(f"http://{dst_addr}/peer/{method}", data=body, headers=headers,
                                         timeout=aiohttp.ClientTimeout(total=timeout)) as r:
                raw = await r.read()
                if r.status != 200:
                    raise RpcError(f"{dst_addr} {method} HTTP {r.status}: {raw[:200]!r}")
                nbytes += len(raw)
                self.bytes += nbytes
                return json.loads(raw), nbytes
        except asyncio.TimeoutError:
            raise RpcTimeout(f"{dst_addr} {method} timeout")
        except aiohttp.ClientError as e:
            raise RpcError(f"{dst_addr} {method} {e!r}")
