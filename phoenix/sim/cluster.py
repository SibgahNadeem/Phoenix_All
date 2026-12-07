"""In-process simulated Phoenix cluster (deterministic, seeded).

Used by the automated test suite, the chaos suite and the simulated
experiments.  Six nodes in two zones by default (n1-n3 = zone A = "computer
A", n4-n6 = zone B = "computer B").
"""
from __future__ import annotations

import asyncio
import random

from ..checker import check, converged_state
from ..config import Config
from ..node import Node
from ..runtime import SimRuntime
from ..storage import MemDisk, SqliteDisk
from ..transport import RpcError, RpcTimeout, SimNetwork

DEFAULT_ZONES = {"A": ["n1", "n2", "n3"], "B": ["n4", "n5", "n6"]}


def sim_config(**kw) -> Config:
    """Small timeouts so tests run fast in virtual time."""
    base = dict(T_gossip=0.5, gossip_k=2, T_suspect=3.0, T_dead=10.0, T_rpc=1.0, T_ae=2.0,
                T_hint=1.0, T_handoff_gc=2.0, T_gc=30.0, T_health=2.0, merkle_depth=10,
                rate_hints=0, rate_antientropy=0, rate_rereplication=0, throttle=False)
    base.update(kw)
    return Config(**base)


class SimCluster:
    def __init__(self, seed=1, cfg: Config | None = None, zones=None, sqlite_dir=None, latency=0.0005, jitter=0.0002):
        self.seed = seed
        self.cfg = cfg or sim_config()
        self.zones = zones or DEFAULT_ZONES
        self.zone_of = {n: z for z, ns in self.zones.items() for n in ns}
        self.rt = SimRuntime()
        self.net = SimNetwork(seed, latency=latency, jitter=jitter)
        self.sqlite_dir = sqlite_dir
        self.disks = {}
        self.nodes = {}
        self.node_cfg = {}
        self.down = set()
        self.events = []        # fault log (virtual time, action, detail)
        self.rng = random.Random(seed * 7919 + 13)
        for n in self.zone_of:
            self.disks[n] = self._new_disk(n)

    def _new_disk(self, n):
        if self.sqlite_dir:
            import os
            return SqliteDisk(os.path.join(self.sqlite_dir, f"{n}.db"), synchronous="FULL", threaded=False)
        return MemDisk()

    @property
    def now(self):
        return asyncio.get_running_loop().time()

    def log(self, action, detail=""):
        self.events.append((round(self.now, 3), action, detail))

    def seeds_for(self, n):
        return [ns[0] for ns in self.zones.values() if ns[0] != n]

    async def start_node(self, n, cfg=None):
        cfg = cfg or self.node_cfg.get(n) or self.cfg
        node = Node(n, self.zone_of[n], n, cfg, self.disks[n], self.net, self.rt,
                    seeds=self.seeds_for(n), seed=self.seed)
        self.nodes[n] = node
        self.net.register(n, node)
        await node.start()
        self.down.discard(n)
        return node

    async def start(self, settle=3.0):
        for n in self.zone_of:
            await self.start_node(n)
        await asyncio.sleep(settle)

    async def crash(self, n):
        node = self.nodes.get(n)
        if node and node.running:
            self.net.crash(n)
            await node.stop()
        self.down.add(n)
        self.log("kill", n)

    async def restart(self, n):
        await self.start_node(n)
        self.log("start", n)

    async def wipe(self, n):
        if n not in self.down:
            await self.crash(n)
        self.disks[n].wipe() if isinstance(self.disks[n], MemDisk) else None
        if not isinstance(self.disks[n], MemDisk):
            import os
            self.disks[n].close()
            p = self.disks[n].path
            for suf in ("", "-wal", "-shm"):
                if os.path.exists(p + suf):
                    os.remove(p + suf)
            self.disks[n] = self._new_disk(n)
        self.log("wipe", n)

    def partition_zones(self, clients_by_zone=None):
        groups = []
        for z, ns in self.zones.items():
            g = set(ns) | set((clients_by_zone or {}).get(z, []))
            groups.append(g)
        self.net.partition(groups)
        self.log("partition", "A|B")

    def heal_partition(self):
        self.net.heal_partition()
        self.log("heal-partition", "")

    def running_nodes(self):
        return [n for n, nd in self.nodes.items() if nd.running]

    # ------------------------------------------------------------------ client
    async def client_call(self, client, node, method, payload, timeout=5.0):
        try:
            res, _ = await self.net.call(client, node, method, payload, timeout)
            return res
        except RpcTimeout as e:
            raise TimeoutError(str(e))
        except RpcError as e:
            raise ConnectionError(str(e))

    async def get(self, key, via="n1", **kw):
        return await self.client_call("client", via, "client_get", {"key": key, **kw})

    async def put(self, key, value, context=None, via="n1", **kw):
        return await self.client_call("client", via, "client_put", {"key": key, "value": value, "context": context or {}, **kw})

    async def delete(self, key, context=None, via="n1", **kw):
        return await self.client_call("client", via, "client_delete", {"key": key, "context": context or {}, **kw})

    # ------------------------------------------------------------------ state
    def members(self, exclude=()):
        return {n: self.zone_of[n] for n in self.zone_of if n not in exclude}

    def dumps(self, nodes=None):
        nodes = nodes or self.running_nodes()
        return {n: self.nodes[n].store.data for n in nodes}

    def state(self, exclude=()):
        live = [n for n in self.running_nodes() if n not in exclude]
        return converged_state(self.dumps(live), self.members(exclude=set(self.zone_of) - set(live)),
                               self.cfg.N, self.cfg.V, self.cfg.zone_aware)

    def health_meter(self, exclude=()):
        st = self.state(exclude)
        k = st["keys"]
        bad = set(st["under"]) | set(st["diverged"])
        return {"keys": k, "fully": k - len(bad), "under": len(st["under"]), "diverged": len(st["diverged"]),
                "orphans": st["orphans"], "pct": 100.0 * (k - len(bad)) / k if k else 100.0}

    def is_converged(self, exclude=()):
        st = self.state(exclude)
        return not st["under"] and not st["diverged"] and not st["single_zone"]

    async def wait_converged(self, timeout=60.0, step=0.5, exclude=(), require_no_orphans=False):
        t0 = self.now
        while self.now - t0 <= timeout:
            st = self.state(exclude)
            if not st["under"] and not st["diverged"] and not st["single_zone"] and \
                    (not require_no_orphans or st["orphans"] == 0):
                return self.now - t0
            await asyncio.sleep(step)
        return None

    def repair_bytes(self):
        out = {}
        for nd in self.nodes.values():
            for m, b in nd.repair_bytes.items():
                out[m] = out.get(m, 0) + b
        return out

    async def stop(self):
        for n in list(self.nodes):
            nd = self.nodes[n]
            if nd.running:
                await nd.stop()
        for d in self.disks.values():
            d.close()
