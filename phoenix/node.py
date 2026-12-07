"""A Phoenix storage node: coordinator, peer API and healing workers.

The same class runs inside the deterministic simulator (tests, chaos suite)
and inside the real aiohttp server (Docker deployment).  See
docs/design-doc.md for the design rationale.
"""
from __future__ import annotations

import asyncio
import json
import random
import time

from . import crdt, vclock
from .config import Config
from .hashing import h64
from .membership import ALIVE, DEAD, SUSPECT, Membership
from .merkle import empty_root
from .ring import Ring
from .storage import Store
from .throttle import TokenBucket
from .transport import RpcError

MECHS = ("hints", "readrepair", "antientropy", "rereplication", "handoff")


class Unavailable(Exception):
    pass


class LatencyStats:
    def __init__(self, cap=4096, seed=0):
        self.samples = []
        self.cap = cap
        self.n = 0
        self.rng = random.Random(seed)

    def add(self, x):
        self.n += 1
        if len(self.samples) < self.cap:
            self.samples.append(x)
        else:
            i = self.rng.randrange(self.n)
            if i < self.cap:
                self.samples[i] = x

    def pct(self, p):
        if not self.samples:
            return None
        s = sorted(self.samples)
        return s[min(len(s) - 1, int(p / 100.0 * len(s)))]


class Node:
    def __init__(self, node_id, zone, addr, cfg: Config, disk, transport, rt, seeds=(), seed=0):
        self.id = node_id
        self.zone = zone
        self.addr = addr
        self.cfg = cfg
        self.disk = disk
        self.net = transport
        self.rt = rt
        self.seeds = [s for s in seeds if s and s != addr]
        self.rng = random.Random(f"{seed}:{node_id}")
        self.running = False
        self.ready = False
        self.tasks: set = set()
        self.store = Store(disk, lww=cfg.mutation_lww, crdt_merge=cfg.crdt_merge)
        self.repair_bytes = {m: 0 for m in MECHS}
        self.repair_keys = {m: 0 for m in MECHS}
        self.counters = {"get_ok": 0, "get_fail": 0, "put_ok": 0, "put_fail": 0, "rpc_fail": 0,
                         "ae_rounds": 0, "ae_syncs": 0, "ae_keys_exchanged": 0, "hints_delivered": 0,
                         "handoff_gc_keys": 0, "tombstones_gc": 0, "read_repairs": 0}
        self.lat_get = LatencyStats(seed=seed)
        self.lat_put = LatencyStats(seed=seed + 1)
        self.buckets = {m: TokenBucket(rt, 0) for m in MECHS}
        self.apply_throttle()
        self.health = {}
        self._ae_wakeup = None
        self._hint_wakeup = None
        self.events: list = []
        self.wiped_on_start = False
        self.started_at = None
        self.ring_before_dead = None

    # ================================================================ lifecycle
    def apply_throttle(self):
        c = self.cfg
        rates = {"hints": c.rate_hints, "readrepair": c.rate_readrepair, "antientropy": c.rate_antientropy,
                 "rereplication": c.rate_rereplication, "handoff": c.rate_antientropy}
        for m, b in self.buckets.items():
            b.set_rate(rates[m] if c.throttle else 0)

    def spawn(self, coro):
        t = asyncio.get_running_loop().create_task(coro)
        self.tasks.add(t)
        t.add_done_callback(self._task_done)
        return t

    def _task_done(self, t):
        self.tasks.discard(t)
        if t.cancelled():
            return
        e = t.exception()   # marks the exception as retrieved
        if e is not None and not isinstance(e, (RpcError, Unavailable, asyncio.TimeoutError)):
            import sys
            import traceback
            print(f"[{self.id}] background task failed: {e!r}", file=sys.stderr)
            traceback.print_exception(e, file=sys.stderr)

    def log_event(self, kind, detail=""):
        self.events.append({"t": self.rt.wall(), "node": self.id, "kind": kind, "detail": detail})
        if len(self.events) > 300:
            self.events = self.events[-300:]

    async def start(self):
        self.store.load()
        wall = self.rt.wall()
        meta = self.store.meta
        fresh = len(self.store) == 0 and not self.store.hints and "epoch" not in meta
        # Resurrection guard: a node that was down for longer than T_gc may
        # hold values whose tombstones were already garbage-collected; it
        # refuses to rejoin with that data and rebuilds from its peers.
        if (self.cfg.stale_rejoin_wipe and "last_alive" in meta and
                wall - float(meta["last_alive"]) > self.cfg.T_gc and len(self.store) > 0):
            for k in list(self.store.keys()):
                await self.store.remove_key(k)
            await self.store.delete_hints(list(self.store.hints.keys()))
            self.store.issued.clear()
            fresh = True
            self.wiped_on_start = True
            self.log_event("stale-wipe", f"down {wall - float(meta['last_alive']):.0f}s > T_gc")
        if fresh or "epoch" not in meta:
            epoch = "%06x" % self.rng.getrandbits(24)
            await self.store.set_meta(epoch=epoch)
        self.epoch = self.store.meta["epoch"]
        inc = max(int(meta.get("incarnation", "0")) + 1, int(wall * 1000))
        await self.store.set_meta(incarnation=inc, last_alive=wall)
        self.incarnation = inc
        self.membership = Membership(self.id, self.zone, self.addr, inc, self.rt, self.cfg, self.rng)
        self._rebuild_ring()
        self.running = True
        self.started_at = self.rt.now()
        self._ae_wakeup = asyncio.Event()
        self._hint_wakeup = asyncio.Event()
        self.spawn(self._gossip_loop())
        self.spawn(self._hint_loop())
        self.spawn(self._ae_loop())
        self.spawn(self._gc_loop())
        self.spawn(self._health_loop())
        self.log_event("start", f"inc={inc} epoch={self.epoch} keys={len(self.store)}")

    async def stop(self):
        """Crash-stop: cancel every task.  Durable state stays on the disk."""
        self.running = False
        cur = asyncio.current_task()
        ts = [t for t in list(self.tasks) if t is not cur]
        for t in ts:
            t.cancel()
        if ts:
            await asyncio.gather(*ts, return_exceptions=True)

    # ================================================================ helpers
    def _rebuild_ring(self):
        m = self.membership
        self.ring = Ring(m.ring_members(), self.cfg.V, self.cfg.N, self.cfg.zone_aware)
        self.full_ring = Ring(m.all_members(), self.cfg.V, self.cfg.N, self.cfg.zone_aware)

    def alive(self, node):
        return node == self.id or self.membership.is_alive(node)

    async def call(self, node, method, payload, timeout=None, mech=None):
        addr = self.membership.addr(node) or node
        try:
            res, nbytes = await self.net.call(self.id, addr, method, payload, timeout or self.cfg.T_rpc, dst_id=node)
        except RpcError:
            self.counters["rpc_fail"] += 1
            raise
        if mech:
            self.repair_bytes[mech] += nbytes
        return res

    def _on_membership_changes(self, changes):
        if not changes:
            return
        ring_changed = False
        for node, old, new in changes:
            self.log_event("member", f"{node} {old}->{new}")
            if old is None or new == DEAD or old == DEAD:
                ring_changed = True
            if new == ALIVE and self._hint_wakeup:
                self._hint_wakeup.set()
        if ring_changed:
            if any(new == DEAD for _, _, new in changes) and getattr(self, "ring_before_dead", None) is None:
                self.ring_before_dead = self.ring
            self._rebuild_ring()
            if not any(e["state"] == DEAD for e in self.membership.table.values()):
                self.ring_before_dead = None
            if self._ae_wakeup:
                self._ae_wakeup.set()

    # ================================================================ gossip (F5)
    async def _gossip_loop(self):
        last_persist = self.rt.now()
        alone_since = self.rt.now()
        while True:
            self._on_membership_changes(self.membership.tick())
            targets = self.membership.gossip_targets()
            for t in targets:
                self.spawn(self._gossip_once(t, None))
            if not self.ready or len(self.membership.table) == 1:
                for s in self.seeds:
                    self.spawn(self._gossip_once(None, s))
                if self.rt.now() - alone_since > 3 * self.cfg.T_suspect:
                    self.ready = True
            if self.rt.now() - last_persist > 5.0:
                last_persist = self.rt.now()
                self.spawn(self.store.set_meta(last_alive=self.rt.wall()))
            await asyncio.sleep(self.cfg.T_gossip)

    async def _gossip_once(self, node, addr):
        payload = {"from": self.id, "table": self.membership.digest()}
        try:
            if node is not None:
                res = await self.call(node, "gossip", payload, timeout=max(self.cfg.T_gossip * 2, 0.5))
            else:
                res, _ = await self.net.call(self.id, addr, "gossip", payload, max(self.cfg.T_gossip * 2, 0.5), dst_id=None)
        except RpcError:
            return
        self._on_membership_changes(self.membership.merge(res["table"]))
        if not self.ready:
            self.ready = True

    # ================================================================ coordinator (F3, F4, F6, F7)
    def _pick_fallback(self, intended, ext, used):
        iz = self.membership.zone(intended)
        cands = [n for n in ext if n not in used and self.alive(n)]
        cands.sort(key=lambda n: (self.membership.zone(n) != iz,))  # stable: keeps ring order
        return cands

    def _read_targets(self, pref, ext, sloppy):
        if not sloppy:
            return list(pref), {}
        targets, fb_for, used = [], {}, set(pref)
        for p in pref:
            if self.alive(p):
                targets.append(p)
            else:
                c = self._pick_fallback(p, ext, used)
                if c:
                    used.add(c[0])
                    targets.append(c[0])
                    fb_for[c[0]] = p
        return targets, fb_for

    async def _read_one(self, node, key):
        if node == self.id:
            return self.store.get(key)
        res = await self.call(node, "read", {"key": key})
        return res["versions"]

    async def coord_get(self, key, R=None, sloppy=None):
        t0 = self.rt.now()
        R = R or self.cfg.R
        sloppy = self.cfg.sloppy if sloppy is None else sloppy
        pref, ext = self.ring.lookup(key)
        targets, _ = self._read_targets(pref, ext, sloppy)
        tasks = {self.spawn(self._read_one(t, key)): t for t in targets}
        used = set(pref) | set(targets)
        results = {}
        pending = set(tasks)
        prefset = set(pref)
        # Wait for R answers -- and, if any preference-list replica can still
        # answer, for at least one of them: R empty answers from fallback nodes
        # would otherwise turn an existing record into NOT_FOUND when the
        # only reachable real replica is slower (e.g. one computer is down).
        while pending and (len(results) < R or not (prefset & set(results))):
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for d in done:
                if not d.cancelled() and d.exception() is None:
                    results[tasks[d]] = d.result()
                elif sloppy:
                    # a target failed: ask the next healthy fallback instead
                    c = self._pick_fallback(tasks[d], ext, used)
                    if c:
                        used.add(c[0])
                        nt = self.spawn(self._read_one(c[0], key))
                        tasks[nt] = c[0]
                        pending.add(nt)
        if len(results) < R:
            self.counters["get_fail"] += 1
            raise Unavailable(f"only {len(results)}/{R} replicas answered")
        merged = vclock.reconcile([v for vs in results.values() for v in vs],
                                  lww=self.cfg.mutation_lww, crdt_merge=self.cfg.crdt_merge)
        if self.cfg.read_repair:
            self.spawn(self._read_repair(key, merged, dict(results), {t: tasks[t] for t in pending}, set(pref)))
        self.counters["get_ok"] += 1
        self.lat_get.add(self.rt.now() - t0)
        return merged

    async def _read_repair(self, key, merged, results, pending, pref):
        """F7: asynchronously push the merged versions to stale replicas."""
        if pending:
            done, _ = await asyncio.wait(list(pending), timeout=self.cfg.T_rpc)
            for d in done:
                if not d.cancelled() and d.exception() is None:
                    results[pending[d]] = d.result()
        if not merged:
            return
        md = vclock.digest(merged)
        for node, vs in results.items():
            if node not in pref:
                continue  # never create copies on fallback nodes
            if vclock.digest(vs) == md:
                continue
            # does the replica already hold everything (it may hold *more*)?
            if vclock.digest(vclock.reconcile(vs + merged, lww=self.cfg.mutation_lww)) == vclock.digest(vs):
                continue
            payload = {"key": key, "versions": merged}
            await self.buckets["readrepair"].take(len(json.dumps(payload)))
            try:
                if node == self.id:
                    await self.store.apply(key, merged, now_wall=self.rt.wall())
                    self.repair_bytes["readrepair"] += len(json.dumps(payload))
                else:
                    await self.call(node, "replicate", payload, mech="readrepair")
                self.repair_keys["readrepair"] += 1
                self.counters["read_repairs"] += 1
            except RpcError:
                pass

    def _choose_dot(self, key, ctx):
        """Pick (actor, counter) for a new version; see vclock.py for why."""
        base = f"{self.id}.{self.epoch}"
        issued = self.store.issued.setdefault(key, {})
        k = 0
        while True:
            a = base if k == 0 else f"{base}/{k}"
            if ctx.get(a, 0) >= issued.get(a, 0):
                break
            k += 1
        n = ctx.get(a, 0) + 1
        issued[a] = n  # reserve synchronously (persisted with the write)
        return a, n

    async def coord_put(self, key, value, ctx, W=None, sloppy=None, deleted=False, crdt_type=None, value_fn=None):
        t0 = self.rt.now()
        W = W or self.cfg.W
        sloppy = self.cfg.sloppy if sloppy is None else sloppy
        ctx = dict(ctx or {})
        actor, n = self._choose_dot(key, ctx)
        if value_fn is not None:
            value = value_fn(actor, n)
        clock = dict(ctx)
        clock[actor] = n
        ver = {"v": None if deleted else value, "c": clock, "d": bool(deleted), "t": crdt_type,
               "ts": self.rt.wall()}
        pref, ext = self.ring.lookup(key)
        if self.id not in pref:
            await self.store.persist_issued(key, actor, n)
        used = set(pref)
        tasks = [self.spawn(self._replicate_to(p, key, ver, ext, sloppy, used, (actor, n))) for p in pref]
        acks = 0
        pending = set(tasks)
        while pending and acks < W:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for d in done:
                if not d.cancelled() and d.exception() is None and d.result():
                    acks += 1
        if acks < W:
            self.counters["put_fail"] += 1
            raise Unavailable(f"only {acks}/{W} durable acks")
        self.counters["put_ok"] += 1
        self.lat_put.add(self.rt.now() - t0)
        return ver

    async def _replicate_to(self, p, key, ver, ext, sloppy, used, issued):
        if p == self.id:
            await self.store.apply(key, [ver], issued=issued, now_wall=self.rt.wall())
            return True
        if not (sloppy and not self.alive(p)):
            try:
                await self.call(p, "replicate", {"key": key, "versions": [ver]})
                return True
            except RpcError:
                if not sloppy:
                    return False
        # sloppy quorum: next healthy fallback, tagged with a hint for p (F6)
        while True:
            cands = self._pick_fallback(p, ext, used)
            if not cands:
                return False
            c = cands[0]
            used.add(c)
            hint_for = p if self.cfg.hinted_handoff else None
            try:
                if c == self.id:
                    await self.store.apply(key, [ver], hint_for=hint_for, now_wall=self.rt.wall())
                else:
                    await self.call(c, "replicate", {"key": key, "versions": [ver], "hint_for": hint_for})
                return True
            except RpcError:
                continue

    # ---------------------------------------------------------------- client API
    async def client_get(self, key, R=None, sloppy=None):
        merged = await self.coord_get(key, R, sloppy)
        ctx = vclock.context_of(merged)
        sibs = [{"value": v["v"], "vclock": v["c"], "deleted": False, "crdt": v.get("t")} for v in vclock.live(merged)]
        if not sibs:
            return {"status": "not_found", "siblings": [], "context": ctx,
                    "tombstones": len(merged)}
        out = {"status": "ok", "siblings": sibs, "context": ctx}
        t = sibs[0]["crdt"] if len(sibs) == 1 else None
        if t:
            out["crdt_value"] = crdt.value_of(t, sibs[0]["value"])
        return out

    async def client_put(self, key, value, context=None, W=None, sloppy=None):
        ver = await self.coord_put(key, value, context or {}, W, sloppy)
        return {"status": "ok", "context": ver["c"]}

    async def client_delete(self, key, context=None, W=None, sloppy=None):
        ver = await self.coord_put(key, None, context or {}, W, sloppy, deleted=True)
        return {"status": "ok", "context": ver["c"]}

    async def crdt_update(self, key, ctype, op, arg=None, R=None, W=None, sloppy=None):
        """E2: server-side CRDT update (read, apply op, write).  No client merge."""
        merged = await self.coord_get(key, R, sloppy)
        state = crdt.empty(ctype)
        for v in vclock.live(merged):
            if v.get("t") == ctype:
                state = crdt.join(ctype, state, v["v"])
        ctx = vclock.context_of(merged)

        def value_fn(actor, n):
            if ctype == crdt.ORSET:
                if op == "add":
                    return crdt.orset_add(state, str(arg), f"{actor}:{n}")
                if op == "remove":
                    return crdt.orset_remove(state, str(arg))
            if ctype == crdt.PNCOUNTER and op in ("add", "incr"):
                return crdt.pn_add(state, actor, int(arg))
            raise ValueError(f"bad crdt op {ctype}/{op}")

        ver = await self.coord_put(key, None, ctx, W, sloppy, crdt_type=ctype, value_fn=value_fn)
        return {"status": "ok", "context": ver["c"], "value": crdt.value_of(ctype, ver["v"])}

    # ================================================================ peer API
    async def handle_rpc(self, method, p):
        if not self.running:
            raise RpcError("stopped")
        if method == "gossip":
            self._on_membership_changes(self.membership.merge(p["table"]))
            return {"table": self.membership.digest()}
        if method == "replicate":
            await self.store.apply(p["key"], p["versions"], hint_for=p.get("hint_for"), now_wall=self.rt.wall())
            return {"ok": True}
        if method == "replicate_batch":
            for it in p["items"]:
                await self.store.apply(it["key"], it["versions"], now_wall=self.rt.wall())
            return {"ok": True}
        if method == "read":
            return {"versions": self.store.get(p["key"])}
        if method == "read_many":
            return {"items": {k: self.store.get(k) for k in p["keys"] if k in self.store.data}}
        if method == "digests":
            return {"digests": {k: self.store.digest_of(k) for k in p["keys"]}}
        if method == "ae_roots":
            d = p["depth"]
            out = []
            for s, e in p["ranges"]:
                t = self.store.tree(int(s), int(e), d)
                out.append([t.root(), t.nkeys])
            return {"roots": out}
        if method == "ae_level":
            t = self.store.tree(int(p["start"]), int(p["end"]), p["depth"])
            return {"hashes": [h[:16] for h in t.hashes(p["level"], p["indices"])]}   # 64-bit prefixes on the wire
        if method == "ae_leaves":
            t = self.store.tree(int(p["start"]), int(p["end"]), p["depth"])
            out = {}
            for i in p["leaves"]:
                for k, dg in t.leaf_keys(i):
                    out[k] = dg
            return {"keys": out}
        if method == "ae_fetch":
            return {"items": {k: self.store.get(k) for k in p["keys"] if k in self.store.data}}
        if method == "ae_push":
            for k, vs in p["items"].items():
                await self.store.apply(k, vs, now_wall=self.rt.wall())
            return {"ok": True}
        if method == "range_digests":
            return {"keys": {k: self.store.digest_of(k) for _, k in self.store.keys_in_range(int(p["start"]), int(p["end"]))}}
        if method == "gc_probe":
            hk = self.store.hinted_keys()
            return {"keys": {k: [self.store.digest_of(k), k in hk] for k in p["keys"]}}
        if method == "gc_tombstone":
            ok = await self.store.remove_key(p["key"], expect_digest=p["digest"])
            if ok:
                self.counters["tombstones_gc"] += 1
            return {"ok": ok}
        if method == "dump":
            return {"node": self.id, "zone": self.zone, "items": self.store.data,
                    "hints": len(self.store.hints), "view": self.membership.view()}
        if method == "client_get":
            return await self._wrap(self.client_get(p["key"], p.get("R"), p.get("sloppy")))
        if method == "client_put":
            return await self._wrap(self.client_put(p["key"], p.get("value"), p.get("context"), p.get("W"), p.get("sloppy")))
        if method == "client_delete":
            return await self._wrap(self.client_delete(p["key"], p.get("context"), p.get("W"), p.get("sloppy")))
        if method == "crdt_update":
            return await self._wrap(self.crdt_update(p["key"], p["type"], p["op"], p.get("arg"),
                                                     p.get("R"), p.get("W"), p.get("sloppy")))
        if method == "health":
            return self.health_report()
        raise RpcError(f"unknown method {method}")

    async def _wrap(self, coro):
        if not self.ready:
            coro.close()
            return {"status": "unavailable", "error": "node not ready (joining)"}
        try:
            return await coro
        except Unavailable as e:
            return {"status": "unavailable", "error": str(e)}

    # ================================================================ hinted handoff (F6)
    async def _hint_loop(self):
        while True:
            try:
                await asyncio.wait_for(self._hint_wakeup.wait(), self.cfg.T_hint)
            except asyncio.TimeoutError:
                pass
            self._hint_wakeup.clear()
            try:
                await self._drop_dead_hints()
                await self.deliver_hints()
            except RpcError:
                pass

    async def deliver_hints(self):
        by_target = self.store.hints_by_target()
        for target, hints in by_target.items():
            if not self.membership.is_alive(target):
                continue   # kept durably until the target is ALIVE again
            hints.sort(key=lambda h: h["id"])
            for i in range(0, len(hints), 100):
                chunk = hints[i:i + 100]
                items = {}
                for h in chunk:
                    items.setdefault(h["key"], []).extend(h["versions"])
                payload = {"items": [{"key": k, "versions": vs} for k, vs in items.items()]}
                await self.buckets["hints"].take(len(json.dumps(payload)))
                try:
                    await self.call(target, "replicate_batch", payload, mech="hints")
                except RpcError:
                    break
                await self.store.delete_hints([h["id"] for h in chunk])
                self.counters["hints_delivered"] += len(chunk)
                self.repair_keys["hints"] += len(items)
                # Drop our own copy if we are not a replica of the key -- but
                # only if everything we hold for it was just handed over (we
                # may also have acted as a temporary replica, e.g. during a
                # partition, and hold newer versions: handoff GC handles those).
                still = self.store.hinted_keys()
                for k, delivered in items.items():
                    if k in still or self.id in self.ring.lookup(k)[0]:
                        continue
                    mine = self.store.get(k)
                    dd = vclock.digest(vclock.reconcile(delivered, lww=self.cfg.mutation_lww))
                    if vclock.digest(vclock.reconcile(delivered + mine, lww=self.cfg.mutation_lww)) == dd:
                        await self.store.remove_key(k, expect_digest=self.store.digest_of(k))

    # ================================================================ anti-entropy (F8, F9, E8)
    async def _ae_loop(self):
        await asyncio.sleep(self.rng.random() * self.cfg.T_ae * 0.5 + 0.2)
        while True:
            if self.cfg.anti_entropy and self.ready:
                try:
                    await self.anti_entropy_round()
                except RpcError:
                    pass
            try:
                await asyncio.wait_for(self._ae_wakeup.wait(), self.cfg.T_ae)
                # ring changed: give gossip a moment to settle, then repair
                await asyncio.sleep(min(1.0, self.cfg.T_ae / 4))
            except asyncio.TimeoutError:
                pass
            self._ae_wakeup.clear()

    async def _peer_roots(self, peer, ranges, depth, mech=None):
        try:
            res = await self.call(peer, "ae_roots", {"ranges": [[str(s), str(e)] for s, e, *_ in ranges], "depth": depth},
                                  timeout=max(self.cfg.T_rpc, 2.0), mech=mech)
            return peer, res["roots"]
        except RpcError:
            return peer, None

    async def anti_entropy_round(self):
        self.counters["ae_rounds"] += 1
        depth = self.cfg.merkle_depth
        ranges = self.ring.ranges_for(self.id)
        by_peer: dict = {}
        for r in ranges:
            for p in r[2]:
                if p != self.id and self.membership.is_alive(p):
                    by_peer.setdefault(p, []).append(r)
        if not by_peer:
            return
        res = await asyncio.gather(*[self._peer_roots(p, rs, depth, "antientropy") for p, rs in by_peer.items()])
        eroot = empty_root(depth)
        roots: dict = {}
        for (peer, rr) in res:
            if rr is None:
                continue
            for r, (root, nk) in zip(by_peer[peer], rr):
                roots[(r[0], r[1], peer)] = root
        work = []
        for r in ranges:
            lt = self.store.tree(r[0], r[1], depth)
            lroot = lt.root()
            holders = (0 if lt.is_empty() else 1)
            mism = []
            for p in r[2]:
                if p == self.id:
                    continue
                pr = roots.get((r[0], r[1], p))
                if pr is None:
                    continue
                if pr != eroot:
                    holders += 1
                if pr != lroot:
                    mism.append((p, pr))
            for p, pr in mism:
                # one side of each pair initiates (lower id) to avoid duplicate work
                if self.id < p:
                    mech = self._mech(r, p)
                    work.append((holders, r[0], r, p, mech))
        if self.cfg.repair_priority:
            work.sort(key=lambda w: (w[0], w[1]))          # E8: fewest live replicas first
        else:
            self.rng.shuffle(work)
        for holders, _, r, p, mech in work:
            if not self.running or not self.membership.is_alive(p):
                continue
            try:
                await self.sync_range(r[0], r[1], p, mech)
            except RpcError:
                continue

    def _mech(self, r, peer):
        """Transfers into a replacement replica (a node that joined this range's
        preference list because another node became DEAD) count as
        re-replication; everything else is anti-entropy."""
        old_ring = getattr(self, "ring_before_dead", None)
        if old_ring is not None:
            old = old_ring.lookup_hash(r[1])[0]
            if self.id not in old or peer not in old:
                return "rereplication"
        return "antientropy"

    async def sync_range(self, start, end, peer, mech="antientropy"):
        """Top-down Merkle comparison of one range with one peer; exchange only differing keys."""
        depth = self.cfg.merkle_depth
        self.counters["ae_syncs"] += 1
        lt = self.store.tree(start, end, depth)
        diff = [0]
        for level in range(1, depth + 1):
            idx = [c for i in diff for c in (2 * i, 2 * i + 1)]
            res = await self.call(peer, "ae_level", {"start": str(start), "end": str(end), "depth": depth,
                                                     "level": level, "indices": idx}, mech=mech)
            mine = [h[:16] for h in lt.hashes(level, idx)]
            diff = [i for i, a, b in zip(idx, mine, res["hashes"]) if a != b]
            if not diff:
                return 0
        res = await self.call(peer, "ae_leaves", {"start": str(start), "end": str(end), "depth": depth, "leaves": diff},
                              mech=mech)
        peer_kd = res["keys"]
        local_kd = {}
        for i in diff:
            for k, _ in lt.leaf_keys(i):
                local_kd[k] = self.store.digest_of(k)
        differ = sorted(k for k in set(local_kd) | set(peer_kd) if local_kd.get(k) != peer_kd.get(k))
        pull = [k for k in differ if k in peer_kd]
        B = self.cfg.ae_batch_keys
        for i in range(0, len(pull), B):
            chunk = pull[i:i + B]
            res = await self.call(peer, "ae_fetch", {"keys": chunk}, mech=mech)
            items = res["items"]
            await self.buckets[mech].take(len(json.dumps(items)))
            for k, vs in items.items():
                await self.store.apply(k, vs, now_wall=self.rt.wall())
        # push only what the peer still lacks after the merge (a strictly older local copy is not sent back)
        push = [k for k in differ if k in self.store.data and self.store.digest_of(k) != peer_kd.get(k)]
        for i in range(0, len(push), B):
            chunk = push[i:i + B]
            items = {k: self.store.get(k) for k in chunk if k in self.store.data}
            await self.buckets[mech].take(len(json.dumps(items)))
            await self.call(peer, "ae_push", {"items": items}, mech=mech)
        self.counters["ae_keys_exchanged"] += len(differ)
        self.repair_keys[mech] += len(differ)
        return len(differ)

    # ================================================================ GC: handoff + tombstones (F9, F10)
    async def _gc_loop(self):
        await asyncio.sleep(self.rng.random() * self.cfg.T_handoff_gc + 0.5)
        while True:
            if self.ready:
                try:
                    await self.handoff_gc()
                except RpcError:
                    pass
                try:
                    await self.tombstone_gc()
                except RpcError:
                    pass
            await asyncio.sleep(self.cfg.T_handoff_gc)

    def live_hinted_keys(self):
        """Keys with hints for targets that are not DEAD (hints for DEAD
        targets are superseded by re-replication, see _drop_dead_hints)."""
        return {h["key"] for h in self.store.hints.values() if self.membership.state(h["target"]) != DEAD}

    async def _drop_dead_hints(self):
        """Hints for a DEAD node are not needed: re-replication restores N
        copies on the new preference list.  A hint for a DEAD node is dropped
        once this node is itself a replica of the key (so the data is held by a
        real replica); otherwise the key is a temporary copy and handoff GC
        deletes copy and hints together after confirming the new replicas."""
        drop = [h["id"] for h in self.store.hints.values()
                if self.membership.state(h["target"]) == DEAD and self.id in self.ring.lookup(h["key"])[0]]
        if drop:
            await self.store.delete_hints(drop)

    def orphan_keys(self):
        hinted = self.live_hinted_keys()
        return [k for k in self.store.keys() if k not in hinted and self.id not in self.ring.lookup(k)[0]]

    async def handoff_gc(self):
        """Delete temporary replicas (keys this node holds but is no longer a
        preference-list replica of) -- but only once *every* current replica
        is ALIVE and confirmed to hold all of our versions."""
        orphans = self.orphan_keys()
        if not orphans:
            return 0
        if self.cfg.handoff_gc_policy == "premature":       # MUTATION: no confirmation
            for k in orphans:
                await self.store.remove_key(k)
            self.counters["handoff_gc_keys"] += len(orphans)
            return len(orphans)
        by_pref: dict = {}
        for k in orphans:
            by_pref.setdefault(self.ring.lookup(k)[0], []).append(k)
        removed = 0
        for pref, keys in by_pref.items():
            if len(pref) < self.cfg.N or not all(self.membership.is_alive(p) for p in pref):
                continue
            for i in range(0, len(keys), 200):
                chunk = keys[i:i + 200]
                confirmed = {k: 0 for k in chunk}
                for p in pref:
                    try:
                        res = await self.call(p, "read_many", {"keys": chunk}, mech="handoff")
                    except RpcError:
                        continue
                    theirs = res["items"]
                    push = {}
                    for k in chunk:
                        mine = self.store.get(k)
                        tv = theirs.get(k, [])
                        if tv and vclock.digest(vclock.reconcile(tv + mine, lww=self.cfg.mutation_lww)) == vclock.digest(tv):
                            confirmed[k] += 1
                        elif mine:
                            push[k] = mine
                    if push:
                        try:
                            await self.buckets["handoff"].take(len(json.dumps(push)))
                            await self.call(p, "ae_push", {"items": push}, mech="handoff")
                            self.repair_keys["handoff"] += len(push)
                        except RpcError:
                            pass
                for k, c in confirmed.items():
                    if c == len(pref):
                        if await self.store.remove_key(k, expect_digest=self.store.digest_of(k)):
                            removed += 1
                            await self.store.delete_hints([h["id"] for h in self.store.hints.values() if h["key"] == k])
        self.counters["handoff_gc_keys"] += removed
        return removed

    async def tombstone_gc(self):
        """F10: remove tombstones older than T_gc.

        * safe (default): only the key's GC leader (first node of the current
          preference list) acts, and only when *every* member of the cluster
          is ALIVE and confirms that it either holds exactly this tombstone
          (all preference-list replicas, current and full-membership view) or
          holds nothing for the key (other nodes), and nobody holds a hint for
          it.  Any stale copy (an old replica, a temporary replica, a hint)
          would otherwise be able to resurrect the value after the tombstone
          is gone.  A node that is down blocks tombstone GC until it returns
          and has been repaired; a permanently lost node must be removed by
          the operator first (documented limitation).
        * naive: confirms only with the currently ALIVE preference list
          (demonstrates resurrection in TestResurrection).
        * immediate: MUTATION, no grace period and no confirmation.
        """
        pol = self.cfg.tombstone_policy
        now = self.rt.wall()
        hinted = self.store.hinted_keys()
        removed = 0
        cands = []
        for k in list(self.store.keys()):
            m = self.store.meta_k.get(k)
            if not m or m[2] is None:
                continue
            if pol == "immediate":
                if await self.store.remove_key(k, expect_digest=m[1]):
                    removed += 1
                continue
            if now - m[2] < self.cfg.T_gc or k in hinted:
                continue
            pref = list(self.ring.lookup(k)[0])
            if not pref or pref[0] != self.id:
                continue
            cands.append((k, m[1], pref))
        if not cands:
            self.counters["tombstones_gc"] += removed
            return removed
        if pol == "safe":
            members = list(self.membership.table)
            if not all(self.membership.is_alive(p) for p in members):
                return removed
            keys = [k for k, _, _ in cands]
            probes = {}
            for p in members:
                if p == self.id:
                    continue
                try:
                    probes[p] = (await self.call(p, "gc_probe", {"keys": keys}))["keys"]
                except RpcError:
                    return removed
            for k, dg, pref in cands:
                group = set(pref) | set(self.full_ring.lookup(k)[0])
                ok = True
                holders = []
                for p, pr in probes.items():
                    d, h = pr[k]
                    if h or (p in group and d != dg) or (d is not None and d != dg):
                        ok = False
                        break
                    if d is not None:
                        holders.append(p)
                if not ok:
                    continue
                for p in holders:
                    try:
                        await self.call(p, "gc_tombstone", {"key": k, "digest": dg})
                    except RpcError:
                        pass
                if await self.store.remove_key(k, expect_digest=dg):
                    removed += 1
        else:  # naive
            for k, dg, pref in cands:
                group = [p for p in pref if p != self.id and self.membership.is_alive(p)]
                ok = True
                for p in group:
                    try:
                        res = await self.call(p, "digests", {"keys": [k]})
                    except RpcError:
                        ok = False
                        break
                    if res["digests"].get(k) != dg:
                        ok = False
                        break
                if not ok:
                    continue
                for p in group:
                    try:
                        await self.call(p, "gc_tombstone", {"key": k, "digest": dg})
                    except RpcError:
                        pass
                if await self.store.remove_key(k, expect_digest=dg):
                    removed += 1
        self.counters["tombstones_gc"] += removed
        return removed

    # ================================================================ health (F12 metrics)
    async def _health_loop(self):
        while True:
            await asyncio.sleep(self.cfg.T_health)
            if self.ready:
                try:
                    await self.compute_health()
                except RpcError:
                    pass

    async def compute_health(self):
        """Replication health for the ranges this node leads (first ALIVE node
        of the preference list), so that the cluster-wide sum counts each key once."""
        depth = self.cfg.merkle_depth
        N = self.cfg.N
        led = []
        for r in self.ring.ranges():
            first_alive = next((p for p in r[2] if self.alive(p)), None)
            if first_alive == self.id:
                led.append(r)
        fully = under = diverged = single_zone = 0
        by_peer: dict = {}
        for r in led:
            for p in r[2]:
                if p != self.id and self.membership.is_alive(p):
                    by_peer.setdefault(p, []).append(r)
        res = await asyncio.gather(*[self._peer_roots(p, rs, depth) for p, rs in by_peer.items()])
        roots = {}
        for peer, rr in res:
            if rr is None:
                continue
            for r, (root, nk) in zip(by_peer[peer], rr):
                roots[(r[0], r[1], peer)] = root
        for r in led:
            pref = r[2]
            lt = self.store.tree(r[0], r[1], depth)
            zones = {self.membership.zone(p) for p in pref}
            alive = [p for p in pref if self.alive(p)]
            all_eq = len(pref) >= N and len(alive) == len(pref) and all(
                roots.get((r[0], r[1], p)) == lt.root() for p in pref if p != self.id)
            if all_eq:
                fully += lt.nkeys
                if len(zones) < 2:
                    single_zone += lt.nkeys
                continue
            maps = {self.id: {k: self.store.digest_of(k) for _, k in self.store.keys_in_range(r[0], r[1])}}
            for p in alive:
                if p == self.id:
                    continue
                try:
                    rr = await self.call(p, "range_digests", {"start": str(r[0]), "end": str(r[1])})
                    maps[p] = rr["keys"]
                except RpcError:
                    pass
            keys = set()
            for mp in maps.values():
                keys.update(mp)
            for k in keys:
                holders = [p for p in maps if k in maps[p]]
                dset = {maps[p][k] for p in holders}
                if len(holders) < N:
                    under += 1
                elif len(dset) > 1:
                    diverged += 1
                else:
                    fully += 1
                if len(zones) < 2:
                    single_zone += 1
        total = fully + under + diverged
        self.health = {"keys_fully_replicated": fully, "keys_under_replicated": under, "keys_diverged": diverged,
                       "keys_total_led": total, "single_zone_keys": single_zone, "computed_at": self.rt.wall()}
        return self.health

    def health_report(self):
        hp = {}
        for h in self.store.hints.values():
            hp[h["target"]] = hp.get(h["target"], 0) + 1
        return {
            "node": self.id, "zone": self.zone, "addr": self.addr, "ready": self.ready,
            "incarnation": getattr(self, "incarnation", None), "epoch": getattr(self, "epoch", None),
            "keys_local": len(self.store), "orphan_keys": len(self.orphan_keys()) if self.running else None,
            **self.health,
            "hints_pending": hp,
            "repair_bytes_total": dict(self.repair_bytes),
            "repair_keys_total": dict(self.repair_keys),
            "membership_view": self.membership.view(),
            "counters": dict(self.counters),
            "latency_ms": {"get_p50": _ms(self.lat_get.pct(50)), "get_p99": _ms(self.lat_get.pct(99)),
                           "put_p50": _ms(self.lat_put.pct(50)), "put_p99": _ms(self.lat_put.pct(99))},
            "events": self.events[-50:],
            "config": self.cfg.as_dict(),
        }


def _ms(x):
    return None if x is None else round(x * 1000, 3)
