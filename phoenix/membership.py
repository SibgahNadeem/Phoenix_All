"""Gossip membership and failure detection (F5).

Each node keeps ``{node_id -> (heartbeat, incarnation, last_updated_local,
state, zone, addr)}``.  Every ``T_gossip`` it increments its own heartbeat and
does a push-pull exchange of its table with ``k`` random peers.  Entries are
ordered by ``(incarnation, heartbeat)``; the higher pair wins and refreshes
``last_updated`` with the *local* clock (no clock synchronisation needed).

State is derived locally with hysteresis:
    ALIVE   -> counter increased within T_suspect
    SUSPECT -> no increase for T_suspect   (skipped for new writes; ring unchanged)
    DEAD    -> no increase for T_dead      (removed from the ring -> re-replication)

A restarting node starts its heartbeat at 0 again but with a larger
``incarnation`` (persisted, and at least the wall clock in ms), so stale
entries and old DEAD verdicts about its previous life cannot override it.
"""
from __future__ import annotations

ALIVE, SUSPECT, DEAD = "ALIVE", "SUSPECT", "DEAD"


class Membership:
    def __init__(self, self_id, zone, addr, incarnation, rt, cfg, rng):
        self.id = self_id
        self.rt = rt
        self.cfg = cfg
        self.rng = rng
        now = rt.now()
        self.table = {self_id: {"hb": 0, "inc": incarnation, "zone": zone, "addr": addr,
                                "ts": now, "state": ALIVE, "since": now}}
        self.events: list = []          # (wall_time, node, old_state, new_state)
        self.false_suspicions = 0

    # ------------------------------------------------------------------
    def entry(self, node):
        return self.table.get(node)

    def state(self, node):
        e = self.table.get(node)
        return e["state"] if e else DEAD

    def is_alive(self, node):
        return self.state(node) == ALIVE

    def zone(self, node):
        e = self.table.get(node)
        return e["zone"] if e else None

    def addr(self, node):
        e = self.table.get(node)
        return e["addr"] if e else None

    def peers(self):
        return [n for n in self.table if n != self.id]

    def ring_members(self):
        """Nodes in the ring view: everybody not DEAD."""
        return {n: e["zone"] for n, e in self.table.items() if e["state"] != DEAD}

    def all_members(self):
        return {n: e["zone"] for n, e in self.table.items()}

    def view(self):
        return {n: {"state": e["state"], "zone": e["zone"], "addr": e["addr"], "inc": e["inc"], "hb": e["hb"]}
                for n, e in sorted(self.table.items())}

    def down_since(self, node):
        e = self.table.get(node)
        if not e or e["state"] == ALIVE:
            return None
        return e["ts"]

    # ------------------------------------------------------------------
    def tick(self):
        """Increment own heartbeat and recompute states.  Returns state changes."""
        me = self.table[self.id]
        me["hb"] += 1
        me["ts"] = self.rt.now()
        return self.recompute()

    def recompute(self):
        now = self.rt.now()
        changes = []
        for n, e in self.table.items():
            if n == self.id:
                continue
            age = now - e["ts"]
            new = ALIVE if age < self.cfg.T_suspect else (SUSPECT if age < self.cfg.T_dead else DEAD)
            if new != e["state"]:
                changes.append((n, e["state"], new))
                e["state"] = new
                e["since"] = now
                self.events.append((self.rt.wall(), n, changes[-1][1], new))
        if len(self.events) > 500:
            self.events = self.events[-500:]
        return changes

    def digest(self):
        return {n: {"hb": e["hb"], "inc": e["inc"], "zone": e["zone"], "addr": e["addr"]}
                for n, e in self.table.items()}

    def merge(self, remote: dict):
        """Merge a gossiped table.  Returns state changes caused by it."""
        now = self.rt.now()
        changes = []
        for n, r in remote.items():
            if n == self.id:
                me = self.table[n]
                if r["inc"] > me["inc"]:
                    # Someone has a newer incarnation of *me* (should not
                    # happen); refute by jumping past it.
                    me["inc"] = r["inc"] + 1
                continue
            e = self.table.get(n)
            if e is None:
                self.table[n] = {"hb": r["hb"], "inc": r["inc"], "zone": r["zone"], "addr": r["addr"],
                                 "ts": now, "state": ALIVE, "since": now}
                changes.append((n, None, ALIVE))
                self.events.append((self.rt.wall(), n, None, ALIVE))
                continue
            if (r["inc"], r["hb"]) > (e["inc"], e["hb"]):
                e["hb"], e["inc"], e["addr"], e["zone"] = r["hb"], r["inc"], r["addr"], r["zone"]
                e["ts"] = now
                if e["state"] != ALIVE:
                    changes.append((n, e["state"], ALIVE))
                    self.events.append((self.rt.wall(), n, e["state"], ALIVE))
                    e["state"] = ALIVE
                    e["since"] = now
        return changes

    def gossip_targets(self, seeds_unknown=()):
        peers = self.peers()
        k = self.cfg.gossip_k
        targets = self.rng.sample(peers, min(k, len(peers))) if peers else []
        return targets
