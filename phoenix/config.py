"""Node configuration (env vars / CLI flags).  Times are in seconds."""
from __future__ import annotations

import os
from dataclasses import dataclass, field, fields


def _env(name, default, cast):
    v = os.environ.get(name)
    if v is None or v == "":
        return default
    if cast is bool:
        return v.lower() in ("1", "true", "yes", "on")
    return cast(v)


@dataclass
class Config:
    # quorum / placement
    N: int = 3
    R: int = 2
    W: int = 2
    V: int = 64
    zone_aware: bool = True
    sloppy: bool = True                # default for client requests
    # membership / failure detection (F5)
    T_gossip: float = 0.5
    gossip_k: int = 2
    T_suspect: float = 3.0
    T_dead: float = 60.0
    # RPC
    T_rpc: float = 1.0
    # healing (F6-F10)
    hinted_handoff: bool = True
    read_repair: bool = True
    anti_entropy: bool = True
    T_ae: float = 10.0
    merkle_depth: int = 10
    T_hint: float = 1.0                # hint delivery scan period
    T_handoff_gc: float = 5.0
    T_gc: float = 600.0                # tombstone grace period
    tombstone_policy: str = "safe"     # safe | naive | immediate (mutation)
    handoff_gc_policy: str = "safe"    # safe | premature (mutation)
    stale_rejoin_wipe: bool = False    # optional extra guard: wipe local data if down > T_gc
    T_health: float = 2.0
    # E8 throttling (bytes/s, 0 = unlimited) and priorities
    throttle: bool = True
    rate_hints: float = 8e6
    rate_readrepair: float = 0.0
    rate_antientropy: float = 8e6
    rate_rereplication: float = 8e6
    repair_priority: bool = True       # fewest live replicas first
    ae_batch_keys: int = 200
    # E2 CRDT auto-merge
    crdt_merge: bool = True
    # mutations for the mutation tests (never enabled in normal operation)
    mutation_lww: bool = False
    # security (optional HMAC on the peer API, reused from ReplicaLab)
    secret: str = ""

    @classmethod
    def from_env(cls, **overrides):
        c = cls()
        for f in fields(cls):
            env_name = "PHOENIX_" + f.name.upper() if f.name not in ("N", "R", "W", "V") else f.name
            cur = getattr(c, f.name)
            setattr(c, f.name, _env(env_name, cur, type(cur)))
        for k, v in overrides.items():
            setattr(c, k, v)
        return c

    def replace(self, **kv):
        d = {f.name: getattr(self, f.name) for f in fields(self)}
        d.update(kv)
        return Config(**d)

    def as_dict(self):
        return {f.name: getattr(self, f.name) for f in fields(self) if f.name != "secret"}
