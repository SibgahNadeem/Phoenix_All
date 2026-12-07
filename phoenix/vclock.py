"""Vector clocks, versions and sibling reconciliation.

A *version* is a JSON-able dict::

    {"v": value, "c": {actor: counter, ...}, "d": deleted, "t": crdt_type|None, "ts": wall_time}

* ``c`` is the version's vector clock.  It is the client-supplied context with
  the coordinator's own entry incremented (``vclock[actor] = ctx[actor] + 1``).
* ``d`` marks a tombstone (Delete).  Tombstones take part in dominance like any
  other version.
* ``ts`` is only informational (and used by the LWW *mutation*, never by the
  correct system).

Dominance: v1 is obsolete iff ``v1.c <= v2.c`` entry-wise and v1 != v2.
Incomparable clocks are concurrent and both versions are kept as siblings.

Actor ids
---------
Plain "node id" actors are unsafe when two clients write concurrently through
the same coordinator with overlapping stale contexts: the second write would
either collide with (equal clock) or falsely dominate the first one.  Phoenix
therefore uses *actor ids* of the form ``<node>.<disk-epoch>[/<k>]``:

* the *disk epoch* is a random tag created whenever a node starts with an empty
  volume, so counters issued before a disk wipe can never be re-issued;
* the coordinator remembers, per key, the highest counter it issued per actor
  (``issued``).  It uses the first actor ``a`` with ``ctx[a] >= issued[a]`` and
  sets ``c[a] = ctx[a] + 1``.  This keeps every causal history *downward
  closed per actor*, which is exactly what makes entry-wise comparison of
  vector clocks a faithful "happened-before" test.  A new sub-actor ``/k`` is
  only needed when the same coordinator coordinates concurrent writes to the
  same key, so clocks stay small (see docs/design-doc.md).
"""
from __future__ import annotations

import hashlib
import json

from . import crdt as _crdt


def clock_key(c: dict) -> tuple:
    return tuple(sorted(c.items()))


def descends(a: dict, b: dict) -> bool:
    """a >= b entry-wise."""
    for k, n in b.items():
        if a.get(k, 0) < n:
            return False
    return True


def compare(a: dict, b: dict) -> str:
    ge = descends(a, b)
    le = descends(b, a)
    if ge and le:
        return "eq"
    if ge:
        return "gt"
    if le:
        return "lt"
    return "concurrent"


def merge_clocks(*clocks) -> dict:
    out: dict = {}
    for c in clocks:
        for k, n in c.items():
            if out.get(k, 0) < n:
                out[k] = n
    return out


def canonical(versions: list) -> str:
    vs = sorted(versions, key=lambda v: (clock_key(v["c"]), json.dumps(v, sort_keys=True)))
    return json.dumps(vs, sort_keys=True, separators=(",", ":"))


def digest(versions: list) -> str:
    """Digest of a key's version set (used by Merkle leaves and health checks).

    Only the clocks, tombstone flag and value matter; two replicas holding the
    same version set produce the same digest."""
    vs = sorted(versions, key=lambda v: clock_key(v["c"]))
    payload = json.dumps([[sorted(v["c"].items()), v.get("d", False), v.get("v")] for v in vs],
                         sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(payload.encode()).hexdigest()[:20]


def reconcile(versions: list, lww: bool = False, crdt_merge: bool = True) -> list:
    """Keep every version that is not dominated by another one.

    * equal clocks denote the same version (dots are unique); duplicates are
      collapsed deterministically;
    * strictly dominated versions are dropped;
    * (E2) concurrent *live* versions of the same CRDT type are joined into a
      single version whose clock is the join of their clocks.
    * ``lww=True`` is the deliberate MUTATION used by the mutation tests:
      wall-clock last-writer-wins, which silently drops concurrent writes.
    """
    if not versions:
        return []
    if lww:
        best = max(versions, key=lambda v: (v.get("ts", 0), json.dumps(v["c"], sort_keys=True)))
        return [best]
    uniq: dict = {}
    for v in versions:
        k = clock_key(v["c"])
        if k in uniq:
            # Same dot => same version.  Choose deterministically if a CRDT
            # join produced it on two replicas (identical anyway).
            a = json.dumps(uniq[k], sort_keys=True)
            b = json.dumps(v, sort_keys=True)
            if b > a:
                uniq[k] = v
        else:
            uniq[k] = v
    vs = list(uniq.values())
    keep = []
    for i, v in enumerate(vs):
        dominated = False
        for j, w in enumerate(vs):
            if i != j and descends(w["c"], v["c"]) and not descends(v["c"], w["c"]):
                dominated = True
                break
        if not dominated:
            keep.append(v)
    if crdt_merge and len(keep) > 1:
        keep = _crdt_join(keep)
    keep.sort(key=lambda v: clock_key(v["c"]))
    return keep


def _crdt_join(vs: list) -> list:
    groups: dict = {}
    rest = []
    for v in vs:
        t = v.get("t")
        if t and not v.get("d"):
            groups.setdefault(t, []).append(v)
        else:
            rest.append(v)
    for t, g in groups.items():
        if len(g) == 1:
            rest.append(g[0])
            continue
        g = sorted(g, key=lambda v: clock_key(v["c"]))
        state = g[0]["v"]
        for v in g[1:]:
            state = _crdt.join(t, state, v["v"])
        rest.append({"v": state, "c": merge_clocks(*[v["c"] for v in g]), "d": False, "t": t,
                     "ts": max(v.get("ts", 0) for v in g)})
    return rest


def live(versions: list) -> list:
    return [v for v in versions if not v.get("d")]


def context_of(versions: list) -> dict:
    return merge_clocks(*[v["c"] for v in versions]) if versions else {}
