"""Extension E2: state-based CRDTs stored as Phoenix records.

Records of type ``orset`` or ``pncounter`` never need client-side sibling merge:
replicas join concurrent versions automatically (see vclock.reconcile).

OR-Set (add-wins observed-remove set)
    state = {"a": {elem: [tag, ...]}, "r": [tag, ...]}
    tag   = the dot of the write that added the element (globally unique)
    join  = union of add-tags and union of removed tags.
    value = {elem | elem has an add-tag that is not removed}

PN-Counter
    state = {"p": {actor: n}, "n": {actor: n}}, join = entry-wise max,
    value = sum(p) - sum(n).  The actor key is the version's coordinator
    actor; Phoenix's actor rule (see vclock.py) guarantees that an actor's
    writes to one key are causally ordered, which is the PN-Counter's
    requirement for using max as the join.
"""
from __future__ import annotations

ORSET = "orset"
PNCOUNTER = "pncounter"
TYPES = (ORSET, PNCOUNTER)


def empty(t: str):
    if t == ORSET:
        return {"a": {}, "r": []}
    if t == PNCOUNTER:
        return {"p": {}, "n": {}}
    raise ValueError(t)


def join(t: str, x, y):
    if t == ORSET:
        a = {}
        for src in (x.get("a", {}), y.get("a", {})):
            for e, tags in src.items():
                a.setdefault(e, set()).update(tags)
        r = set(x.get("r", [])) | set(y.get("r", []))
        return {"a": {e: sorted(tags) for e, tags in sorted(a.items())}, "r": sorted(r)}
    if t == PNCOUNTER:
        out = {}
        for part in ("p", "n"):
            m = dict(x.get(part, {}))
            for k, v in y.get(part, {}).items():
                m[k] = max(m.get(k, 0), v)
            out[part] = dict(sorted(m.items()))
        return out
    raise ValueError(t)


def orset_add(state, elem: str, tag: str):
    s = join(ORSET, state, {"a": {elem: [tag]}, "r": []})
    return s


def orset_remove(state, elem: str):
    tags = state.get("a", {}).get(elem, [])
    return join(ORSET, state, {"a": {}, "r": list(tags)})


def orset_value(state) -> list:
    removed = set(state.get("r", []))
    return sorted(e for e, tags in state.get("a", {}).items() if any(t not in removed for t in tags))


def pn_add(state, actor: str, delta: int):
    s = {"p": dict(state.get("p", {})), "n": dict(state.get("n", {}))}
    if delta >= 0:
        s["p"][actor] = s["p"].get(actor, 0) + delta
    else:
        s["n"][actor] = s["n"].get(actor, 0) - delta
    return s


def pn_value(state) -> int:
    return sum(state.get("p", {}).values()) - sum(state.get("n", {}).values())


def value_of(t: str, state):
    return orset_value(state) if t == ORSET else pn_value(state)
