"""Spec 05 §2.2 Versioning."""
import itertools
import random

from phoenix import vclock
from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster


def rand_clock(r):
    return {a: r.randint(1, 4) for a in r.sample(["a", "b", "c", "d"], r.randint(0, 4))}


def test_dominance_and_concurrency(seed):
    """TestDominanceAndConcurrency: compare + merge laws."""
    assert vclock.compare({"a": 1}, {"a": 1}) == "eq"
    assert vclock.compare({"a": 2}, {"a": 1}) == "gt"
    assert vclock.compare({"a": 1}, {"a": 1, "b": 1}) == "lt"
    assert vclock.compare({"a": 2}, {"a": 1, "b": 1}) == "concurrent"
    assert vclock.compare({}, {"a": 1}) == "lt"
    r = random.Random(seed)
    for _ in range(2000):
        x, y, z = rand_clock(r), rand_clock(r), rand_clock(r)
        m = vclock.merge_clocks
        assert m(m(x, y), z) == m(x, m(y, z))                    # associative
        assert m(x, y) == m(y, x)                                # commutative
        assert m(x, x) == x                                      # idempotent
        assert vclock.descends(m(x, y), x) and vclock.descends(m(x, y), y)   # upper bound
        c = vclock.compare(x, y)
        assert {"eq": "eq", "gt": "lt", "lt": "gt", "concurrent": "concurrent"}[c] == vclock.compare(y, x)
    # reconcile is order-independent and keeps exactly the maximal versions
    for _ in range(300):
        vs = [{"v": i, "c": rand_clock(r), "d": False} for i in range(5)]
        vs = list({vclock.clock_key(v["c"]): v for v in vs}.values())
        outs = {vclock.canonical(vclock.reconcile(list(p))) for p in itertools.permutations(vs)}
        assert len(outs) == 1
        kept = vclock.reconcile(vs)
        for v in vs:
            dominated = any(vclock.compare(w["c"], v["c"]) == "gt" for w in vs)
            assert (v in kept) == (not dominated)


async def _cluster(seed, **kw):
    cl = SimCluster(seed=seed, **kw)
    await cl.start()
    return cl


def test_concurrent_writes_siblings(seed):
    """TestConcurrentWritesSiblings: two writes with the same context -> 2 siblings, never 1.
    Checked through two different coordinators AND through the same coordinator
    (the case where naive per-node counters would collide)."""
    async def scenario():
        cl = await _cluster(seed)
        for key, vias in (("k-diff", ("n1", "n5")), ("k-same", ("n2", "n2"))):
            r = await cl.put(key, {"items": ["base"]})
            ctx = r["context"]
            a = await cl.put(key, {"items": ["base", "x"]}, ctx, via=vias[0])
            b = await cl.put(key, {"items": ["base", "y"]}, ctx, via=vias[1])
            assert a["status"] == b["status"] == "ok"
            g = await cl.get(key, via="n3")
            vals = sorted(tuple(s["value"]["items"]) for s in g["siblings"])
            assert vals == [("base", "x"), ("base", "y")], g
            assert vclock.compare(a["context"], b["context"]) == "concurrent"
        await cl.stop()
    run_sim(scenario)


def test_merge_supersedes(seed):
    """TestMergeSupersedes: a write with the merged context replaces all siblings."""
    async def scenario():
        cl = await _cluster(seed)
        await cl.put("k", {"items": [1]}, {}, via="n1")
        await cl.put("k", {"items": [2]}, {}, via="n4")
        await cl.put("k", {"items": [3]}, {}, via="n4")
        g = await cl.get("k")
        assert len(g["siblings"]) == 3
        merged = sorted({i for s in g["siblings"] for i in s["value"]["items"]})
        await cl.put("k", {"items": merged}, g["context"], via="n6")
        await asyncio.sleep(1)
        g2 = await cl.get("k", via="n2")
        assert len(g2["siblings"]) == 1 and g2["siblings"][0]["value"]["items"] == [1, 2, 3]
        await cl.stop()
    import asyncio
    run_sim(scenario)


def test_tombstone_dominance(seed):
    """TestTombstoneDominance: a delete dominates the versions in its context;
    a concurrent put survives as a sibling."""
    async def scenario():
        cl = await _cluster(seed)
        r = await cl.put("k", {"v": 1})
        g = await cl.get("k")
        d = await cl.delete("k", g["context"], via="n4")
        assert d["status"] == "ok"
        g2 = await cl.get("k", via="n6")
        assert g2["status"] == "not_found" and g2["tombstones"] == 1
        # concurrent put + delete from the same context
        r = await cl.put("k2", {"v": 1})
        g = await cl.get("k2")
        await cl.delete("k2", g["context"], via="n1")
        await cl.put("k2", {"v": 2}, g["context"], via="n5")
        g3 = await cl.get("k2", via="n3")
        assert g3["status"] == "ok" and [s["value"] for s in g3["siblings"]] == [{"v": 2}]
        versions = cl.nodes[cl.nodes["n1"].ring.preference_list("k2")[0]].store.get("k2")
        assert sorted(v["d"] for v in versions) == [False, True]   # tombstone kept as sibling
        await cl.stop()
    run_sim(scenario)
