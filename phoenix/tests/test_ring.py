"""Spec 05 §2.1 Ring and placement."""
import random
import statistics

from phoenix.ring import Ring

ZONES = {"n1": "A", "n2": "A", "n3": "A", "n4": "B", "n5": "B", "n6": "B"}


def keys(n, seed=0):
    r = random.Random(seed)
    return [f"key-{r.getrandbits(64):x}" for _ in range(n)]


def test_preference_list_distinct(seed):
    """TestPreferenceListDistinct: N distinct physical nodes per key (for every V)."""
    for V in (1, 16, 64, 256):
        ring = Ring(ZONES, vnodes=V, n=3)
        for k in keys(5000, seed):
            pref, ext = ring.lookup(k)
            assert len(pref) == 3 and len(set(pref)) == 3, (V, k, pref)
            assert not set(pref) & set(ext)
            assert len(pref) + len(ext) == 6       # extended list = remaining nodes in walk order


def test_zone_aware_placement(seed):
    """TestZoneAwarePlacement: every key spans both zones (2+1 or 1+2), also
    with a node removed from the ring."""
    for members in (ZONES, {k: v for k, v in ZONES.items() if k != "n2"}):
        ring = Ring(members, vnodes=64, n=3)
        for k in keys(10000, seed):
            zs = [members[p] for p in ring.lookup(k)[0]]
            assert set(zs) == {"A", "B"}, (k, zs)


def test_zone_constraint_off_counts_single_zone_keys(seed):
    """Report: how many keys would have all replicas on one computer without
    the zone constraint (spec 02 §3 / 03 §2 analysis)."""
    ks = keys(10000, seed)
    ring = Ring(ZONES, vnodes=64, n=3, zone_aware=False)
    single = sum(1 for k in ks if len({ZONES[p] for p in ring.lookup(k)[0]}) == 1)
    print(f"zone constraint OFF: {single}/{len(ks)} keys ({100 * single / len(ks):.1f}%) have all 3 replicas in one zone")
    assert single > 0
    ring_on = Ring(ZONES, vnodes=64, n=3, zone_aware=True)
    assert all(len({ZONES[p] for p in ring_on.lookup(k)[0]}) == 2 for k in ks)


def test_load_balance(seed):
    """TestLoadBalance: stddev of keys per node decreases as V grows (reported)."""
    ks = keys(20000, seed)
    res = {}
    for V in (1, 16, 64, 256):
        ring = Ring(ZONES, vnodes=V, n=3)
        cnt = {n: 0 for n in ZONES}
        for k in ks:
            for p in ring.lookup(k)[0]:
                cnt[p] += 1
        mean = statistics.mean(cnt.values())
        res[V] = statistics.pstdev(cnt.values()) / mean
        print(f"V={V:4d} keys/node={sorted(cnt.values())} rel.stddev={res[V]:.3f}")
    assert res[256] < res[1]
    assert res[64] < res[1]
    assert res[256] <= res[16] * 1.25


def test_ring_determinism(seed):
    """TestRingDeterminism: identical membership views give identical
    preference lists and identical range boundaries on all nodes."""
    items = list(ZONES.items())
    random.Random(seed).shuffle(items)
    r1 = Ring(dict(items), vnodes=64, n=3)
    r2 = Ring(dict(sorted(items)), vnodes=64, n=3)
    for k in keys(5000, seed):
        assert r1.lookup(k) == r2.lookup(k)
    assert [r[:3] for r in r1.ranges()] == [r[:3] for r in r2.ranges()]


def test_ring_determinism_across_sim_nodes(seed):
    """Same check on the views that the 6 simulated nodes built via gossip."""
    import asyncio
    from phoenix.runtime import run_sim
    from phoenix.sim.cluster import SimCluster

    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        out = {n: [cl.nodes[n].ring.lookup(k)[0] for k in keys(500, seed)] for n in cl.nodes}
        await cl.stop()
        return out
    out = run_sim(scenario)
    first = next(iter(out.values()))
    assert all(v == first for v in out.values())
