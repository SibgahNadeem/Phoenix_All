"""Spec 05 §2.6 extension tests: E2 CRDTs and E8 repair throttling/priorities."""
import asyncio

from phoenix import crdt
from phoenix.runtime import SimRuntime, run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.throttle import TokenBucket


# ------------------------------------------------------------------ E2 CRDTs
def test_crdt_join_laws(seed):
    import random
    r = random.Random(seed)

    def rand_orset():
        s = crdt.empty("orset")
        for _ in range(r.randint(0, 5)):
            e = r.choice("abcde")
            if r.random() < 0.7:
                s = crdt.orset_add(s, e, f"t{r.getrandbits(16)}")
            else:
                s = crdt.orset_remove(s, e)
        return s

    def rand_pn():
        s = crdt.empty("pncounter")
        for _ in range(r.randint(0, 5)):
            s = crdt.pn_add(s, r.choice("xyz"), r.randint(-3, 5))
        return s
    for t, gen in (("orset", rand_orset), ("pncounter", rand_pn)):
        for _ in range(300):
            a, b, c = gen(), gen(), gen()
            j = lambda x, y: crdt.join(t, x, y)
            assert j(a, b) == j(b, a)
            assert j(j(a, b), c) == j(a, j(b, c))
            assert j(a, a) == j(a, crdt.empty(t)) or t == "pncounter"
            assert j(j(a, b), b) == j(a, b)


def test_orset_cart_converges_after_partition(seed):
    """E2: an OR-Set cart converges after a partition WITHOUT client-side merge."""
    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        key = "cart:crdt"
        await cl.client_call("c", "n1", "crdt_update", {"key": key, "type": "orset", "op": "add", "arg": "milk"})
        await asyncio.sleep(1)
        cl.partition_zones({"A": ["cA"], "B": ["cB"]})
        await asyncio.sleep(4)
        for item in ("apple", "bread"):
            r = await cl.client_call("cA", "n2", "crdt_update", {"key": key, "type": "orset", "op": "add", "arg": item})
            assert r["status"] == "ok", r
        for item in ("pear", "cheese"):
            r = await cl.client_call("cB", "n5", "crdt_update", {"key": key, "type": "orset", "op": "add", "arg": item})
            assert r["status"] == "ok", r
        rA = await cl.client_call("cA", "n1", "client_get", {"key": key})
        rB = await cl.client_call("cB", "n4", "client_get", {"key": key})
        cl.heal_partition()
        t = await cl.wait_converged(30)
        g = await cl.client_call("c", "n6", "client_get", {"key": key})
        # every replica holds exactly ONE version (no siblings) after healing
        sib_counts = {n: len(cl.nodes[n].store.get(key)) for n in cl.running_nodes() if key in cl.nodes[n].store.data}
        await cl.stop()
        return rA, rB, g, t, sib_counts
    rA, rB, g, t, sc = run_sim(scenario)
    print("zone A saw", rA.get("crdt_value"), "zone B saw", rB.get("crdt_value"), "after heal:", g.get("crdt_value"), sc)
    assert rA["crdt_value"] == ["apple", "bread", "milk"]
    assert rB["crdt_value"] == ["cheese", "milk", "pear"]
    assert len(g["siblings"]) == 1
    assert g["crdt_value"] == ["apple", "bread", "cheese", "milk", "pear"]
    assert set(sc.values()) == {1}


def test_pncounter_concurrent_increments(seed):
    """E2: concurrent increments on both sides of a partition (and through the
    same coordinator) are all counted."""
    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        key = "likes"
        cl.partition_zones({"A": ["cA"], "B": ["cB"]})
        await asyncio.sleep(4)

        async def inc(client, via, d, n):
            for _ in range(n):
                r = await cl.client_call(client, via, "crdt_update", {"key": key, "type": "pncounter", "op": "add", "arg": d})
                assert r["status"] == "ok", r
        await asyncio.gather(inc("cA", "n1", 1, 10), inc("cA", "n1", 1, 5), inc("cB", "n4", 2, 10), inc("cB", "n6", -1, 3))
        cl.heal_partition()
        await cl.wait_converged(30)
        g = await cl.client_call("c", "n2", "client_get", {"key": key})
        await cl.stop()
        return g
    g = run_sim(scenario)
    print("counter after heal:", g.get("crdt_value"), "siblings:", len(g["siblings"]))
    assert g["crdt_value"] == 10 + 5 + 20 - 3
    assert len(g["siblings"]) == 1


def test_orset_add_wins(seed):
    """E2: concurrent remove (zone A) and add (zone B) of the same element -> add wins."""
    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        key = "cart:aw"
        await cl.client_call("c", "n1", "crdt_update", {"key": key, "type": "orset", "op": "add", "arg": "x"})
        await asyncio.sleep(1)
        cl.partition_zones({"A": ["cA"], "B": ["cB"]})
        await asyncio.sleep(4)
        await cl.client_call("cA", "n1", "crdt_update", {"key": key, "type": "orset", "op": "remove", "arg": "x"})
        await cl.client_call("cB", "n4", "crdt_update", {"key": key, "type": "orset", "op": "add", "arg": "x"})
        await cl.client_call("cA", "n2", "crdt_update", {"key": key, "type": "orset", "op": "add", "arg": "y"})
        await cl.client_call("cA", "n2", "crdt_update", {"key": key, "type": "orset", "op": "remove", "arg": "y"})
        cl.heal_partition()
        await cl.wait_converged(30)
        g = await cl.client_call("c", "n5", "client_get", {"key": key})
        await cl.stop()
        return g
    g = run_sim(scenario)
    assert g["crdt_value"] == ["x"]


# ------------------------------------------------------------------ E8 throttling
def test_token_bucket_rate(seed):
    """E8: a token bucket limits throughput to its rate (plus one burst)."""
    async def scenario():
        rt = SimRuntime()
        b = TokenBucket(rt, rate=100_000, burst=10_000)
        t0 = rt.now()
        for _ in range(100):
            await b.take(10_000)          # 1 MB total
        return rt.now() - t0
    el = run_sim(scenario)
    print(f"1 MB at 100 kB/s took {el:.2f}s")
    assert 9.5 <= el <= 10.5


def _rebuild(seed, throttle, rate, priority, wipe=("n2",), n_keys=1500, pad=200):
    cfg = sim_config(throttle=throttle, rate_antientropy=rate, rate_rereplication=rate, repair_priority=priority,
                     T_ae=2.0)
    order = []

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        for i in range(n_keys):
            await cl.put(f"x{i}", {"i": i, "pad": "p" * pad}, via=f"n{1 + i % 6}")
        await asyncio.sleep(3)
        for n in wipe:
            await cl.wipe(n)
        for n in wipe:
            await cl.restart(n)
        for n in cl.running_nodes():
            orig = cl.nodes[n].sync_range

            async def rec(start, end, peer, mech="antientropy", _orig=orig, _n=n):
                r = cl.nodes[_n].ring.range_of_hash(end)
                order.append((cl.now, _n, peer, start, end))
                return await _orig(start, end, peer, mech)
            cl.nodes[n].sync_range = rec
        t0 = cl.now
        # time until no key is left with a single replica, and until fully healed
        t_single = None
        while cl.now - t0 < 400:
            st = cl.state()
            holders = st["holders"]
            ring = st["ring"]
            single = sum(1 for k, hs in holders.items() if sum(1 for p in ring.lookup(k)[0] if p in hs) <= 1)
            if single == 0 and t_single is None:
                t_single = cl.now - t0
            if not st["under"] and not st["diverged"]:
                break
            await asyncio.sleep(0.5)
        t_full = cl.now - t0
        await cl.stop()
        return t_single, t_full, order
    return run_sim(scenario)


def test_throttle_slows_rebuild(seed):
    """E8: the throttle bounds repair bandwidth (rebuild takes ~data/rate)."""
    ts1, tf_fast, _ = _rebuild(seed, throttle=False, rate=0, priority=True, pad=1000)
    ts2, tf_slow, _ = _rebuild(seed, throttle=True, rate=20_000, priority=True, pad=1000)
    print(f"rebuild of ~1500 keys x 1 kB: unthrottled {tf_fast:.1f}s, throttled at 20 kB/s per mechanism per node {tf_slow:.1f}s")
    assert tf_slow > 2.5 * tf_fast


def test_repair_priority_fewest_replicas_first(seed):
    """E8: with two nodes of zone A wiped, ranges that lost 2 of 3 replicas
    (one live replica left) are repaired before ranges that lost 1 -- so the
    time until no key has a single replica is shorter with priorities on."""
    ts_on, tf_on, order_on = _rebuild(seed, True, 40_000, True, wipe=("n2", "n3"))
    ts_off, tf_off, order_off = _rebuild(seed, True, 40_000, False, wipe=("n2", "n3"))
    print(f"priority ON : no single-replica key after {ts_on:.1f}s, fully healed {tf_on:.1f}s")
    print(f"priority OFF: no single-replica key after {ts_off:.1f}s, fully healed {tf_off:.1f}s")
    assert ts_on < ts_off
