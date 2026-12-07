"""Spec 05 §2.4 Healing mechanisms (simulated network, virtual time)."""
import asyncio
import os
import tempfile

from phoenix import vclock
from phoenix.checker import check
from phoenix.membership import DEAD
from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.workload import CartWorkload


async def preload(cl, n, prefix="k", via_nodes=None, **kw):
    via_nodes = via_nodes or cl.running_nodes()
    for i in range(n):
        r = await cl.put(f"{prefix}{i}", {"i": i}, via=via_nodes[i % len(via_nodes)], **kw)
        assert r["status"] == "ok", r


def keys_of(cl, node, keys):
    """Keys whose preference list (ground-truth full ring) contains node."""
    from phoenix.ring import Ring
    ring = Ring(cl.members(), cl.cfg.V, cl.cfg.N)
    return [k for k in keys if node in ring.lookup(k)[0]]


def test_hinted_handoff(seed):
    """TestHintedHandoff: a node down for 10 s receives all missed writes from
    hints; hints are deleted afterwards (anti-entropy and read repair off)."""
    cfg = sim_config(anti_entropy=False, read_repair=False, T_dead=60)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        await cl.crash("n2")
        await asyncio.sleep(4)          # n2 is SUSPECT -> fallbacks + hints
        keys = [f"h{i}" for i in range(200)]
        for i, k in enumerate(keys):
            assert (await cl.put(k, {"i": i}, via=["n1", "n3", "n4", "n5", "n6"][i % 5]))["status"] == "ok"
        await asyncio.sleep(10 - 4 - 1)
        hints_before = sum(len(cl.nodes[n].store.hints) for n in cl.running_nodes())
        await cl.restart("n2")
        await asyncio.sleep(5)
        mine = keys_of(cl, "n2", keys)
        missing = [k for k in mine if k not in cl.nodes["n2"].store.data]
        hints_after = sum(len(cl.nodes[n].store.hints) for n in cl.running_nodes())
        st = cl.state()
        await cl.stop()
        return hints_before, len(mine), missing, hints_after, st["orphans"]
    hb, nm, missing, ha, orphans = run_sim(scenario)
    print(f"hints queued={hb} keys for n2={nm} missing={len(missing)} hints left={ha} fallback copies left={orphans}")
    assert hb >= nm > 0
    assert missing == []
    assert ha == 0
    assert orphans == 0


def test_hints_survive_fallback_restart(seed):
    """TestHintsSurviveFallbackRestart: fallbacks crash and restart (SQLite
    disk) before delivering; the hints are still delivered."""
    cfg = sim_config(anti_entropy=False, read_repair=False, T_dead=60)
    tmp = tempfile.mkdtemp(prefix="phx-hints-")

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg, sqlite_dir=tmp)
        await cl.start()
        await cl.crash("n5")
        await asyncio.sleep(4)
        keys = [f"s{i}" for i in range(120)]
        for i, k in enumerate(keys):
            assert (await cl.put(k, {"i": i}, via="n1"))["status"] == "ok"
        holders = [n for n in cl.running_nodes() if cl.nodes[n].store.hints]
        n_hints = sum(len(cl.nodes[n].store.hints) for n in holders)
        for n in holders:                 # every fallback holding hints restarts
            await cl.crash(n)
        for n in holders:
            await cl.restart(n)
        reloaded = sum(len(cl.nodes[n].store.hints) for n in holders)
        await cl.restart("n5")
        await asyncio.sleep(6)
        mine = keys_of(cl, "n5", keys)
        missing = [k for k in mine if k not in cl.nodes["n5"].store.data]
        left = sum(len(cl.nodes[n].store.hints) for n in cl.running_nodes())
        await cl.stop()
        return holders, n_hints, reloaded, mine, missing, left
    holders, nh, rl, mine, missing, left = run_sim(scenario)
    print(f"fallbacks restarted={holders} hints before={nh} reloaded from SQLite={rl} delivered->missing={len(missing)}")
    assert holders and nh > 0 and rl == nh
    assert mine and not missing and left == 0


def test_read_repair(seed):
    """TestReadRepair: a stale replica is fixed after one read of the key."""
    cfg = sim_config(anti_entropy=False, hinted_handoff=False, T_dead=60)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        keys = [f"r{i}" for i in range(60)]
        await preload(cl, 60, "r")
        await cl.crash("n3")
        await asyncio.sleep(4)
        mine = keys_of(cl, "n3", keys)
        for k in mine:   # strict quorum: n3 simply misses the update
            g = await cl.get(k)
            assert (await cl.put(k, {"new": k}, g["context"], sloppy=False))["status"] == "ok"
        await cl.restart("n3")
        await asyncio.sleep(1)
        stale_before = [k for k in mine if cl.nodes["n3"].store.get(k) and
                        cl.nodes["n3"].store.get(k)[0]["v"] != {"new": k}]
        for k in mine:
            await cl.get(k, via="n6", R=2)       # one read each
        await asyncio.sleep(1.5)
        stale_after = [k for k in mine if not cl.nodes["n3"].store.get(k) or
                       cl.nodes["n3"].store.get(k)[0]["v"] != {"new": k}]
        rr = sum(cl.nodes[n].counters["read_repairs"] for n in cl.running_nodes())
        await cl.stop()
        return mine, stale_before, stale_after, rr
    mine, sb, sa, rr = run_sim(scenario)
    print(f"keys on n3={len(mine)} stale before reads={len(sb)} stale after one read each={len(sa)} read repairs={rr}")
    assert len(sb) == len(mine) > 0
    assert sa == []


def test_merkle_finds_cold_divergence(seed):
    """TestMerkleFindsColdDivergence: hints off, unread keys converge through
    anti-entropy, and #keys exchanged ~ #divergent keys (not the data size)."""
    cfg = sim_config(hinted_handoff=False, read_repair=False, T_dead=60, T_ae=2.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        await preload(cl, 2000, "base")
        await asyncio.sleep(5)
        ex0 = sum(cl.nodes[n].counters["ae_keys_exchanged"] for n in cl.nodes)
        await cl.crash("n4")
        await asyncio.sleep(4)
        keys = [f"cold{i}" for i in range(400)]
        for i, k in enumerate(keys):
            assert (await cl.put(k, {"i": i}, via="n1", sloppy=False))["status"] == "ok"
        divergent = keys_of(cl, "n4", keys)
        await cl.restart("n4")
        t = await cl.wait_converged(60)
        ex = sum(cl.nodes[n].counters["ae_keys_exchanged"] for n in cl.nodes) - ex0
        total = len(cl.state()["holders"])
        ae_bytes = cl.repair_bytes()["antientropy"]
        await cl.stop()
        return len(divergent), ex, total, t, ae_bytes
    nd, ex, total, t, b = run_sim(scenario)
    print(f"divergent keys={nd} keys exchanged={ex} total keys={total} converged in {t}s AE bytes={b}")
    assert t is not None
    assert nd <= ex <= 2 * nd + 10          # each divergent key may be synced with up to 2 peers
    assert ex < total / 4


def test_rereplication(seed):
    """TestReReplication: a node DEAD past T_dead, then every key has N replicas again (both zones)."""
    cfg = sim_config(T_dead=10.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        await preload(cl, 600, "rr")
        await asyncio.sleep(3)
        await cl.crash("n3")
        t0 = cl.now
        t = await cl.wait_converged(timeout=60, exclude={"n3"})
        st = cl.state(exclude={"n3"})
        rb = cl.repair_bytes()
        await cl.stop()
        return t, st, rb
    t, st, rb = run_sim(scenario)
    print(f"N replicas restored after {t:.1f}s (T_dead=10s); re-replication bytes={rb['rereplication']}")
    assert t is not None and t >= cfg.T_dead - 1
    assert not st["under"] and not st["diverged"] and not st["single_zone"]
    assert rb["rereplication"] > 0


def test_phoenix_empty_disk(seed):
    """TestPhoenixEmptyDisk: a node restarts with an empty volume and has its full data set after healing."""
    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        await preload(cl, 800, "p")
        await asyncio.sleep(3)
        expected = keys_of(cl, "n5", [f"p{i}" for i in range(800)])
        before = {k: cl.nodes["n5"].store.digest_of(k) for k in expected}
        await cl.wipe("n5")
        await cl.restart("n5")
        assert len(cl.nodes["n5"].store) == 0
        t = await cl.wait_converged(60)
        after = {k: cl.nodes["n5"].store.digest_of(k) for k in expected}
        n_local = len(cl.nodes["n5"].store)
        await cl.stop()
        return expected, before, after, t, n_local
    exp, before, after, t, nl = run_sim(scenario)
    print(f"n5 rebuilt {nl} keys in {t}s")
    assert t is not None and before == after and nl == len(exp)


def test_handoff_gc_safe(seed):
    """TestHandoffGCSafe: temporary replicas are deleted only after the
    returning node's ranges match (checked at every single deletion)."""
    cfg = sim_config(T_dead=8.0)
    violations, deletions = [], []

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        await preload(cl, 400, "g")
        await cl.crash("n2")
        await asyncio.sleep(cfg.T_dead + 6)           # re-replication to temporary replicas
        await preload(cl, 100, "g2", via_nodes=["n1", "n4"])   # writes only the temp replicas see
        # hook every node's remove_key to verify safety at the moment of deletion
        for n in cl.running_nodes():
            st = cl.nodes[n].store
            orig = st.remove_key

            async def hooked(key, expect_digest=None, _orig=orig, _n=n):
                node = cl.nodes[_n]
                mine = node.store.get(key)
                pref = node.ring.lookup(key)[0]
                if "n2" in pref and _n not in pref and not all(v.get("d") for v in mine):
                    theirs = cl.nodes["n2"].store.get(key) if cl.nodes["n2"].running else []
                    if not theirs or vclock.digest(vclock.reconcile(theirs + mine)) != vclock.digest(theirs):
                        violations.append((cl.now, _n, key))
                    deletions.append((cl.now, _n, key))
                return await _orig(key, expect_digest)
            st.remove_key = hooked
        await cl.wipe("n2")
        await cl.restart("n2")                         # returns with an EMPTY disk
        t = await cl.wait_converged(60, require_no_orphans=True)
        st = cl.state()
        await cl.stop()
        return t, st
    t, st = run_sim(scenario)
    print(f"temporary replicas deleted={len(deletions)} unsafe deletions={len(violations)} converged in {t}s")
    assert deletions, "expected temporary replicas to be garbage-collected"
    assert violations == []
    assert t is not None and st["orphans"] == 0


def _resurrection_scenario(seed, policy):
    cfg = sim_config(T_dead=6.0, T_gc=5.0, tombstone_policy=policy, T_handoff_gc=1.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        key = "victim"
        r = await cl.put(key, {"items": ["old"]})
        history = [{"op": "put", "key": key, "status": "ok", "vc": r["context"], "zone": "A", "t0": 0, "t1": 0}]
        await asyncio.sleep(2)
        stale = cl.nodes["n1"].ring.preference_list(key)[0]
        await cl.crash(stale)                     # this replica keeps the old live value on disk
        g = await cl.get(key, via=[n for n in cl.running_nodes()][0])
        via = cl.running_nodes()[0]
        d = await cl.delete(key, g["context"], via=via)
        assert d["status"] == "ok"
        history.append({"op": "del", "key": key, "status": "ok", "vc": d["context"], "ctx": g["context"],
                        "zone": "A", "t0": 1, "t1": 1})
        await asyncio.sleep(cfg.T_dead + cfg.T_gc + 15)     # long outage > T_gc
        gone_while_down = all(key not in cl.nodes[n].store.data for n in cl.running_nodes())
        await cl.restart(stale)                  # comes back with the OLD live value
        await cl.wait_converged(30)
        await asyncio.sleep(15)
        g2 = await cl.get(key, via=cl.running_nodes()[1])
        rep = check(history, cl.dumps(), cl.members(), time_to_heal=0.0)
        await cl.stop()
        return gone_while_down, g2["status"], rep
    return run_sim(scenario)


def test_resurrection(seed):
    """TestResurrection: (a) naive tombstone GC resurrects a deleted record when
    a stale replica returns after T_gc; (b) Phoenix's GC policy prevents it."""
    gone, status, rep = _resurrection_scenario(seed, "naive")
    print(f"(a) naive GC: tombstone gone while replica down={gone}, read after return -> {status}, C6 resurrected={rep['C6_resurrected']}")
    assert gone and status == "ok" and rep["C6_resurrected"] == 1
    gone, status, rep = _resurrection_scenario(seed, "safe")
    print(f"(b) safe GC: tombstone gone while replica down={gone}, read after return -> {status}, C6 resurrected={rep['C6_resurrected']}")
    assert not gone and status == "not_found" and rep["C6_resurrected"] == 0


def test_tombstones_eventually_collected(seed):
    """With every replica alive and confirmed, tombstones are removed after T_gc."""
    cfg = sim_config(T_gc=5.0, T_handoff_gc=1.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        for i in range(20):
            r = await cl.put(f"t{i}", {"i": i})
            await cl.delete(f"t{i}", r["context"])
        await asyncio.sleep(3)
        n_before = sum(1 for n in cl.nodes for k in cl.nodes[n].store.data if k.startswith("t"))
        await asyncio.sleep(cfg.T_gc + 10)
        n_after = sum(1 for n in cl.nodes for k in cl.nodes[n].store.data if k.startswith("t"))
        await cl.stop()
        return n_before, n_after
    b, a = run_sim(scenario)
    print(f"tombstone copies before GC={b} after={a}")
    assert b == 60 and a == 0


def test_partition_both_sides_write(seed):
    """TestPartitionBothSidesWrite: during a 2-zone partition both sides accept
    writes; after healing C1-C6 pass."""
    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        clients, by_zone = [], {}
        for z, ns in cl.zones.items():
            for i in range(3):
                clients.append((f"c{z}{i}", z, ns))
                by_zone.setdefault(z, []).append(f"c{z}{i}")
        wl = CartWorkload(cl.client_call, clients, lambda: cl.now, keys=20, rate=5, seed=seed)
        task = asyncio.get_running_loop().create_task(wl.run(40))
        await asyncio.sleep(10)
        cl.partition_zones(by_zone)
        t_part = cl.now
        await asyncio.sleep(20)
        cl.heal_partition()
        t_heal = cl.now
        await task
        t_stop = cl.now
        tth = await cl.wait_converged(60)
        await asyncio.sleep(10)
        during = [h for h in wl.history if t_part <= h["t0"] < t_heal and h["op"] in ("put", "del")]
        rep = check(wl.history, cl.dumps(), cl.members(), time_to_heal=tth, run_name=f"partition-{seed}", t_stop=t_stop, repair_bytes=cl.repair_bytes())
        sibs = max((h.get("nsib", 0) for h in wl.history if h["t0"] > t_heal), default=0)
        await cl.stop()
        return during, rep, sibs
    during, rep, sibs = run_sim(scenario)
    ok = {z: sum(1 for h in during if h["zone"] == z and h["status"] == "ok") for z in "AB"}
    tot = {z: sum(1 for h in during if h["zone"] == z) for z in "AB"}
    print(f"writes during partition ok/total: A {ok['A']}/{tot['A']}  B {ok['B']}/{tot['B']}; max siblings seen after heal={sibs}")
    from phoenix.checker import format_report
    print(format_report(rep))
    assert ok["A"] > 0 and ok["B"] > 0
    assert ok["A"] / tot["A"] >= 0.9 and ok["B"] / tot["B"] >= 0.9
    assert rep["result"] == "PASS"
