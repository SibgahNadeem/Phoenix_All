"""Mutation tests (spec 05 §4): break the system on purpose and show that
the healing checker catches it.  Each test runs the same scenario with the
correct system (checker PASS) and with the mutation (checker FAIL on the
expected check)."""
import asyncio

from phoenix.checker import check, format_report
from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.workload import CartWorkload


def _partition_workload(seed, **cfgkw):
    cfg = sim_config(**cfgkw)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        clients, by_zone = [], {}
        for z, ns in cl.zones.items():
            for i in range(3):
                clients.append((f"c{z}{i}", z, ns))
                by_zone.setdefault(z, []).append(f"c{z}{i}")
        wl = CartWorkload(cl.client_call, clients, lambda: cl.now, keys=10, rate=5, seed=seed)
        task = asyncio.get_running_loop().create_task(wl.run(30))
        await asyncio.sleep(5)
        cl.partition_zones(by_zone)
        await asyncio.sleep(15)
        cl.heal_partition()
        await task
        t_stop = cl.now
        tth = await cl.wait_converged(60)
        await asyncio.sleep(10)
        rep = check(wl.history, cl.dumps(), cl.members(), time_to_heal=tth, t_stop=t_stop,
                    run_name=f"mutation-lww={cfgkw.get('mutation_lww', False)}", repair_bytes=cl.repair_bytes())
        await cl.stop()
        return rep
    return run_sim(scenario)


def test_mutation_lww_instead_of_vector_clocks(seed):
    """Wall-clock LWW instead of vector clocks: C1/C2 must fail."""
    good = _partition_workload(seed)
    bad = _partition_workload(seed, mutation_lww=True)
    print(format_report(good)); print(format_report(bad))
    assert good["result"] == "PASS"
    assert bad["result"] == "FAIL" and bad["C1_lost_writes"] > 0 and bad["C2_silent_drops"] > 0


def _short_outage_delete(seed, policy):
    """A replica is down for a few seconds while a record is deleted with a
    strict quorum (no hint); it returns with the old live value."""
    cfg = sim_config(T_gc=5.0, tombstone_policy=policy, T_handoff_gc=1.0, T_dead=60)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        key = "victim"
        r = await cl.put(key, {"items": ["old"]})
        history = [{"op": "put", "key": key, "status": "ok", "vc": r["context"], "zone": "A", "t0": 0, "t1": 0}]
        await asyncio.sleep(2)
        stale = cl.nodes["n1"].ring.preference_list(key)[0]
        via = [n for n in cl.running_nodes() if n != stale][0]
        await cl.crash(stale)
        g = await cl.get(key, via=via)
        d = await cl.delete(key, g["context"], via=via, sloppy=False)
        assert d["status"] == "ok"
        history.append({"op": "del", "key": key, "status": "ok", "vc": d["context"], "ctx": g["context"],
                        "zone": "A", "t0": 1, "t1": 1})
        await asyncio.sleep(8)
        await cl.restart(stale)
        await asyncio.sleep(30)
        g2 = await cl.get(key, via=via)
        rep = check(history, cl.dumps(), cl.members(), time_to_heal=0.0, run_name=f"tombstone-gc-{policy}")
        await cl.stop()
        return g2["status"], rep
    return run_sim(scenario)


def test_mutation_immediate_tombstone_gc(seed):
    """GC tombstones immediately: C6 (resurrection) must fail."""
    status_good, good = _short_outage_delete(seed, "safe")
    status_bad, bad = _short_outage_delete(seed, "immediate")
    print("safe GC: read ->", status_good, "C6 =", good["C6_resurrected"], "| immediate GC: read ->", status_bad,
          "C6 =", bad["C6_resurrected"])
    assert good["C6_resurrected"] == 0 and status_good == "not_found" and good["result"] == "PASS"
    assert bad["C6_resurrected"] >= 1 and bad["result"] == "FAIL" and status_bad == "ok"


def _premature_handoff_scenario(seed, policy):
    """p3 dies -> replacement r gets the key; p2 briefly down; a write is acked
    by p1 and r only (strict quorum); p1 then loses its disk; p3 returns
    (empty), so r is no longer a replica.  Only r still holds the write."""
    cfg = sim_config(T_dead=6.0, handoff_gc_policy=policy, T_handoff_gc=1.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        # choose a key whose preference list has 2 nodes in zone A and 1 in zone B
        ring = cl.nodes["n1"].ring
        key = next(f"key{i}" for i in range(1000)
                   if [cl.zone_of[p] for p in ring.lookup(f"key{i}")[0]].count("A") == 2)
        p1, p2, p3 = ring.lookup(key)[0]
        r0 = await cl.put(key, {"v": 0}, via=p1)
        history = [{"op": "put", "key": key, "status": "ok", "vc": r0["context"], "zone": "A", "t0": 0, "t1": 0}]
        await asyncio.sleep(1)
        await cl.crash(p3)
        await asyncio.sleep(cfg.T_dead + 5)                  # ring without p3 -> replacement r
        r = [p for p in cl.nodes[p1].ring.lookup(key)[0] if p not in (p1, p2)][0]
        assert key in cl.nodes[r].store.data
        for n in cl.running_nodes():                        # keep everything else quiet
            cl.nodes[n].cfg.anti_entropy = False
            cl.nodes[n].cfg.read_repair = False
        await cl.crash(p2)
        await asyncio.sleep(0.5)
        g = await cl.get(key, via=p1, sloppy=False, R=2)
        w = await cl.put(key, {"v": 1}, g["context"], via=p1, sloppy=False)
        assert w["status"] == "ok"
        history.append({"op": "put", "key": key, "status": "ok", "vc": w["context"], "zone": "A", "t0": 1, "t1": 1})
        await cl.restart(p2)
        await cl.wipe(p1)                                   # one acknowledging node loses its disk (P1 allows)
        await cl.restart(p1)
        await cl.wipe(p3)
        await cl.restart(p3)                                # ring back to (p1, p2, p3): r is a temporary copy now
        await asyncio.sleep(15)
        rep = check(history, cl.dumps(), cl.members(), time_to_heal=0.0, run_name=f"handoff-gc-{policy}")
        await cl.stop()
        return rep
    return run_sim(scenario)


def test_mutation_premature_handoff_gc(seed):
    """GC temporary replicas before confirmation: C1 fails after a wipe."""
    good = _premature_handoff_scenario(seed, "safe")
    bad = _premature_handoff_scenario(seed, "premature")
    print("safe:", good["C1_lost_writes"], "lost | premature:", bad["C1_lost_writes"], "lost")
    assert good["C1_lost_writes"] == 0
    assert bad["C1_lost_writes"] >= 1 and bad["result"] == "FAIL"


def _zone_scenario(seed, zone_aware):
    cfg = sim_config(zone_aware=zone_aware, T_dead=60)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        keys = [f"z{i}" for i in range(500)]
        history = []
        for i, k in enumerate(keys):
            r = await cl.put(k, {"i": i}, via=f"n{1 + i % 6}")
            history.append({"op": "put", "key": k, "status": "ok", "vc": r["context"], "zone": "A", "t0": 0, "t1": 0})
        await asyncio.sleep(5)
        rep = check(history, cl.dumps(), cl.members(), time_to_heal=0.0, run_name=f"zone_aware={zone_aware}")
        for n in ("n4", "n5", "n6"):                         # computer B loses power
            await cl.crash(n)
        await asyncio.sleep(4)
        lost = 0
        for k in keys:
            g = await cl.get(k, via="n1")
            if g["status"] != "ok":
                lost += 1
        await cl.stop()
        return rep, lost
    return run_sim(scenario)


def test_mutation_zone_awareness_off(seed):
    """Turn off zone-awareness: C5 fails, and records become unreadable when computer B is lost."""
    good, lost_good = _zone_scenario(seed, True)
    bad, lost_bad = _zone_scenario(seed, False)
    print(f"zone-aware: C5={good['C5_single_zone_keys']} unreadable after losing computer B={lost_good}/500 | "
          f"zone-unaware: C5={bad['C5_single_zone_keys']} unreadable={lost_bad}/500")
    assert good["C5_single_zone_keys"] == 0 and lost_good == 0
    assert bad["C5_single_zone_keys"] > 0 and lost_bad > 0
