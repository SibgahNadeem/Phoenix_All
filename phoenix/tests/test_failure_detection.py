"""Spec 05 §2.3 Failure detection (simulated network, virtual time)."""
import asyncio

from phoenix.membership import ALIVE, DEAD, SUSPECT
from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config


def test_detect_crash(seed):
    """TestDetectCrash: SUSPECT within T_suspect+eps and DEAD within T_dead+eps on every node."""
    cfg = sim_config(T_suspect=3.0, T_dead=10.0)
    eps = 2 * cfg.T_gossip + 0.5

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        await cl.crash("n4")
        t0 = cl.now
        seen_s, seen_d = {}, {}
        while cl.now - t0 < cfg.T_dead + 5:
            for n in cl.running_nodes():
                st = cl.nodes[n].membership.state("n4")
                if st in (SUSPECT, DEAD) and n not in seen_s:
                    seen_s[n] = cl.now - t0
                if st == DEAD and n not in seen_d:
                    seen_d[n] = cl.now - t0
            await asyncio.sleep(0.05)
        await cl.stop()
        return seen_s, seen_d
    s, d = run_sim(scenario)
    print("suspect after", s, "dead after", d)
    assert set(s) == set(d) == {"n1", "n2", "n3", "n5", "n6"}
    assert max(s.values()) <= cfg.T_suspect + eps
    assert max(d.values()) <= cfg.T_dead + eps
    assert min(s.values()) >= cfg.T_suspect - eps


def test_no_false_dead_under_jitter(seed):
    """TestNoFalseDeadUnderJitter: 200 ms jitter and 5% loss for 120 s cause no DEAD."""
    cfg = sim_config(T_suspect=3.0, T_dead=10.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        cl.net.set_conditions(latency=0.001, jitter=0.2, loss=0.05)
        n0 = {n: len(cl.nodes[n].membership.events) for n in cl.nodes}
        await asyncio.sleep(120)
        evs = [e for n in cl.nodes for e in cl.nodes[n].membership.events[n0[n]:]]
        await cl.stop()
        return evs
    evs = run_sim(scenario)
    dead = [e for e in evs if e[3] == DEAD]
    suspect = [e for e in evs if e[3] == SUSPECT]
    print(f"false SUSPECT transitions: {len(suspect)}, false DEAD: {len(dead)}")
    assert not dead


def test_rejoin_incarnation(seed):
    """TestRejoinIncarnation: a returning node is ALIVE everywhere despite old DEAD rumors."""
    cfg = sim_config(T_dead=6.0)

    async def scenario():
        cl = SimCluster(seed=seed, cfg=cfg)
        await cl.start()
        old_inc = cl.nodes["n2"].incarnation
        old_entry = dict(cl.nodes["n1"].membership.table["n2"])
        await cl.crash("n2")
        await asyncio.sleep(cfg.T_dead + 3)
        assert all(cl.nodes[n].membership.state("n2") == DEAD for n in cl.running_nodes())
        await cl.restart("n2")
        await asyncio.sleep(3)
        new_inc = cl.nodes["n2"].incarnation
        states = {n: cl.nodes[n].membership.state("n2") for n in cl.running_nodes() if n != "n2"}
        # inject a stale rumor (old incarnation with a *higher* heartbeat) everywhere
        stale = {"n2": {"hb": old_entry["hb"] + 10_000, "inc": old_inc, "zone": "A", "addr": "n2"}}
        for n in cl.running_nodes():
            if n != "n2":
                cl.nodes[n].membership.merge(stale)
        await asyncio.sleep(2 * cfg.T_suspect)
        states2 = {n: cl.nodes[n].membership.state("n2") for n in cl.running_nodes() if n != "n2"}
        incs = {n: cl.nodes[n].membership.table["n2"]["inc"] for n in cl.running_nodes() if n != "n2"}
        await cl.stop()
        return old_inc, new_inc, states, states2, incs
    old_inc, new_inc, states, states2, incs = run_sim(scenario)
    assert new_inc > old_inc
    assert set(states.values()) == {ALIVE}
    assert set(states2.values()) == {ALIVE}
    assert set(incs.values()) == {new_inc}
