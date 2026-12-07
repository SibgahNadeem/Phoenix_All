"""X7a (E2): CRDT auto-merge vs client-side sibling merge, through an A|B partition.

Workload on 10 carts + 1 counter: 6 clients (3 per zone, each using only its zone's coordinators),
10 s normal -> 20 s A|B partition -> heal -> 10 s normal -> converge -> read final state.
  cart ops:    70% add a unique item, 30% remove an item the client saw in its last read of that cart
  counter ops: +1
Approach "crdt":     server-side OR-Set / PN-Counter (POST crdt_update), no client merge code.
Approach "siblings": get -> client merge (cart: union of sibling items; counter: max of siblings) -> put.
Anomalies counted against the acknowledged history:
  lost_adds       acked add, never removed by an acked remove, missing at the end
  resurrected     acked remove (of an element added exactly once), element present at the end
  lost_increments acked increments minus final counter value
"""
import asyncio
import random

from common import parser, write_csv

from phoenix.runtime import run_sim
from phoenix.sim.cluster import SimCluster, sim_config
from phoenix.client import merge_cart
from phoenix import crdt


async def experiment(cl, approach, seed):
    rng = random.Random(seed)
    zones = {"A": ["n1", "n2", "n3"], "B": ["n4", "n5", "n6"]}
    clients = [(f"c{z}{i}", z) for z in "AB" for i in range(3)]
    added, removed, incs = {}, set(), 0
    seen = {}
    siblings_seen = []
    stop = False

    async def call(cid, z, method, payload):
        nodes = list(zones[z])
        rng.shuffle(nodes)
        for n in nodes:
            try:
                return await cl.client_call(cid, n, method, payload)
            except ConnectionError:
                continue
        raise ConnectionError("no coordinator")

    async def client(cid, z):
        nonlocal incs
        r = random.Random(f"{seed}-{cid}")
        seq = 0
        while not stop:
            await asyncio.sleep(r.expovariate(4.0))
            try:
                if r.random() < 0.15:          # counter
                    if approach == "crdt":
                        await call(cid, z, "crdt_update", {"key": "ctr", "type": "pncounter", "op": "add", "arg": 1})
                    else:
                        g = await call(cid, z, "client_get", {"key": "ctr"})
                        vals = [s["value"] or 0 for s in g.get("siblings", [])]
                        siblings_seen.append(len(vals))
                        await call(cid, z, "client_put", {"key": "ctr", "value": (max(vals) if vals else 0) + 1,
                                                         "context": g.get("context", {})})
                    incs += 1
                    continue
                cart = f"cart:{r.randrange(10)}"
                mine = [e for e in seen.get((cid, cart), []) if e not in removed]
                if r.random() < 0.3 and mine:
                    e = r.choice(mine)
                    if approach == "crdt":
                        await call(cid, z, "crdt_update", {"key": cart, "type": "orset", "op": "remove", "arg": e})
                    else:
                        g = await call(cid, z, "client_get", {"key": cart})
                        items = [i for i in merge_cart(g.get("siblings", []))["items"] if i != e]
                        await call(cid, z, "client_put", {"key": cart, "value": {"items": items},
                                                         "context": g.get("context", {})})
                    removed.add(e)
                else:
                    seq += 1
                    e = f"{cid}-{seq}"
                    if approach == "crdt":
                        res = await call(cid, z, "crdt_update", {"key": cart, "type": "orset", "op": "add", "arg": e})
                        seen[(cid, cart)] = res["value"]
                    else:
                        g = await call(cid, z, "client_get", {"key": cart})
                        siblings_seen.append(len(g.get("siblings", [])))
                        items = merge_cart(g.get("siblings", []))["items"] + [e]
                        await call(cid, z, "client_put", {"key": cart, "value": {"items": items},
                                                         "context": g.get("context", {})})
                        seen[(cid, cart)] = items
                    added[e] = cart
            except (ConnectionError, TimeoutError):
                pass   # unacknowledged ops are not counted

    tasks = [asyncio.get_running_loop().create_task(client(c, z)) for c, z in clients]
    await asyncio.sleep(10)
    cl.partition_zones({"A": [c for c, z in clients if z == "A"], "B": [c for c, z in clients if z == "B"]})
    await asyncio.sleep(20)
    cl.heal_partition()
    await asyncio.sleep(10)
    stop = True
    await asyncio.gather(*tasks)
    tconv = await cl.wait_converged(timeout=60)
    final = {}
    nsib_final = []
    for i in range(10):
        g = await cl.get(f"cart:{i}")
        sibs = g.get("siblings", [])
        nsib_final.append(len(sibs))
        if approach == "crdt":
            st = crdt.empty(crdt.ORSET)
            for s in sibs:
                st = crdt.join(crdt.ORSET, st, s["value"])
            final[f"cart:{i}"] = set(crdt.orset_value(st))
        else:
            final[f"cart:{i}"] = set(merge_cart(sibs)["items"])
    g = await cl.get("ctr")
    if approach == "crdt":
        st = crdt.empty(crdt.PNCOUNTER)
        for s in g.get("siblings", []):
            st = crdt.join(crdt.PNCOUNTER, st, s["value"])
        ctr = crdt.pn_value(st)
    else:
        ctr = max([s["value"] or 0 for s in g.get("siblings", [])] or [0])
    lost_adds = sum(1 for e, c in added.items() if e not in removed and e not in final[c])
    resurrected = sum(1 for e in removed if e in final[added[e]])
    return {"approach": approach, "acked_adds": len(added), "acked_removes": len(removed),
            "lost_adds": lost_adds, "resurrected_removes": resurrected,
            "acked_increments": incs, "final_counter": ctr, "lost_increments": incs - ctr,
            "max_siblings_seen_by_clients": (max(siblings_seen) if siblings_seen else 0) if approach == "siblings" else "n/a (server merges)",
            "final_siblings_max": max(nsib_final), "converge_s": tconv}


def main(a):
    rows = []
    for rep in range(a.reps):
        for approach in ("crdt", "siblings"):
            async def sc():
                cl = SimCluster(seed=a.seed + rep, cfg=sim_config(T_dead=60.0))
                await cl.start()
                r = await experiment(cl, approach, a.seed + rep)
                await cl.stop()
                return r
            r = run_sim(sc)
            r.update({"mode": "sim", "rep": rep})
            print(r, flush=True)
            rows.append(r)
    write_csv("x7a_crdt_sim.csv", rows)


if __name__ == "__main__":
    main(parser("X7a CRDT vs siblings").parse_args())
