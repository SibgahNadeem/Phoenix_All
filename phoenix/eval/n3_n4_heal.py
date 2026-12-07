"""N3 / N4 at full scale: 100k records of 1 KB (single machine, 6 real processes, default settings).

N3: n2 is down for 60 s while a light write workload continues, then returns -> time until the cluster
    health shows no under-replicated / diverged key (target <= 30 s).
N4: n2 is lost permanently -> time until every key is back at N replicas on the remaining 5 nodes
    (measured from the kill and from the moment n2 is declared DEAD at T_dead = 60 s; target <= 5 min).
"""
import asyncio
import random
import time

from common import parser, write_csv, local_cluster, cluster_health
from x5_rebuild import load

VICTIM = "n2"


async def writer(client, addrs, K, value, stop, counter):
    r = random.Random(5)
    while not stop.is_set():
        try:
            await client.put(f"rec:{r.randrange(K)}", value, {}, node=r.choice(addrs))
            counter[0] += 1
        except (ConnectionError, TimeoutError):
            pass
        await asyncio.sleep(0.02)


async def wait_health(client, addrs, timeout, need_up):
    t0 = time.time()
    while time.time() - t0 < timeout:
        h = await cluster_health(client, addrs)
        if h["under"] == 0 and h["diverged"] == 0 and h["up"] >= need_up and h["keys"] > 0:
            return time.time() - t0, h
        await asyncio.sleep(1.0)
    return None, await cluster_health(client, addrs)


async def run(a, which, rep):
    K = a.K
    async with local_cluster(env={"PHOENIX_T_DEAD": "60"}, base_port=a.base_port) as (lc, client):
        addrs = lc.all_addrs()
        others = [x for x in addrs if x != lc.addr(VICTIM)]
        value = {"pad": "x" * 1000}
        t = time.time()
        await load(client, addrs, K, value)
        t_load = time.time() - t
        await asyncio.sleep(15)     # let the first anti-entropy rounds settle
        stop, cnt = asyncio.Event(), [0]
        wt = asyncio.get_running_loop().create_task(writer(client, others, K, value, stop, cnt))
        lc.kill(VICTIM)
        t_kill = time.time()
        row = {"mode": "local", "rep": rep, "K": K, "load_s": round(t_load, 1)}
        if which == "n3":
            await asyncio.sleep(60)
            stop.set()
            await wt
            row["writes_during_outage"] = cnt[0]
            lc.start_node(VICTIM)
            tth, h = await wait_health(client, addrs, 600, 6)
            row.update({"test": "N3", "outage_s": 60, "time_to_heal_s": None if tth is None else round(tth, 1),
                        "target_s": 30, "pass": tth is not None and tth <= 30})
        else:
            t_dead = None
            while time.time() - t_kill < 180:
                try:
                    v = (await client.json(others[0], "/health"))["membership_view"][VICTIM]["state"]
                    if v == "DEAD":
                        t_dead = time.time() - t_kill
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.5)
            tr, h = await wait_health(client, others, 900, 5)
            stop.set()
            await wt
            row.update({"test": "N4", "t_dead_s": None if t_dead is None else round(t_dead, 1),
                        "restore_after_dead_s": None if tr is None else round(tr, 1),
                        "restore_after_kill_s": None if tr is None else round(t_dead + tr, 1),
                        "rereplication_MB": round(h["repair_bytes"].get("rereplication", 0) / 1e6, 1),
                        "target_s": 300, "pass": tr is not None and t_dead + tr <= 300})
        row["note"] = "single machine; 6 nodes share CPU/disk"
        print(row, flush=True)
        return row


async def main(a):
    rows = []
    for rep in range(a.reps):
        for which in ("n3", "n4"):
            rows.append(await run(a, which, rep))
            write_csv("n3_n4_local.csv", rows)


if __name__ == "__main__":
    ap = parser("N3/N4 at 100k records")
    ap.add_argument("--K", type=int, default=100000)
    a = ap.parse_args()
    asyncio.run(main(a))
