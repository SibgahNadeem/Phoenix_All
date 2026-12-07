"""X5 Re-replication / Phoenix rebuild (+ X7b E8 throttle trade-off).

local mode (SINGLE MACHINE, real processes, SQLite fsync): load K records of 1 KB, start a light foreground
workload (closed loop, 8 workers, 80/20 read/overwrite), measure baseline p99, then wipe n2's disk and restart
it empty.  Measure the time until n2 again holds every key the ring assigns to it (t_keys) and until the
cluster health report shows no under-replicated/diverged keys (t_healthy), and the foreground p99 during
the rebuild.  Varied: K (X5) and the E8 repair rate limit (X7b: unlimited ... 0.5 MB/s).
"""
import asyncio
import random
import time

from common import parser, write_csv, local_cluster, cluster_health, pct

from phoenix.ring import Ring

MEMBERS = {"n1": "A", "n2": "A", "n3": "A", "n4": "B", "n5": "B", "n6": "B"}
VICTIM = "n2"


async def load(client, addrs, K, value):
    sem = asyncio.Semaphore(48)

    async def one(i):
        async with sem:
            for _ in range(3):
                try:
                    await client.put(f"rec:{i}", value, None, node=addrs[i % len(addrs)])
                    return
                except (ConnectionError, TimeoutError):
                    await asyncio.sleep(0.2)
    await asyncio.gather(*[one(i) for i in range(K)])


class Foreground:
    def __init__(self, client, addrs, K, value, workers=8):
        self.c, self.addrs, self.K, self.value, self.workers = client, addrs, K, value, workers
        self.lat = []        # (t, seconds, ok)
        self.stop = False

    async def run(self):
        async def w(i):
            r = random.Random(i)
            while not self.stop:
                k = f"rec:{r.randrange(self.K)}"
                node = r.choice(self.addrs)
                t = time.time()
                try:
                    if r.random() < 0.8:
                        res = await self.c.get(k, node=node)
                    else:
                        res = await self.c.put(k, self.value, {}, node=node)
                    ok = res.get("status") in ("ok", "not_found")
                except (ConnectionError, TimeoutError):
                    ok = False
                self.lat.append((t, time.time() - t, ok))
                await asyncio.sleep(0.01)
        await asyncio.gather(*[w(i) for i in range(self.workers)])

    def p99(self, t0, t1):
        xs = [d for t, d, ok in self.lat if t0 <= t < t1 and ok]
        return round(1000 * pct(xs, 99), 2) if xs else None, len(xs)


async def one_run(a, K, rate, rep):
    expected = sum(1 for i in range(K) if VICTIM in Ring(MEMBERS, 64, 3).lookup(f"rec:{i}")[0])
    r = str(int(rate))
    env = {"PHOENIX_T_AE": "2", "PHOENIX_T_DEAD": "60", "PHOENIX_THROTTLE": "1" if rate > 0 else "0",
           "PHOENIX_RATE_ANTIENTROPY": r, "PHOENIX_RATE_REREPLICATION": r, "PHOENIX_RATE_HINTS": r}
    async with local_cluster(env=env, base_port=a.base_port) as (lc, client):
        addrs = lc.all_addrs()
        value = {"pad": "x" * 1000}
        t0 = time.time()
        await load(client, addrs, K, value)
        t_load = time.time() - t0
        await asyncio.sleep(3)
        fg = Foreground(client, [x for x in addrs if x != lc.addr(VICTIM)], K, value)
        task = asyncio.get_running_loop().create_task(fg.run())
        await asyncio.sleep(8)
        t_wipe = time.time()
        lc.wipe(VICTIM)
        lc.start_node(VICTIM)
        t_keys = None
        while time.time() - t_wipe < 600:
            try:
                h = await client.json(lc.addr(VICTIM), "/health")
                if h.get("keys_local", 0) >= expected:
                    t_keys = time.time() - t_wipe
                    break
            except Exception:
                pass
            await asyncio.sleep(0.25)
        t_healthy = None
        while time.time() - t_wipe < 900:
            h = await cluster_health(client, addrs)
            if h["under"] == 0 and h["diverged"] == 0 and h["up"] == 6:
                t_healthy = time.time() - t_wipe
                break
            await asyncio.sleep(1.0)
        t_end = time.time()
        fg.stop = True
        await task
        hb = await cluster_health(client, addrs, recompute=False)
        base_p99, nb = fg.p99(t_wipe - 7, t_wipe)
        reb_p99, nr = fg.p99(t_wipe, t_wipe + (t_keys or (t_end - t_wipe)))
        mb = sum(hb["repair_bytes"].values()) / 1e6
        return {"mode": "local", "rep": rep, "K": K, "rate_Bps": rate, "expected_keys_on_victim": expected,
                "load_s": round(t_load, 1), "t_keys_s": None if t_keys is None else round(t_keys, 2),
                "t_healthy_s": None if t_healthy is None else round(t_healthy, 2),
                "fg_p99_baseline_ms": base_p99, "fg_p99_rebuild_ms": reb_p99, "fg_ops_rebuild": nr,
                "repair_MB_total": round(mb, 2),
                "note": "single machine: all nodes share CPU/disk; loopback 'network'"}


async def main(a):
    which = a.which
    rows = []
    if which in ("x5", "all"):
        sizes = [10000, 30000, 60000] if not a.quick else [3000]
        for rep in range(a.reps):
            for K in sizes:
                for rate in (0, 2_000_000):
                    r = await one_run(a, K, rate, rep)
                    print(r, flush=True)
                    rows.append(r)
                    write_csv("x5_rebuild_local.csv", rows)
    rows7 = []
    if which in ("x7b", "all"):
        for rep in range(a.reps):
            for rate in ([0, 8_000_000, 2_000_000, 1_000_000, 500_000] if not a.quick else [0, 500_000]):
                r = await one_run(a, 20000 if not a.quick else 3000, rate, rep)
                print(r, flush=True)
                rows7.append(r)
                write_csv("x7b_throttle_local.csv", rows7)


if __name__ == "__main__":
    ap = parser("X5 rebuild / X7b throttle")
    ap.add_argument("--which", choices=["x5", "x7b", "all"], default="all")
    a = ap.parse_args()
    if a.mode != "local":
        raise SystemExit("X5/X7b are measured with real processes: use --mode local (or deploy, see eval/README.md)")
    asyncio.run(main(a))
