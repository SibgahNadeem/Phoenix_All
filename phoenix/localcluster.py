"""Run a real 6-node Phoenix cluster as local processes (single machine).

Used for local verification and the local-mode experiments when two
computers are not available.  Both "zones" run on 127.0.0.1 with different
ports (zone A: 7001-7003, zone B: 7004-7006).  A partition between the zones
is injected through each node's fault-injection hook (POST /admin/faults),
because iptables between two physical hosts cannot be used on one machine.
"""
from __future__ import annotations

import asyncio
import os
import shutil
import signal
import subprocess
import sys
import time

import aiohttp

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT = [("n1", "A", 7001), ("n2", "A", 7002), ("n3", "A", 7003),
           ("n4", "B", 7004), ("n5", "B", 7005), ("n6", "B", 7006)]


class LocalCluster:
    def __init__(self, workdir, env=None, nodes=None, base_port=7001, sync="FULL", python=sys.executable):
        self.workdir = workdir
        self.env = dict(env or {})
        self.nodes = nodes or [(n, z, base_port + i) for i, (n, z, _) in enumerate(DEFAULT)]
        self.procs: dict = {}
        self.sync = sync
        self.python = python
        self.events: list = []
        self.t0 = time.time()
        os.makedirs(workdir, exist_ok=True)

    def addr(self, n):
        return f"127.0.0.1:{dict((a, p) for a, _, p in self.nodes)[n]}"

    def zone(self, n):
        return dict((a, z) for a, z, _ in self.nodes)[n]

    def zone_nodes(self, z):
        return [n for n, zz, _ in self.nodes if zz == z]

    def all_addrs(self):
        return [self.addr(n) for n, _, _ in self.nodes]

    def log(self, action, detail=""):
        self.events.append((time.time(), action, detail))

    def seeds(self):
        firsts = {}
        for n, z, p in self.nodes:
            firsts.setdefault(z, f"127.0.0.1:{p}")
        return ",".join(firsts.values())

    def start_node(self, n):
        zone = self.zone(n)
        port = self.addr(n).split(":")[1]
        data = os.path.join(self.workdir, n)
        os.makedirs(data, exist_ok=True)
        env = dict(os.environ)
        env.update({k: str(v) for k, v in self.env.items()})
        env["PYTHONPATH"] = ROOT
        logf = open(os.path.join(self.workdir, f"{n}.log"), "ab")
        p = subprocess.Popen([self.python, "-m", "phoenix.main", f"--id={n}", f"--zone={zone}",
                              f"--listen=127.0.0.1:{port}", f"--advertise=127.0.0.1:{port}", f"--data={data}",
                              f"--seeds={self.seeds()}", f"--sync={self.sync}"],
                             stdout=logf, stderr=subprocess.STDOUT, env=env, cwd=ROOT)
        self.procs[n] = p
        self.log("start", n)

    def start(self):
        for n, _, _ in self.nodes:
            self.start_node(n)

    def kill(self, n):
        p = self.procs.get(n)
        if p and p.poll() is None:
            p.send_signal(signal.SIGKILL)
            p.wait()
        self.log("kill", n)

    def wipe(self, n):
        self.kill(n)
        shutil.rmtree(os.path.join(self.workdir, n), ignore_errors=True)
        self.log("wipe", n)

    def stop(self):
        for n in list(self.procs):
            p = self.procs[n]
            if p.poll() is None:
                p.send_signal(signal.SIGKILL)
                p.wait()

    async def wait_ready(self, session, timeout=30):
        t0 = time.time()
        while time.time() - t0 < timeout:
            ok = 0
            for a in self.all_addrs():
                try:
                    async with session.get(f"http://{a}/health", timeout=aiohttp.ClientTimeout(total=1)) as r:
                        h = await r.json()
                        if h["ready"] and len(h["membership_view"]) == len(self.nodes):
                            ok += 1
                except Exception:
                    pass
            if ok == len(self.nodes):
                return time.time() - t0
            await asyncio.sleep(0.3)
        raise RuntimeError("cluster did not become ready")

    async def faults(self, session, n, rules):
        async with session.post(f"http://{self.addr(n)}/admin/faults", json=rules,
                                timeout=aiohttp.ClientTimeout(total=3)) as r:
            return await r.json()

    async def partition_zones(self, session):
        for n, z, _ in self.nodes:
            other = [zz for _, zz, _ in self.nodes if zz != z][0]
            try:
                await self.faults(session, n, {"drop": [f"zone:{other}"]})
            except Exception:
                pass
        self.log("partition", "A|B")

    async def heal_partition(self, session):
        for n, _, _ in self.nodes:
            try:
                await self.faults(session, n, {})
            except Exception:
                pass
        self.log("heal-partition")

    async def health_all(self, session, recompute=False):
        out = {}
        for n, _, _ in self.nodes:
            p = self.procs.get(n)
            if not p or p.poll() is not None:
                continue
            try:
                if recompute:
                    async with session.post(f"http://{self.addr(n)}/admin/health", timeout=aiohttp.ClientTimeout(total=20)) as r:
                        await r.read()
                async with session.get(f"http://{self.addr(n)}/health", timeout=aiohttp.ClientTimeout(total=5)) as r:
                    out[n] = await r.json()
            except Exception:
                pass
        return out

    async def dump_all(self, session, nodes=None):
        out = {}
        for n in nodes or [x for x, _, _ in self.nodes]:
            try:
                async with session.get(f"http://{self.addr(n)}/debug/dump", timeout=aiohttp.ClientTimeout(total=60)) as r:
                    out[n] = (await r.json())["items"]
            except Exception:
                pass
        return out
