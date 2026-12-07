"""End-to-end test on REAL processes: 6 nodes (aiohttp + SQLite with
synchronous=FULL) on 127.0.0.1, two zones on different ports.  Covers the
M1/M2 demos: placement spans both zones, read from the other "computer",
kill + hints drain, volume wipe + rebuild."""
import asyncio
import shutil
import tempfile

import aiohttp
import pytest

from phoenix.client import Cart, PhoenixClient
from phoenix.localcluster import LocalCluster

pytestmark = pytest.mark.integration


def test_http_cluster_kill_and_heal():
    work = tempfile.mkdtemp(prefix="phx-it-")
    lc = LocalCluster(work, env={"PHOENIX_T_DEAD": "30", "PHOENIX_T_AE": "2", "PHOENIX_T_HEALTH": "1"}, base_port=17101)

    async def go():
        lc.start()
        async with aiohttp.ClientSession() as s:
            await lc.wait_ready(s)
            c = PhoenixClient(lc.all_addrs(), session=s)
            zoneA, zoneB = [lc.addr(n) for n in lc.zone_nodes("A")], [lc.addr(n) for n in lc.zone_nodes("B")]
            for i in range(300):
                r = await c.put(f"k{i}", {"i": i}, node=zoneA[i % 3])
                assert r["status"] == "ok"
            # placement spans both computers; read back from the other computer
            for i in range(0, 300, 7):
                info = await c.json(zoneB[0], f"/debug/placement?key=k{i}")
                assert set(info["zones"]) == {"A", "B"}
                g = await c.get(f"k{i}", node=zoneB[i % 3])
                assert g["siblings"][0]["value"] == {"i": i}
            # kill a zone-B node, keep writing: hints accumulate
            lc.kill("n5")
            await asyncio.sleep(4)
            for i in range(300, 400):
                assert (await c.put(f"k{i}", {"i": i}, node=zoneA[i % 3]))["status"] == "ok"
            h = await lc.health_all(s)
            pending = sum(sum(v["hints_pending"].values()) for v in h.values())
            assert pending > 0
            lc.start_node("n5")
            # hints drain and health meter returns to 100 %
            for _ in range(60):
                await asyncio.sleep(1)
                h = await lc.health_all(s, recompute=True)
                if len(h) == 6 and sum(sum(v["hints_pending"].values()) for v in h.values()) == 0 and \
                        sum(v.get("keys_under_replicated", 1) + v.get("keys_diverged", 1) for v in h.values()) == 0:
                    break
            assert sum(v["keys_fully_replicated"] for v in h.values()) == 400
            # shopping cart siblings + merge
            cart = Cart(c, "it", node=zoneA[0])
            await cart.add("apple")
            _, ctx, _ = await cart.read()
            await c.put("cart:it", {"items": ["apple", "x"]}, ctx, node=zoneA[1])
            await c.put("cart:it", {"items": ["apple", "y"]}, ctx, node=zoneB[1])
            items, n = await cart.resolve()
            assert n == 2 and items["items"] == ["apple", "x", "y"]
            # Phoenix: wipe a node's volume and restart it
            lc.wipe("n2")
            lc.start_node("n2")
            for _ in range(60):
                await asyncio.sleep(1)
                h = await lc.health_all(s, recompute=True)
                if len(h) == 6 and sum(v.get("keys_under_replicated", 1) + v.get("keys_diverged", 1) for v in h.values()) == 0:
                    break
            assert h["n2"]["keys_local"] > 0
            assert sum(v["keys_fully_replicated"] for v in h.values()) == 401
            m = await (await s.get(f"http://{zoneA[0]}/metrics")).text()
            for name in ("keys_fully_replicated", "keys_under_replicated", "keys_diverged", "hints_pending",
                         "repair_bytes_total", "membership_view"):
                assert name in m
    try:
        asyncio.run(go())
    finally:
        lc.stop()
        shutil.rmtree(work, ignore_errors=True)
