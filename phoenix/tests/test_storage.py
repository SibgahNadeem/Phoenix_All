"""Persistence (F11): SQLite with synchronous=FULL, reload after restart, Merkle trees."""
import asyncio
import os
import random
import tempfile

from phoenix.merkle import MerkleTree
from phoenix.storage import SqliteDisk, Store


def test_sqlite_fsync_and_reload():
    d = tempfile.mkdtemp()
    p = os.path.join(d, "n.db")

    async def go():
        disk = SqliteDisk(p, synchronous="FULL")
        assert disk.conn.execute("PRAGMA synchronous").fetchone()[0] == 2      # 2 = FULL (fsync on commit)
        assert disk.conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        st = Store(disk)
        st.load()
        await asyncio.gather(*[st.apply(f"k{i}", [{"v": i, "c": {"a": 1}, "d": False}], issued=("a", 1)) for i in range(50)])
        await st.apply("k1", [{"v": "x", "c": {"b": 1}, "d": False}], hint_for="n9")
        commits = disk.commits
        disk.close()
        disk2 = SqliteDisk(p)
        st2 = Store(disk2)
        st2.load()
        disk2.close()
        return commits, st2
    commits, st2 = asyncio.run(go())
    assert len(st2) == 50 and len(st2.get("k1")) == 2 and len(st2.hints) == 1 and st2.issued["k3"] == {"a": 1}
    assert commits < 51        # concurrent writes were group-committed


def test_merkle_diff_proportional(seed):
    """Top-down comparison explores only differing subtrees: hashes compared ~ diffs x depth."""
    r = random.Random(seed)
    items = [(r.getrandbits(64), f"k{i}", f"d{i}") for i in range(20000)]
    depth = 10
    a = MerkleTree(0, 0, depth, items)
    changed = r.sample(range(len(items)), 5)
    items2 = list(items)
    for i in changed:
        h, k, _ = items2[i]
        items2[i] = (h, k, "CHANGED")
    b = MerkleTree(0, 0, depth, items2)
    assert a.root() != b.root()
    diff, compared = [0], 1
    for level in range(1, depth + 1):
        idx = [c for i in diff for c in (2 * i, 2 * i + 1)]
        compared += len(idx)
        diff = [i for i, x, y in zip(idx, a.hashes(level, idx), b.hashes(level, idx)) if x != y]
    keys = {k for i in diff for k, _ in b.leaf_keys(i)}
    print(f"5 differing keys of 20000: {compared} hashes compared, {len(keys)} keys exchanged")
    assert {items[i][1] for i in changed} <= keys
    assert compared <= 2 * 5 * depth + 1
    assert len(keys) < 200


def test_issued_counters_survive_restart(seed):
    """Regression (found by chaos seed 311): the coordinator's issued counters
    must be durable, otherwise a restarted coordinator re-issues a dot and a
    new write can be mistaken for an old (deleted) version."""
    from phoenix.runtime import run_sim
    from phoenix.sim.cluster import SimCluster

    async def scenario():
        cl = SimCluster(seed=seed)
        await cl.start()
        r1 = await cl.put("k", {"v": 1}, via="n3")
        await cl.crash("n3")
        await cl.restart("n3")
        await asyncio.sleep(2)
        r2 = await cl.put("k", {"v": 2}, {}, via="n3")    # blind write through the same coordinator
        await cl.stop()
        return r1["context"], r2["context"]
    c1, c2 = run_sim(scenario)
    assert c1 != c2
