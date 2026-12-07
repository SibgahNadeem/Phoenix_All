"""Local storage: records + vector clocks + hints + metadata (F11).

All state is held in memory for fast reads and is made durable through a
*disk* backend before a write is acknowledged:

* ``SqliteDisk``: SQLite in WAL mode with ``synchronous=FULL`` (fsync on
  every commit).  Commits are *group commits* executed by one writer thread,
  so the event loop never blocks on fsync and concurrent writes share one
  fsync.  This is the backend used by real nodes (Docker volume at /data).
* ``MemDisk``: an in-process "disk" owned by the simulation harness.  It
  survives a simulated crash (the Node object is discarded, the disk is kept)
  and can be wiped to simulate a lost volume.

The in-memory index groups keys into 2^12 hash buckets.  Each bucket has a
generation counter that is bumped on every change (the Merkle dirty flag).
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor

from . import vclock
from .hashing import h64, in_range, RING_MASK
from .merkle import MerkleTree

BUCKET_BITS = 12
NBUCKETS = 1 << BUCKET_BITS
_SHIFT = 64 - BUCKET_BITS


def bucket_of(h: int) -> int:
    return h >> _SHIFT


def _signed(h: int) -> int:
    return h - (1 << 63)


# ---------------------------------------------------------------- disks
class MemDisk:
    """Simulated persistent disk (survives node crashes, can be wiped)."""

    def __init__(self):
        self.wipe()
        self.commits = 0

    def wipe(self):
        self.records: dict = {}
        self.hints: dict = {}
        self.issued: dict = {}
        self.meta: dict = {}

    def load(self):
        return (dict(self.records), dict(self.hints), dict(self.issued), dict(self.meta))

    def apply_ops(self, ops):
        for op in ops:
            kind = op[0]
            if kind == "rec":
                self.records[op[1]] = (op[2], op[3], op[4])
            elif kind == "delrec":
                self.records.pop(op[1], None)
            elif kind == "hint":
                self.hints[op[1]] = (op[2], op[3], op[4], op[5])
            elif kind == "delhint":
                self.hints.pop(op[1], None)
            elif kind == "issued":
                self.issued[op[1]] = op[2]
            elif kind == "meta":
                self.meta[op[1]] = op[2]
        self.commits += 1

    async def commit(self, ops):
        self.apply_ops(ops)

    def close(self):
        pass


class SqliteDisk:
    """SQLite, WAL, synchronous=FULL, group commit on a writer thread."""

    def __init__(self, path: str, synchronous: str = "FULL", threaded: bool = True):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.path = path
        self.synchronous = synchronous
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute(f"PRAGMA synchronous={synchronous}")
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS records(key TEXT PRIMARY KEY, h INTEGER, data TEXT, tomb_ts REAL);
            CREATE TABLE IF NOT EXISTS hints(id INTEGER PRIMARY KEY, target TEXT, key TEXT, data TEXT, created REAL);
            CREATE TABLE IF NOT EXISTS issued(key TEXT PRIMARY KEY, data TEXT);
            CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
            """)
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite-writer")
        self._queue: list = []
        self._lock = threading.Lock()
        self._writer_task = None
        self._wake = None
        self.commits = 0
        self.threaded = threaded   # False inside the virtual-time simulator

    def load(self):
        recs = {k: (h + (1 << 63), d, t) for k, h, d, t in self.conn.execute("SELECT key,h,data,tomb_ts FROM records")}
        hints = {i: (tg, k, d, c) for i, tg, k, d, c in self.conn.execute("SELECT id,target,key,data,created FROM hints")}
        issued = {k: d for k, d in self.conn.execute("SELECT key,data FROM issued")}
        meta = {k: v for k, v in self.conn.execute("SELECT k,v FROM meta")}
        return recs, hints, issued, meta

    def _txn(self, ops):
        c = self.conn
        c.execute("BEGIN")
        try:
            for op in ops:
                kind = op[0]
                if kind == "rec":
                    c.execute("INSERT OR REPLACE INTO records(key,h,data,tomb_ts) VALUES(?,?,?,?)",
                              (op[1], _signed(op[2]), op[3], op[4]))
                elif kind == "delrec":
                    c.execute("DELETE FROM records WHERE key=?", (op[1],))
                elif kind == "hint":
                    c.execute("INSERT OR REPLACE INTO hints(id,target,key,data,created) VALUES(?,?,?,?,?)",
                              (op[1], op[2], op[3], op[4], op[5]))
                elif kind == "delhint":
                    c.execute("DELETE FROM hints WHERE id=?", (op[1],))
                elif kind == "issued":
                    c.execute("INSERT OR REPLACE INTO issued(key,data) VALUES(?,?)", (op[1], op[2]))
                elif kind == "meta":
                    c.execute("INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)", (op[1], op[2]))
            c.execute("COMMIT")  # fsync (synchronous=FULL) happens here
        except Exception:
            c.execute("ROLLBACK")
            raise
        self.commits += 1

    async def commit(self, ops):
        if not self.threaded:
            self._txn(ops)
            return
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._queue.append((ops, fut))
        if self._writer_task is None or self._writer_task.done():
            self._writer_task = loop.create_task(self._writer())
        await fut

    async def _writer(self):
        loop = asyncio.get_running_loop()
        while self._queue:
            batch, self._queue = self._queue, []
            ops = [op for o, _ in batch for op in o]
            try:
                await loop.run_in_executor(self._executor, self._txn, ops)
                for _, f in batch:
                    if not f.done():
                        f.set_result(True)
            except Exception as e:  # pragma: no cover
                for _, f in batch:
                    if not f.done():
                        f.set_exception(e)

    def close(self):
        try:
            self._executor.shutdown(wait=True)
            self.conn.close()
        except Exception:
            pass


# ---------------------------------------------------------------- store
class Store:
    def __init__(self, disk, lww: bool = False, crdt_merge: bool = True):
        self.disk = disk
        self.lww = lww
        self.crdt_merge = crdt_merge
        self.data: dict = {}        # key -> versions (list)
        self.meta_k: dict = {}      # key -> [h, digest, tomb_ts]
        self.buckets = [dict() for _ in range(NBUCKETS)]
        self.gen = [0] * NBUCKETS
        self.issued: dict = {}      # key -> {actor: n}
        self.hints: dict = {}       # id -> {"id","target","key","versions","created"}
        self.meta: dict = {}
        self._next_hint = 1
        self._tree_cache: dict = {}
        self.bytes_written = 0

    def load(self):
        recs, hints, issued, meta = self.disk.load()
        for key, (h, data, tomb_ts) in recs.items():
            vs = json.loads(data)
            self._index(key, h, vs, tomb_ts)
        for hid, (target, key, data, created) in hints.items():
            self.hints[int(hid)] = {"id": int(hid), "target": target, "key": key,
                                    "versions": json.loads(data), "created": created}
            self._next_hint = max(self._next_hint, int(hid) + 1)
        self.issued = {k: json.loads(v) for k, v in issued.items()}
        self.meta = dict(meta)

    # ---------------- index helpers
    def _index(self, key, h, vs, tomb_ts):
        b = bucket_of(h)
        self.data[key] = vs
        self.meta_k[key] = [h, vclock.digest(vs), tomb_ts]
        self.buckets[b][key] = h
        self.gen[b] += 1

    def _unindex(self, key):
        m = self.meta_k.pop(key, None)
        self.data.pop(key, None)
        if m:
            b = bucket_of(m[0])
            self.buckets[b].pop(key, None)
            self.gen[b] += 1

    # ---------------- reads
    def get(self, key):
        return self.data.get(key, [])

    def digest_of(self, key):
        m = self.meta_k.get(key)
        return m[1] if m else None

    def keys(self):
        return list(self.data.keys())

    def __len__(self):
        return len(self.data)

    def _covered_buckets(self, start, end):
        if start == end:
            return range(NBUCKETS)
        s1 = (start + 1) & RING_MASK
        b0, b1 = bucket_of(s1), bucket_of(end)
        if s1 <= end:
            return range(b0, b1 + 1)
        return list(range(b0, NBUCKETS)) + list(range(0, b1 + 1))

    def keys_in_range(self, start, end):
        out = []
        for b in self._covered_buckets(start, end):
            for k, h in self.buckets[b].items():
                if in_range(h, start, end):
                    out.append((h, k))
        return out

    def range_signature(self, start, end):
        return sum(self.gen[b] for b in self._covered_buckets(start, end))

    def tree(self, start, end, depth) -> MerkleTree:
        sig = self.range_signature(start, end)
        ck = (start, end, depth)
        hit = self._tree_cache.get(ck)
        if hit and hit[0] == sig:
            return hit[1]
        items = [(h, k, self.meta_k[k][1]) for h, k in self.keys_in_range(start, end)]
        t = MerkleTree(start, end, depth, items)
        if len(self._tree_cache) > 4096:
            self._tree_cache.clear()
        self._tree_cache[ck] = (sig, t)
        return t

    # ---------------- writes
    def merge_preview(self, key, incoming):
        return vclock.reconcile(self.get(key) + list(incoming), lww=self.lww, crdt_merge=self.crdt_merge)

    async def apply(self, key, incoming, issued=None, hint_for=None, now_wall=0.0):
        """Merge incoming versions into the key and make the result durable.

        Returns (changed, merged_versions).  ``issued`` = (actor, n) persists
        the coordinator's issued counter in the same commit; ``hint_for``
        additionally stores a durable hint for that node."""
        ops = []
        local = self.get(key)
        merged = vclock.reconcile(local + list(incoming), lww=self.lww, crdt_merge=self.crdt_merge)
        new_digest = vclock.digest(merged)
        old = self.meta_k.get(key)
        changed = old is None or old[1] != new_digest
        if changed:
            h = old[0] if old else h64(key)
            tomb_ts = None
            if merged and all(v.get("d") for v in merged):
                tomb_ts = old[2] if (old and old[2] is not None) else now_wall
            self._index(key, h, merged, tomb_ts)
            data = json.dumps(merged, separators=(",", ":"))
            self.bytes_written += len(data)
            ops.append(("rec", key, h, data, tomb_ts))
        if issued is not None:
            # the coordinator already reserved (actor, n) in memory; always
            # persist it together with the write
            actor, n = issued
            d = self.issued.setdefault(key, {})
            if d.get(actor, 0) < n:
                d[actor] = n
            ops.append(("issued", key, json.dumps(d)))
        if hint_for is not None:
            hid = self._next_hint
            self._next_hint += 1
            hint = {"id": hid, "target": hint_for, "key": key, "versions": list(incoming), "created": now_wall}
            self.hints[hid] = hint
            ops.append(("hint", hid, hint_for, key, json.dumps(hint["versions"]), now_wall))
        if ops:
            await self.disk.commit(ops)
        return changed, merged

    async def persist_issued(self, key, actor, n):
        d = self.issued.setdefault(key, {})
        if d.get(actor, 0) < n:
            d[actor] = n
        await self.disk.commit([("issued", key, json.dumps(d))])

    async def remove_key(self, key, expect_digest=None):
        """Delete a key locally (handoff GC / tombstone GC).  If
        ``expect_digest`` is given, only delete when the key still has that
        exact version set (it may have changed meanwhile)."""
        m = self.meta_k.get(key)
        if m is None:
            return False
        if expect_digest is not None and m[1] != expect_digest:
            return False
        self._unindex(key)
        await self.disk.commit([("delrec", key)])
        return True

    async def delete_hints(self, ids):
        ops = []
        for i in ids:
            if self.hints.pop(i, None) is not None:
                ops.append(("delhint", i))
        if ops:
            await self.disk.commit(ops)

    async def set_meta(self, **kv):
        ops = []
        for k, v in kv.items():
            self.meta[k] = str(v)
            ops.append(("meta", k, str(v)))
        await self.disk.commit(ops)

    def hints_by_target(self):
        out: dict = {}
        for h in self.hints.values():
            out.setdefault(h["target"], []).append(h)
        return out

    def hinted_keys(self):
        return {h["key"] for h in self.hints.values()}
