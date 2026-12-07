"""Sparse Merkle trees over one ring range (F8).

* The tree covers the ring interval (start, end] with a fixed depth ``d``
  (2^d leaves).  A key with hash h falls into leaf
  ``((h - start - 1) mod 2^64) * 2^d // width``, so two nodes that build a tree
  for the same boundaries assign every key to the same leaf.
* A leaf hash is SHA-1 over the sorted ``(key, digest(versions))`` pairs of the
  keys in that hash bucket; an empty leaf/subtree has a fixed constant hash.
* Only non-empty nodes are materialised, so building costs O(keys * d) and an
  empty range costs O(1).
* Trees are rebuilt lazily: each node caches trees keyed by
  (start, end, depth) together with a "generation" signature of the index
  buckets the range covers; a write bumps the bucket generation (dirty flag),
  and the tree is rebuilt the next time it is needed.
"""
from __future__ import annotations

import hashlib

from .hashing import range_width

_EMPTY_CACHE: dict = {}


def _h(b: bytes) -> bytes:
    return hashlib.sha1(b).digest()


def empty_hashes(depth: int):
    if depth not in _EMPTY_CACHE:
        hs = [b""] * (depth + 1)
        hs[depth] = _h(b"leaf:")
        for lvl in range(depth - 1, -1, -1):
            hs[lvl] = _h(hs[lvl + 1] + hs[lvl + 1])
        _EMPTY_CACHE[depth] = hs
    return _EMPTY_CACHE[depth]


def leaf_index(h: int, start: int, end: int, depth: int) -> int:
    off = (h - start - 1) % (1 << 64)
    return (off << depth) // range_width(start, end)


class MerkleTree:
    def __init__(self, start: int, end: int, depth: int, items):
        """items: iterable of (hash, key, digest)."""
        self.start, self.end, self.depth = start, end, depth
        self.empty = empty_hashes(depth)
        buckets: dict = {}
        for h, key, dg in items:
            buckets.setdefault(leaf_index(h, start, end, depth), []).append((key, dg))
        self.leaf_items = {i: sorted(v) for i, v in buckets.items()}
        levels = [dict() for _ in range(depth + 1)]
        for i, kv in self.leaf_items.items():
            m = hashlib.sha1(b"leaf:")
            for k, dg in kv:
                m.update(k.encode())
                m.update(b"\x00")
                m.update(dg.encode())
                m.update(b"\x01")
            levels[depth][i] = m.digest()
        for lvl in range(depth - 1, -1, -1):
            child = levels[lvl + 1]
            ce = self.empty[lvl + 1]
            parents = levels[lvl]
            for ci in child:
                p = ci >> 1
                if p in parents:
                    continue
                left = child.get(2 * p, ce)
                right = child.get(2 * p + 1, ce)
                parents[p] = _h(left + right)
        self.levels = levels
        self.nkeys = sum(len(v) for v in self.leaf_items.values())

    def root(self) -> str:
        return self.levels[0].get(0, self.empty[0]).hex()

    def is_empty(self) -> bool:
        return self.nkeys == 0

    def hashes(self, level: int, indices) -> list:
        lv = self.levels[level]
        e = self.empty[level]
        return [lv.get(i, e).hex() for i in indices]

    def leaf_keys(self, idx: int) -> list:
        return self.leaf_items.get(idx, [])


def empty_root(depth: int) -> str:
    return empty_hashes(depth)[0].hex()
