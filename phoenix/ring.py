"""Consistent-hashing ring with virtual nodes and zone-aware preference lists (F1, F2)."""
from __future__ import annotations

import bisect

from .hashing import h64, in_range


class Ring:
    """Immutable ring built from a membership view.

    ``nodes`` maps node id -> zone.  Every physical node owns ``vnodes`` tokens
    at ``h64(f"{node}#{i}")``.  A key with hash h belongs to the first token
    clockwise with token >= h.  The preference list is the first ``n`` distinct
    *physical* nodes on the clockwise walk, subject to the zone constraint that
    every zone present in the ring is represented (2+1 for N=3 and 2 zones).
    Nodes skipped because of the zone constraint, and all further distinct
    nodes on the walk, form the extended (fallback) list.
    """

    def __init__(self, nodes: dict, vnodes: int = 64, n: int = 3, zone_aware: bool = True):
        self.nodes = dict(sorted(nodes.items()))
        self.vnodes = vnodes
        self.n = n
        self.zone_aware = zone_aware
        toks = []
        for node in self.nodes:
            for i in range(vnodes):
                toks.append((h64(f"{node}#{i}"), node))
        toks.sort()
        self.tokens = [t for t, _ in toks]
        self.owners = [o for _, o in toks]
        self.zones = sorted(set(self.nodes.values()))
        self._seg_cache: dict = {}
        self._ranges = None

    # ------------------------------------------------------------ placement
    def _walk(self, idx: int):
        seen = set()
        out = []
        L = len(self.tokens)
        for j in range(L):
            o = self.owners[(idx + j) % L]
            if o not in seen:
                seen.add(o)
                out.append(o)
                if len(out) == len(self.nodes):
                    break
        return out

    def _segment_lists(self, idx: int):
        if idx in self._seg_cache:
            return self._seg_cache[idx]
        walk = self._walk(idx)
        pref, skipped = [], []
        zones = self.zones if self.zone_aware else []
        n = min(self.n, len(walk))
        for node in walk:
            if len(pref) >= n:
                break
            if zones and len(zones) > 1:
                z = self.nodes[node]
                chosen_z = {self.nodes[p] for p in pref} | {z}
                missing = [zz for zz in zones if zz not in chosen_z]
                remaining_after = n - len(pref) - 1
                if remaining_after < len(missing):
                    skipped.append(node)
                    continue
            pref.append(node)
        ext = [x for x in walk if x not in pref]
        res = (tuple(pref), tuple(ext))
        self._seg_cache[idx] = res
        return res

    def _index_for_hash(self, h: int) -> int:
        i = bisect.bisect_left(self.tokens, h)
        return 0 if i == len(self.tokens) else i

    def lookup_hash(self, h: int):
        """Return (preference list, extended fallback list) for a key hash."""
        if not self.tokens:
            return (), ()
        return self._segment_lists(self._index_for_hash(h))

    def lookup(self, key: str):
        return self.lookup_hash(h64(key))

    def preference_list(self, key: str):
        return list(self.lookup(key)[0])

    # ------------------------------------------------------------ ranges
    def ranges(self):
        """Ring ranges (start, end] with their preference lists.

        Consecutive token segments with an identical preference list are
        merged, so every node with the same membership view derives *identical*
        range boundaries (required for Merkle comparison).  Returns a list of
        (start, end, pref, ext)."""
        if self._ranges is not None:
            return self._ranges
        L = len(self.tokens)
        if L == 0:
            self._ranges = []
            return self._ranges
        segs = []
        for i in range(L):
            start = self.tokens[i - 1]  # wraps for i == 0
            end = self.tokens[i]
            pref, ext = self._segment_lists(i)
            segs.append([start, end, pref, ext])
        # merge neighbours with identical preference lists
        merged = []
        for s in segs:
            if merged and merged[-1][2] == s[2] and merged[-1][1] == s[0]:
                merged[-1][1] = s[1]
            else:
                merged.append(s)
        if len(merged) > 1 and merged[0][2] == merged[-1][2] and merged[-1][1] == merged[0][0]:
            merged[0][0] = merged[-1][0]
            merged.pop()
        self._ranges = [(s[0], s[1], s[2], s[3]) for s in merged]
        return self._ranges

    def ranges_for(self, node: str):
        return [r for r in self.ranges() if node in r[2]]

    def range_of_hash(self, h: int):
        for r in self.ranges():
            if in_range(h, r[0], r[1]):
                return r
        return None

    def placement_info(self, key: str) -> dict:
        h = h64(key)
        pref, ext = self.lookup_hash(h)
        return {"key": key, "hash": f"{h:016x}", "preference_list": list(pref),
                "zones": [self.nodes[p] for p in pref], "fallbacks": list(ext),
                "spans_all_zones": len({self.nodes[p] for p in pref}) == len(self.zones)}
