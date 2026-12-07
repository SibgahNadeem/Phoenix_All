"""Healing checker (F13): verifies C1-C8 from the recorded history and a
direct dump of *every replica* (bypassing quorums).

History entries are dicts::

    {"op": "get"|"put"|"del", "key", "client", "zone", "item", "ctx", "status": "ok"|"fail"|"timeout",
     "vc": clock-of-the-new-version (acked writes), "t0", "t1"}

``dumps`` maps node id -> {key: [versions]} for the nodes that are part of the
final cluster.  ``members`` maps node id -> zone for the final ring view.
"""
from __future__ import annotations

from collections import defaultdict

from . import vclock
from .ring import Ring


def _fmt_bytes(n):
    return f"{n / 1e6:.1f}MB" if n >= 1e5 else f"{n / 1e3:.1f}kB"


def availability(history, t_stop=None):
    acc = defaultdict(lambda: [0, 0])
    for h in history:
        if t_stop is not None and h["t0"] > t_stop:
            continue
        kind = "reads" if h["op"] == "get" else "writes"
        a = acc[(h.get("zone", "?"), kind)]
        a[1] += 1
        if h["status"] == "ok":
            a[0] += 1
    return {f"{z}:{k}": (v[0] / v[1] if v[1] else None, v[1]) for (z, k), v in sorted(acc.items())}


def converged_state(dumps: dict, members: dict, N: int, V: int = 64, zone_aware: bool = True):
    """Compute C3/C4/C5 statistics.  Returns dict with lists of offending keys."""
    ring = Ring(members, V, N, zone_aware)
    holders = defaultdict(dict)
    for node, items in dumps.items():
        for k, vs in items.items():
            holders[k][node] = vs
    diverged, under, orphans, single_zone = [], [], 0, []
    zones_alive = set(members.values())
    for k, hs in holders.items():
        pref = ring.lookup(k)[0]
        have = [p for p in pref if p in hs]
        if len(have) < min(N, len(members)):
            under.append(k)
        ds = {vclock.digest(hs[p]) for p in have}
        if len(ds) > 1:
            diverged.append(k)
        orphans += sum(1 for n in hs if n not in pref)
        if len(zones_alive) > 1 and len({members[p] for p in have}) < 2:
            single_zone.append(k)
    return {"keys": len(holders), "diverged": diverged, "under": under, "orphans": orphans,
            "single_zone": single_zone, "ring": ring, "holders": holders}


def check(history, dumps, members, N=3, V=64, time_to_heal=None, heal_bound=60.0, repair_bytes=None,
          run_name="run", t_stop=None, zone_aware=True):
    st = converged_state(dumps, members, N, V, zone_aware)
    ring, holders = st["ring"], st["holders"]
    # final version set per key = union of what the preference-list replicas hold
    final = {}
    for k, hs in holders.items():
        pref = ring.lookup(k)[0]
        vs = []
        for p in pref:
            vs.extend(hs.get(p, []))
        if not vs:
            for p in hs:
                vs.extend(hs[p])
        final[k] = vclock.reconcile(vs, crdt_merge=False) if vs else []
        # reconcile without crdt merge keeps clocks intact for checking

    del_attempts = defaultdict(list)
    put_attempts = defaultdict(list)
    for h in history:
        if h["op"] == "del":
            del_attempts[h["key"]].append(h)
        elif h["op"] == "put":
            put_attempts[h["key"]].append(h)
    excused = 0

    lost, silent, lost_examples = 0, 0, []
    acked_puts = acked_dels = 0
    for h in history:
        if h["op"] not in ("put", "del") or h["status"] != "ok":
            continue
        if h["op"] == "put":
            acked_puts += 1
        else:
            acked_dels += 1
        k, vc = h["key"], h["vc"]
        fv = final.get(k, [])
        if any(vclock.descends(v["c"], vc) for v in fv):
            continue
        if h["op"] == "put":
            # superseded by a delete whose context included it and whose
            # tombstone has since been garbage-collected
            if any(vclock.descends(d.get("ctx") or {}, vc) for d in del_attempts[k]):
                excused += 1
                continue
        else:
            if not fv or any(p["t0"] > h["t1"] for p in put_attempts[k]):
                excused += 1
                continue
        lost += 1
        if any(vclock.compare(v["c"], vc) == "concurrent" for v in fv):
            silent += 1
        if len(lost_examples) < 5:
            lost_examples.append({"key": k, "op": h["op"], "vc": vc, "final": [v["c"] for v in fv]})

    resurrected, res_examples = 0, []
    acked_del_by_key = defaultdict(list)
    for h in history:
        if h["op"] == "del" and h["status"] == "ok":
            acked_del_by_key[h["key"]].append(h["vc"])
    for k, dvcs in acked_del_by_key.items():
        for v in vclock.live(final.get(k, [])):
            if any(vclock.descends(d, v["c"]) for d in dvcs):
                resurrected += 1
                if len(res_examples) < 5:
                    res_examples.append({"key": k, "version": v["c"]})
                break

    avail = availability(history, t_stop)
    ops = len(history)
    ok_heal = time_to_heal is not None and time_to_heal <= heal_bound
    result = (lost == 0 and silent == 0 and not st["diverged"] and not st["under"] and st["orphans"] == 0
              and not st["single_zone"] and resurrected == 0 and ok_heal)
    rep = {
        "run": run_name, "ops": ops, "acked_puts": acked_puts, "deletes": acked_dels,
        "availability": avail, "time_to_heal": time_to_heal, "heal_bound": heal_bound,
        "repair_bytes": repair_bytes or {},
        "C1_lost_writes": lost, "C2_silent_drops": silent, "C3_diverged_keys": len(st["diverged"]),
        "C4_underreplicated": len(st["under"]), "C4_orphan_copies": st["orphans"],
        "C5_single_zone_keys": len(st["single_zone"]), "C6_resurrected": resurrected,
        "C8_ok": ok_heal, "result": "PASS" if result else "FAIL",
        "lost_examples": lost_examples, "resurrected_examples": res_examples,
        "diverged_examples": st["diverged"][:5], "under_examples": st["under"][:5],
        "keys": st["keys"], "excused_by_tombstone_gc": excused,
    }
    return rep


def format_report(rep) -> str:
    av = rep["availability"]

    def pct(z, k):
        v = av.get(f"{z}:{k}")
        return "n/a" if not v or v[0] is None else f"{100 * v[0]:.2f}%"

    zones = sorted({k.split(":")[0] for k in av})
    avs = " | ".join(f"zone{z} reads {pct(z, 'reads')} writes {pct(z, 'writes')}" for z in zones)
    rb = rep.get("repair_bytes", {})
    rbs = (f"hints={_fmt_bytes(rb.get('hints', 0))} readrepair={_fmt_bytes(rb.get('readrepair', 0))} "
           f"merkle={_fmt_bytes(rb.get('antientropy', 0))} rereplication={_fmt_bytes(rb.get('rereplication', 0))} "
           f"handoff={_fmt_bytes(rb.get('handoff', 0))}")
    tth = rep["time_to_heal"]
    lines = [
        f"run={rep['run']}  ops={rep['ops']}  acked_puts={rep['acked_puts']}  deletes={rep['deletes']}",
        f"availability: {avs}",
        f"time_to_heal={'TIMEOUT' if tth is None else f'{tth:.1f}s'}  repair_bytes: {rbs}",
        f"C1 lost_writes={rep['C1_lost_writes']}  C2 silent_drops={rep['C2_silent_drops']}  "
        f"C3 diverged_keys={rep['C3_diverged_keys']}  C4 underreplicated={rep['C4_underreplicated']} "
        f"orphan_copies={rep['C4_orphan_copies']}",
        f"C5 single_zone_keys={rep['C5_single_zone_keys']}  C6 resurrected={rep['C6_resurrected']}  "
        f"C8 time_to_heal<={rep['heal_bound']:.0f}s: {'yes' if rep['C8_ok'] else 'NO'}",
        f"RESULT: {rep['result']}",
    ]
    return "\n".join(lines)
