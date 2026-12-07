"""Regenerate every figure from the CSVs in results/eval/ (python eval/make_figures.py  |  make figures).
Missing CSVs are skipped.  Titles state how the data was produced: (simulated) or (single machine)."""
import csv
import os
import statistics
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IN = os.path.join(ROOT, "results", "eval")
OUT = os.path.join(ROOT, "results", "figures")
os.makedirs(OUT, exist_ok=True)
LABEL = {"sim": "simulated network", "local": "single machine, 6 real processes"}
EVC = {"kill": "red", "start": "green", "partition": "purple", "heal": "teal", "wipe": "black"}


def load(name):
    p = os.path.join(IN, name)
    if not os.path.exists(p):
        return None
    with open(p) as f:
        return list(csv.DictReader(f))


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def mci(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return float("nan"), 0
    if len(xs) < 2:
        return xs[0], 0
    t = {2: 12.71, 3: 4.30, 4: 3.18, 5: 2.78, 6: 2.57}.get(len(xs), 2.1)
    return statistics.mean(xs), t * statistics.stdev(xs) / len(xs) ** 0.5


def med(xs):
    """median with asymmetric (min, max) whiskers; robust to the rare multi-minute stalls seen in local runs"""
    xs = [x for x in xs if x is not None]
    if not xs:
        return float("nan"), (0, 0)
    m = statistics.median(xs)
    return m, (m - min(xs), max(xs) - m)


def save(fig, name):
    p = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(p, dpi=130)
    plt.close(fig)
    print("wrote", p)


def health(mode):
    rows, ev = load(f"health_timeseries_{mode}.csv"), load(f"health_events_{mode}.csv")
    if not rows:
        return
    fig, (ax, ax2) = plt.subplots(2, 1, figsize=(10, 6.5), sharex=True, gridspec_kw={"height_ratios": [2, 1]})
    reps = sorted({r["rep"] for r in rows})
    for rep in reps:
        rr = [r for r in rows if r["rep"] == rep]
        t = [fnum(r["t_s"]) for r in rr]
        ax.plot(t, [fnum(r["health_pct"]) for r in rr], lw=2 if rep == reps[0] else 0.8,
                alpha=1 if rep == reps[0] else 0.35, color="tab:blue", label="health meter (rep 0)" if rep == reps[0] else None)
        if rep == reps[0]:
            ax2.plot(t, [fnum(r["under"]) for r in rr], label="under-replicated keys")
            ax2.plot(t, [fnum(r["diverged"]) for r in rr], label="diverged keys")
            h = [fnum(r["hints"]) for r in rr]
            if any(x is not None for x in h):
                ax2.plot(t, h, label="pending hints", ls="--")
    for e in (ev or []):
        if e["rep"] != reps[0] or e["event"] == "end":
            continue
        for a in (ax, ax2):
            a.axvline(fnum(e["t_s"]), color=EVC.get(e["event"], "gray"), ls=":", lw=1.2)
        ax.text(fnum(e["t_s"]) + 0.5, 3, f"{e['event']} {e['target']}", rotation=90, fontsize=8, va="bottom")
    ax.set_ylabel("keys fully replicated (%)")
    ax.set_ylim(0, 105)
    ax.set_title(f"Health meter through kill -> partition -> wipe ({LABEL[mode]}; faint lines = other reps)")
    ax.legend(loc="lower right")
    ax2.set_xlabel("time (s)")
    ax2.set_ylabel("keys / hints")
    ax2.legend(loc="upper right", fontsize=8)
    save(fig, f"health_meter_{mode}.png")


def x1():
    d = load("x1_detection_sim.csv")
    if d:
        fig, ax = plt.subplots(figsize=(6.5, 4))
        g = defaultdict(lambda: defaultdict(list))
        for r in d:
            if r["T_gossip"] == "0.5":
                g[float(r["T_suspect"])][r["rep"]].append(fnum(r["t_suspect_s"]))
        xs = sorted(g)
        m = [mci([max(v) for v in g[x].values()]) for x in xs]
        ax.errorbar(xs, [a for a, _ in m], yerr=[b for _, b in m], marker="o", capsize=3, label="sim: SUSPECT at last observer")
        ax.plot(xs, xs, "k--", lw=0.8, label="y = T_suspect")
        loc = load("x1_detection_local.csv")
        if loc:
            per = defaultdict(list)
            for r in loc:
                per[r["rep"]].append(fnum(r["t_suspect_s"]))
            mm = mci([max(v) for v in per.values()])
            ax.errorbar([3.0], [mm[0]], yerr=[mm[1]], marker="s", color="tab:red", capsize=3,
                        label="single machine (real processes)")
        ax.set_xlabel("T_suspect (s)  [T_gossip = 0.5 s]")
        ax.set_ylabel("detection latency (s)")
        ax.set_title("X1 failure detection latency (mean, 95% CI over reps)")
        ax.legend(fontsize=8)
        save(fig, "x1_detection.png")
    f = load("x1_false_suspicion_sim.csv")
    if f:
        fig, ax = plt.subplots(figsize=(6.5, 4))
        for j in sorted({int(r["jitter_ms"]) for r in f}):
            g = defaultdict(list)
            for r in f:
                if int(r["jitter_ms"]) == j:
                    g[float(r["T_suspect"])].append(fnum(r["false_suspect_per_hour"]))
            xs = sorted(g)
            ax.plot(xs, [statistics.mean(g[x]) + 0.1 for x in xs], marker="o", label=f"jitter 0-{j} ms, 2% loss")
        ax.set_yscale("log")
        ax.set_xlabel("T_suspect (s)  [T_gossip = 0.5 s]")
        ax.set_ylabel("false SUSPECT transitions per hour (+0.1)")
        ax.set_title("X1 false suspicions (simulated, 600 s per rep)")
        ax.legend(fontsize=8)
        save(fig, "x1_false_suspicion.png")


def x2(mode):
    s = load(f"x2_reachability_{mode}_summary.csv")
    if not s:
        return
    scen = list(dict.fromkeys(r["scenario"] for r in s))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.2), sharey=True)
    for ax, kind in zip(axes, ("writes", "reads")):
        w = 0.2
        for i, (q, z) in enumerate([("sloppy", "A"), ("sloppy", "B"), ("strict", "A"), ("strict", "B")]):
            vals = []
            for sc in scen:
                xs = [fnum(r["success"]) for r in s if r["scenario"] == sc and r["quorum"] == q and r["zone"] == z
                      and r["kind"] == kind and r["phase"] == "fault"]
                vals.append(100 * mci(xs)[0] if xs else 0)
            ax.bar([k + (i - 1.5) * w for k in range(len(scen))], vals, w, label=f"{q}, zone {z} clients")
        ax.set_xticks(range(len(scen)))
        ax.set_xticklabels([x.replace("_", "\n") for x in scen], fontsize=8)
        ax.set_title(f"{kind} during the fault")
        ax.set_ylabel("success rate (%)")
    axes[0].legend(fontsize=7, loc="lower left", framealpha=0.9)
    fig.suptitle(f"X2 reachability under faults, N=3 R=2 W=2 ({LABEL[mode]})")
    save(fig, f"x2_reachability_{mode}.png")
    ts = load(f"x2_reachability_{mode}_timeseries.csv")
    if ts:
        fig, ax = plt.subplots(figsize=(8, 3.8))
        for q in ("sloppy", "strict"):
            for z in ("A", "B"):
                g = defaultdict(list)
                for r in ts:
                    if r["scenario"] == "partition_AB" and r["quorum"] == q and r["zone"] == z and r["kind"] == "writes" \
                            and r["success"] not in ("", None):
                        g[int(r["t_s"])].append(float(r["success"]))
                xs = sorted(g)
                ax.plot(xs, [100 * statistics.mean(g[x]) for x in xs], label=f"{q}, zone {z}")
        ax.axvspan(10, 30, color="purple", alpha=0.1, label="A|B partition")
        ax.set_xlabel("time (s)")
        ax.set_ylabel("write success (%)")
        ax.set_title(f"X2 writes through an A|B partition ({LABEL[mode]})")
        ax.legend(fontsize=8)
        save(fig, f"x2_partition_timeseries_{mode}.png")


def x3(mode):
    d = load(f"x3_transient_healing_{mode}.csv")
    if not d:
        return
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11, 4))
    outs = sorted({int(r["outage_s"]) for r in d})
    for h in ("True", "False"):
        m = [mci([fnum(r["time_to_heal_s"]) for r in d if r["hints"] == h and int(r["outage_s"]) == o]) for o in outs]
        ax.errorbar(outs, [a for a, _ in m], yerr=[b for _, b in m], marker="o", capsize=3,
                    label="hinted handoff ON" if h == "True" else "OFF (Merkle AE + read repair only)")
    ax.set_xscale("log")
    ax.set_xlabel("outage duration (s)")
    ax.set_ylabel("time-to-heal after restart (s)")
    ax.legend(fontsize=8)
    ax.set_title("time-to-heal")
    mechs = ["hints", "readrepair", "antientropy", "rereplication", "handoff"]
    labels, bottoms = [], None
    cols = [(o, h) for h in ("True", "False") for o in outs]
    import numpy as np
    bottoms = np.zeros(len(cols))
    for m in mechs:
        vals = np.array([mci([fnum(r[f"bytes_{m}"]) for r in d if r["hints"] == h and int(r["outage_s"]) == o])[0] / 1e3
                         for o, h in cols])
        ax2.bar(range(len(cols)), vals, bottom=bottoms, label=m)
        bottoms += vals
    ax2.set_xticks(range(len(cols)))
    ax2.set_xticklabels([f"{o}s\n{'hints' if h == 'True' else 'no hints'}" for o, h in cols], fontsize=8)
    ax2.set_ylabel("repair traffic after restart (kB)")
    ax2.legend(fontsize=7)
    ax2.set_title("repair bytes per mechanism")
    fig.suptitle(f"X3 healing after a transient failure ({LABEL[mode]})")
    save(fig, f"x3_healing_{mode}.png")


def x4():
    d = load("x4_antientropy_sim.csv")
    if not d:
        return
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11, 4))
    main = [r for r in d if not r.get("series")]
    for depth in sorted({int(r["depth"]) for r in main}):
        g = defaultdict(list)
        for r in main:
            if int(r["depth"]) == depth:
                g[int(r["divergent"])].append(fnum(r["merkle_bytes"]))
        xs = sorted(g)
        ax.plot(xs, [statistics.mean(g[x]) / 1e3 for x in xs], marker="o", label=f"Merkle, depth {depth}")
    g = defaultdict(list)
    for r in main:
        g[int(r["divergent"])].append(fnum(r["naive_bytes"]))
    xs = sorted(g)
    ax.plot(xs, [statistics.mean(g[x]) / 1e3 for x in xs], "k--", marker="x", label="naive full-range exchange")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("divergent keys (of K = %s)" % main[0]["K"])
    ax.set_ylabel("bytes exchanged (kB)")
    ax.legend(fontsize=8)
    ax.set_title("bytes vs differences")
    vk = [r for r in d if r.get("series") == "vs_K"]
    if vk:
        g, gn = defaultdict(list), defaultdict(list)
        for r in vk:
            g[int(r["K"])].append(fnum(r["merkle_bytes"]))
            gn[int(r["K"])].append(fnum(r["naive_bytes"]))
        xs = sorted(g)
        ax2.plot(xs, [statistics.mean(g[x]) / 1e3 for x in xs], marker="o", label="Merkle (depth 10)")
        ax2.plot(xs, [statistics.mean(gn[x]) / 1e3 for x in xs], "k--", marker="x", label="naive")
        ax2.set_xlabel("total keys K (100 divergent)")
        ax2.set_ylabel("bytes exchanged (kB)")
        ax2.legend(fontsize=8)
        ax2.set_title("bytes vs data size")
    fig.suptitle("X4 anti-entropy efficiency (simulated network, exact payload bytes)")
    save(fig, "x4_antientropy.png")


def x5():
    d = load("x5_rebuild_local.csv")
    if not d:
        return
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11, 4))
    Ks = sorted({int(r["K"]) for r in d})
    for rate in sorted({r["rate_Bps"] for r in d}, key=float):
        lab = "unthrottled" if float(rate) == 0 else f"throttle {float(rate) / 1e6:g} MB/s per mechanism"
        m = [med([fnum(r["t_keys_s"]) for r in d if r["rate_Bps"] == rate and int(r["K"]) == k]) for k in Ks]
        ax.errorbar(Ks, [a for a, _ in m], yerr=list(zip(*[b for _, b in m])), marker="o", capsize=3, label=lab)
        p = [med([fnum(r["fg_p99_rebuild_ms"]) for r in d if r["rate_Bps"] == rate and int(r["K"]) == k]) for k in Ks]
        ax2.errorbar(Ks, [a for a, _ in p], yerr=list(zip(*[b for _, b in p])), marker="o", capsize=3, label=f"during rebuild, {lab}")
    b = [med([fnum(r["fg_p99_baseline_ms"]) for r in d if int(r["K"]) == k]) for k in Ks]
    ax2.errorbar(Ks, [a for a, _ in b], yerr=list(zip(*[c for _, c in b])), marker="s", ls="--", color="gray", capsize=3, label="baseline (before wipe)")
    for a_ in (ax, ax2):
        a_.set_yscale("log")
        a_.set_xlabel("records in the cluster (1 KB each)")
    ax.set_ylabel("time to rebuild the wiped node (s, log)")
    ax.legend(fontsize=8)
    ax2.set_ylabel("foreground p99 latency (ms, log)")
    ax2.legend(fontsize=7)
    fig.suptitle("X5 rebuild of a wiped node (single machine, 6 real processes); median, whiskers = min..max")
    save(fig, "x5_rebuild.png")


def x6():
    d = load("x6_staleness_sim.csv")
    if d:
        fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11, 4))
        for (R, W) in sorted({(r["R"], r["W"]) for r in d}):
            g = defaultdict(list)
            for r in d:
                if (r["R"], r["W"]) == (R, W) and r["quorum"] == "strict" and r["p_stale"] not in ("", None):
                    g[float(r["t_ms"])].append(float(r["p_stale"]))
            xs = sorted(g)
            ax.plot([x + 0.5 for x in xs], [100 * statistics.mean(g[x]) for x in xs], marker="o", label=f"R={R} W={W}")
        ax.set_xscale("log")
        ax.set_xlabel("time since write ack (ms, +0.5)")
        ax.set_ylabel("stale reads (%)")
        ax.set_title("no faults (strict quorum, 1-21 ms one-way delay)")
        ax.legend(fontsize=8)
        rb = load("x6_staleness_recovery_sim.csv")
        if rb:
            for q in ("sloppy", "strict"):
                g = defaultdict(list)
                for r in rb:
                    if r["quorum"] == q and r["p_stale"] not in ("", None):
                        g[float(r["t_since_restart_s"])].append(float(r["p_stale"]))
                xs = sorted(g)
                ax2.plot(xs, [100 * statistics.mean(g[x]) for x in xs], marker="o",
                         label="sloppy quorum + hints" if q == "sloppy" else "strict quorum (no hints)")
            ax2.set_xlabel("time since the failed replica restarted (s)")
            ax2.set_ylabel("stale reads at R=1 via that replica (%)")
            ax2.set_title("after a failure (W=2 writes during the outage)")
            ax2.legend(fontsize=8)
        fig.suptitle("X6 probabilistic bounded staleness (simulated network)")
        save(fig, "x6_staleness.png")


def x7a():
    d = load("x7a_crdt_sim.csv")
    if not d:
        return
    fig, ax = plt.subplots(figsize=(7, 4))
    mets = ["lost_adds", "resurrected_removes", "lost_increments"]
    for i, ap in enumerate(("crdt", "siblings")):
        m = [mci([fnum(r[k]) for r in d if r["approach"] == ap]) for k in mets]
        ax.bar([j + (i - 0.5) * 0.35 for j in range(len(mets))], [a for a, _ in m], 0.35, yerr=[b for _, b in m], capsize=3,
               label="E2 CRDT (OR-Set / PN-Counter)" if ap == "crdt" else "siblings + client merge (union / max)")
    ax.set_xticks(range(len(mets)))
    ax.set_xticklabels(["lost adds", "removed items that came back", "lost increments"])
    ax.set_ylabel("anomalies per run (mean, 95% CI)")
    ax.set_title("X7a CRDT vs sibling merge through a 20 s A|B partition (simulated)")
    ax.legend(fontsize=8)
    save(fig, "x7a_crdt.png")


def x7b():
    d = load("x7b_throttle_local.csv")
    if not d:
        return
    fig, ax = plt.subplots(figsize=(7, 4.2))
    rates = sorted({float(r["rate_Bps"]) for r in d})
    xs, ys, ps = [], [], []
    for rate in rates:
        t = med([fnum(r["t_keys_s"]) for r in d if float(r["rate_Bps"]) == rate])
        p = med([fnum(r["fg_p99_rebuild_ms"]) for r in d if float(r["rate_Bps"]) == rate])
        xs.append(t[0])
        ys.append(p[0])
        ax.errorbar(t[0], p[0], xerr=[[t[1][0]], [t[1][1]]], yerr=[[p[1][0]], [p[1][1]]], marker="o", capsize=3)
        ax.annotate("unthrottled" if rate == 0 else f"{rate / 1e6:g} MB/s", (t[0], p[0]), textcoords="offset points",
                    xytext=(5, 5), fontsize=8)
    base = med([fnum(r["fg_p99_baseline_ms"]) for r in d])[0]
    ax.axhline(base, color="gray", ls="--", label=f"baseline p99 {base:.1f} ms")
    ax.set_xlabel("rebuild time of a wiped node, 20k records (s)")
    ax.set_ylabel("foreground p99 during rebuild (ms)")
    ax.set_title("X7b (E8) repair throttle trade-off (single machine); median, min..max")
    ax.legend(fontsize=8)
    save(fig, "x7b_throttle.png")


def n5():
    d = load("n5_throughput.csv")
    if not d:
        return
    fig, ax = plt.subplots(figsize=(6.5, 4))
    for sync in sorted({r["sqlite_sync"] for r in d}):
        cs = sorted({int(r["concurrency"]) for r in d if r["sqlite_sync"] == sync})
        m = [mci([fnum(r["ops_per_s"]) for r in d if r["sqlite_sync"] == sync and int(r["concurrency"]) == c]) for c in cs]
        ax.errorbar(cs, [a for a, _ in m], yerr=[b for _, b in m], marker="o", capsize=3, label=f"SQLite synchronous={sync}")
    ax.axhline(500, color="red", ls="--", label="N5 target 500 ops/s")
    ax.set_xlabel("concurrent client requests")
    ax.set_ylabel("throughput (ops/s), 80/20 read/write, 1 KB")
    ax.set_title("N5 throughput (single machine: nodes + load generator share 8 CPUs)")
    ax.legend(fontsize=8)
    save(fig, "n5_throughput.png")


if __name__ == "__main__":
    for m in ("local", "sim"):
        health(m)
        x2(m)
        x3(m)
    x1()
    x4()
    x5()
    x6()
    x7a()
    x7b()
    n5()
