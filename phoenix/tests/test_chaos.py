"""Spec 05 §2.5 TestChaosHeal.

``make test`` runs PHOENIX_CHAOS_RUNS (default 10) deterministic seeds;
``make chaos-suite`` runs 200 seeds in parallel and reports the pass rate
(python -m phoenix.sim.chaos --runs 200)."""
import os

from phoenix.checker import format_report
from phoenix.sim.chaos import suite


def test_chaos_heal():
    runs = int(os.environ.get("PHOENIX_CHAOS_RUNS", "10"))
    first = int(os.environ.get("PHOENIX_CHAOS_SEED", "1"))
    summary, reps = suite(runs, first, procs=min(8, os.cpu_count() or 2))
    for r in reps:
        print(format_report(r) if "error" not in r else r["error"])
    print(f"TestChaosHeal: {summary['passed']}/{summary['runs']} PASS; failed seeds: {summary['failed_seeds']}")
    assert summary["pass_rate"] >= 0.99 if runs >= 100 else summary["passed"] == runs
