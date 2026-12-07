"""Shared test helpers.

Every randomised test receives a ``seed`` fixture.  The seed is printed (and
appended to results/test_seeds.log); a failing test can be replayed with

    PHOENIX_SEED=<seed> python -m pytest tests/<file>::<test>

Simulation tests run on the deterministic virtual-time SimLoop, so the same
seed reproduces exactly the same run.
"""
import os
import random
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


@pytest.fixture
def seed(request):
    env = os.environ.get("PHOENIX_SEED")
    s = int(env) if env else random.randrange(1, 10**6)
    print(f"[seed] {request.node.nodeid} seed={s}  (replay: PHOENIX_SEED={s} pytest '{request.node.nodeid}')")
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    with open(os.path.join(ROOT, "results", "test_seeds.log"), "a") as f:
        f.write(f"{request.node.nodeid} seed={s}\n")
    return s


def pytest_configure(config):
    config.addinivalue_line("markers", "integration: starts real node processes (HTTP, SQLite)")
