"""Runtime abstraction.

The node logic is written once with asyncio and runs on two runtimes:

* RealRuntime: the normal asyncio event loop, wall-clock time.
* SimRuntime : a *virtual-time* event loop (SimLoop).  There is no real I/O in
  the simulation, so whenever the loop would block it simply advances its
  virtual clock to the next timer.  Together with seeded random number
  generators this makes every simulated run deterministic and replayable, and a
  60 s chaos scenario runs in a few seconds of CPU time.
"""
from __future__ import annotations

import asyncio
import selectors
import time


class _FakeSelector(selectors.BaseSelector):
    """Selector that never blocks; it advances the loop's virtual clock instead."""

    def __init__(self, loop_ref):
        self._loop_ref = loop_ref
        self._map = {}

    def register(self, fileobj, events, data=None):
        key = selectors.SelectorKey(fileobj, fileobj if isinstance(fileobj, int) else fileobj.fileno(), events, data)
        self._map[fileobj] = key
        return key

    def unregister(self, fileobj):
        return self._map.pop(fileobj)

    def modify(self, fileobj, events, data=None):
        self._map.pop(fileobj, None)
        return self.register(fileobj, events, data)

    def select(self, timeout=None):
        loop = self._loop_ref()
        if timeout is None:
            # Nothing is scheduled at all: the simulation is idle.
            if loop is not None:
                loop._idle_without_timers = True
            return []
        if timeout > 0 and loop is not None:
            loop._vtime += timeout
        return []

    def close(self):
        self._map.clear()

    def get_map(self):
        return self._map


class SimLoop(asyncio.SelectorEventLoop):
    """asyncio event loop with a virtual clock (deterministic simulation)."""

    def __init__(self):
        import weakref
        self._vtime = 0.0
        self._idle_without_timers = False
        sel = _FakeSelector(None)
        super().__init__(selector=sel)
        sel._loop_ref = weakref.ref(self)
        self._clock_resolution = 1e-9

    def time(self):
        return self._vtime


class Runtime:
    """Interface used by the node code."""

    def now(self) -> float:  # monotonic seconds
        raise NotImplementedError

    def wall(self) -> float:  # wall-clock seconds (persisted timestamps)
        raise NotImplementedError

    async def sleep(self, s: float):
        await asyncio.sleep(s)


class RealRuntime(Runtime):
    def now(self):
        return time.monotonic()

    def wall(self):
        return time.time()


class SimRuntime(Runtime):
    """Virtual time; wall() is virtual time plus a fixed epoch."""

    EPOCH = 1_700_000_000.0

    def now(self):
        return asyncio.get_running_loop().time()

    def wall(self):
        return self.EPOCH + asyncio.get_running_loop().time()


def run_sim(coro_fn, *args, **kwargs):
    """Run an async function on a fresh SimLoop and return its result."""
    loop = SimLoop()
    try:
        asyncio.set_event_loop(loop)
        return loop.run_until_complete(coro_fn(*args, **kwargs))
    finally:
        try:
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
            for t in pending:
                t.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        finally:
            asyncio.set_event_loop(None)
            loop.close()
