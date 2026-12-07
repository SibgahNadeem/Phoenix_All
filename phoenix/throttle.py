"""Extension E8: token-bucket rate limiting per repair mechanism."""
from __future__ import annotations

import asyncio


class TokenBucket:
    """Bytes-per-second token bucket.  ``rate <= 0`` means unlimited.

    ``take(n)`` waits until n tokens are available.  Requests larger than the
    burst are allowed to drive the bucket negative (so a single big batch is
    never stuck) and the caller then waits until the debt is repaid."""

    def __init__(self, rt, rate: float, burst: float | None = None):
        self.rt = rt
        self.rate = float(rate)
        self.burst = float(burst if burst is not None else max(rate * 0.25, 64 * 1024))
        self.tokens = self.burst
        self.last = None
        self.waited = 0.0
        self.taken = 0

    def _refill(self):
        now = self.rt.now()
        if self.last is None:
            self.last = now
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now

    def set_rate(self, rate: float):
        self._refill()
        self.rate = float(rate)
        self.burst = max(self.rate * 0.25, 64 * 1024)
        self.tokens = min(self.tokens, self.burst)

    async def take(self, n: int):
        self.taken += n
        if self.rate <= 0:
            return
        self._refill()
        self.tokens -= n
        if self.tokens < 0:
            wait = -self.tokens / self.rate
            self.waited += wait
            await asyncio.sleep(wait)
