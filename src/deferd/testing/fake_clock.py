"""A Clock that moves only when a test tells it to.

- sleep_until(t) returns only when advance() moves time past t.
- advance() runs the event loop until everything the new time set off has finished, so tests
  never need `await asyncio.sleep(0)`.

Settling only sees work on the event loop; real I/O (sockets, threads) isn't simulated.
"""

import asyncio
import heapq
from datetime import UTC, datetime, timedelta

from deferd.clock import Clock

DEFAULT_START = datetime(2030, 1, 1, tzinfo=UTC)

# Upper bound on loop iterations per settle, so a busy loop can't hang a test forever.
MAX_SETTLE_ITERATIONS = 100_000
# The ready queue must stay empty this many iterations in a row to count as settled.
QUIET_ITERATIONS = 3


class FakeClock(Clock):
    def __init__(self, start: datetime = DEFAULT_START) -> None:
        if start.tzinfo is None:
            raise ValueError("FakeClock start must be timezone-aware")
        self._start = start
        self._now = start
        self._seq = 0
        self._sleepers: list[tuple[datetime, int, asyncio.Future[None]]] = []

    def now(self) -> datetime:
        return self._now

    def monotonic(self) -> float:
        return (self._now - self._start).total_seconds()

    async def sleep_until(self, t: datetime) -> None:
        if t <= self._now:
            await asyncio.sleep(0)
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._seq += 1
        heapq.heappush(self._sleepers, (t, self._seq, fut))
        await fut  # cancelled sleepers are skipped lazily when popped

    async def advance(
        self,
        delta: timedelta | None = None,
        *,
        days: float = 0,
        hours: float = 0,
        minutes: float = 0,
        seconds: float = 0,
    ) -> None:
        """Move time forward, waking sleepers in due order and settling the loop after each."""
        step = (delta or timedelta()) + timedelta(
            days=days, hours=hours, minutes=minutes, seconds=seconds
        )
        if step < timedelta():
            raise ValueError("FakeClock can't go backwards")
        target = self._now + step
        await self.settle()
        while self._sleepers and self._sleepers[0][0] <= target:
            t, _, fut = heapq.heappop(self._sleepers)
            if fut.done():
                continue
            self._now = max(self._now, t)
            fut.set_result(None)
            await self.settle()
        self._now = target
        await self.settle()

    async def advance_to(self, t: datetime) -> None:
        await self.advance(max(t - self._now, timedelta()))

    async def settle(self) -> None:
        """Run the event loop until no callbacks are ready."""
        loop = asyncio.get_running_loop()
        quiet = 0
        for _ in range(MAX_SETTLE_ITERATIONS):
            await asyncio.sleep(0)
            ready = getattr(loop, "_ready", None)  # CPython's ready queue; private but stable
            if ready is not None and len(ready) == 0:
                quiet += 1
                if quiet >= QUIET_ITERATIONS:
                    return
            else:
                quiet = 0
        raise RuntimeError("FakeClock.settle(): the event loop never went quiet")

    def next_wakeup(self) -> datetime | None:
        """The earliest time a sleeper is waiting for, or None. Lets a test jump from one event
        to the next instead of stepping in small increments."""
        while self._sleepers and self._sleepers[0][2].done():
            heapq.heappop(self._sleepers)
        return self._sleepers[0][0] if self._sleepers else None

    def pending_sleepers(self) -> int:
        return sum(1 for _, _, fut in self._sleepers if not fut.done())
