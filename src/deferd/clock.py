"""Time. Everything in deferd asks a Clock for the time instead of calling datetime.now(), so
tests can swap in deferd.testing.FakeClock and move time forward by hand."""

import asyncio
import time
from datetime import UTC, datetime


class Clock:
    def now(self) -> datetime:
        """Wall-clock time in UTC. Used for due times, which must mean the same on every pod."""
        return datetime.now(UTC)

    def monotonic(self) -> float:
        """Seconds that never jump backwards. Used for measuring durations."""
        return time.monotonic()

    async def sleep_until(self, t: datetime) -> None:
        """Wait until t. Callers should check now() again afterwards."""
        await asyncio.sleep(max((t - self.now()).total_seconds(), 0.0))


async def sleep_or_wake(clock: Clock, until: datetime, wake: asyncio.Event) -> None:
    """Sleep until `until`, or until `wake` is set, whichever comes first."""
    sleeper = asyncio.ensure_future(clock.sleep_until(until))
    waker = asyncio.ensure_future(wake.wait())
    try:
        await asyncio.wait({sleeper, waker}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        sleeper.cancel()
        waker.cancel()
        await asyncio.gather(sleeper, waker, return_exceptions=True)
