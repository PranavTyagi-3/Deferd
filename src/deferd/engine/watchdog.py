"""Watches for a blocked event loop.

It wakes every 100 ms and measures how late it woke. A handler that blocks (time.sleep, a sync
HTTP call, heavy CPU) delays every other job and the heartbeats too, so this logs a warning
naming the jobs that were running. Membership also asks it for `recent_lag()`: if this process
was frozen, the silence from other pods was probably our own fault.
"""

import logging
from collections import deque
from collections.abc import Callable
from datetime import timedelta
from uuid import UUID

from deferd.clock import Clock

log = logging.getLogger("deferd.execution")

WINDOW = 10.0  # seconds of lag samples kept for recent_lag()


class Watchdog:
    def __init__(
        self,
        clock: Clock,
        running: Callable[[], list[tuple[UUID, str]]] | None = None,
        interval: timedelta = timedelta(milliseconds=100),
        threshold: timedelta = timedelta(milliseconds=250),
        on_lag: Callable[[float], None] | None = None,
    ) -> None:
        self.clock = clock
        self.running = running
        self.interval = interval
        self.threshold = threshold
        self.on_lag = on_lag
        self.last = 0.0
        self.samples: deque[tuple[float, float]] = deque()  # (when, lag in seconds)

    async def run(self) -> None:
        interval = self.interval.total_seconds()
        while True:
            before = self.clock.monotonic()
            await self.clock.sleep_until(self.clock.now() + self.interval)
            after = self.clock.monotonic()
            lag = max(after - before - interval, 0.0)
            self.last = lag
            self.samples.append((after, lag))
            self._trim(after)
            if self.on_lag is not None:
                self.on_lag(lag)
            if lag > self.threshold.total_seconds():
                jobs = self.running() if self.running is not None else []
                names = ", ".join(f"{handler} ({job_id})" for job_id, handler in jobs) or "none"
                log.warning("event loop lagged %.0f ms; running jobs: %s", lag * 1000, names)

    def _trim(self, now: float) -> None:
        while self.samples and now - self.samples[0][0] > WINDOW:
            self.samples.popleft()

    def last_lag(self) -> timedelta:
        return timedelta(seconds=self.last)

    def recent_lag(self) -> timedelta:
        """The biggest lag seen in the last 10 seconds."""
        self._trim(self.clock.monotonic())
        return timedelta(seconds=max((lag for _, lag in self.samples), default=0.0))
