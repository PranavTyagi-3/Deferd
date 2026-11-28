"""Watchdog lag detection. One test uses real time on purpose."""

import asyncio
import logging
import time
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from deferd.clock import Clock
from deferd.engine.executor import Executor
from deferd.engine.handlers import Handler
from deferd.engine.watchdog import Watchdog
from deferd.jobs.durability import Durability
from deferd.jobs.job import Job, JobContext
from deferd.jobs.retry import Backoff
from deferd.testing import FakeClock


async def test_blocking_handler_is_named_in_warning(caplog: pytest.LogCaptureFixture) -> None:
    clock = Clock()
    ex = Executor(clock)
    wd = Watchdog(
        clock,
        interval=timedelta(milliseconds=20),
        threshold=timedelta(milliseconds=100),
        running=ex.running,
    )
    release = asyncio.Event()

    async def blocker(payload: dict[str, Any], ctx: JobContext) -> None:
        time.sleep(0.3)  # noqa: ASYNC251  blocks the loop on purpose
        await release.wait()  # stay "running" until the watchdog has looked

    now = clock.now()
    job = Job(
        id=uuid4(),
        app_name="ns",
        handler="blocker",
        payload={},
        durability=Durability.MEMORY,
        original_due_at=now,
        due_at=now,
        expires_at=None,
        max_attempts=1,
        timeout=timedelta(seconds=5),
        created_at=now,
        updated_at=now,
    )
    spec = Handler(
        name="blocker",
        func=blocker,
        timeout=timedelta(seconds=5),
        max_attempts=1,
        retry=Backoff(),
        expires_after=None,
        durability=Durability.MEMORY,
    )

    caplog.set_level(logging.WARNING, logger="deferd.execution")
    wd_task = asyncio.create_task(wd.run())
    await clock.sleep_until(clock.now() + timedelta(milliseconds=50))  # let the watchdog tick
    sub = asyncio.create_task(ex.submit(job, spec))
    try:
        async with asyncio.timeout(0.9):
            while not any("blocker" in r.getMessage() for r in caplog.records):
                await clock.sleep_until(clock.now() + timedelta(milliseconds=10))
    finally:
        release.set()
        await sub
        wd_task.cancel()
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("blocker" in m and str(job.id) in m for m in warnings)
    assert wd.recent_lag() >= timedelta(seconds=0.2)
    assert wd.last_lag() >= timedelta()


async def test_no_lag_under_fake_clock() -> None:
    clock = FakeClock()
    lags: list[float] = []
    wd = Watchdog(clock, on_lag=lags.append)
    task = asyncio.create_task(wd.run())
    await clock.advance(seconds=1)
    assert len(lags) == 10
    assert all(lag < 1e-6 for lag in lags)
    assert wd.recent_lag() < timedelta(microseconds=1)
    task.cancel()
