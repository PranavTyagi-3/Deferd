"""Node tests: the full single-node scheduler through ``Scheduler``, on a FakeClock."""

import random
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

import pytest

from deferd import Scheduler
from deferd.metrics import Metrics
from deferd.testing import FakeClock
from deferd.testing.pytest_plugin import Runs

type MakeScheduler = Callable[..., Scheduler]
type Running = Callable[[Scheduler], AbstractAsyncContextManager[Scheduler]]


@pytest.fixture
def metrics() -> Metrics:
    return Metrics()


@pytest.fixture
def make_scheduler(
    fake_clock: FakeClock, rng: random.Random, runs: Runs, metrics: Metrics
) -> MakeScheduler:
    """A Scheduler on the fake clock, MEMORY by default, recording runs and metrics."""

    def make(**kwargs: Any) -> Scheduler:
        kwargs.setdefault("app_name", "test")
        kwargs.setdefault("default_durability", "memory")
        kwargs.setdefault("watchdog", False)
        sched = Scheduler(clock=fake_clock, rng=rng, metrics=metrics, **kwargs)
        sched.add_attempt_observer(runs.record)
        return sched

    return make


@pytest.fixture
def running(fake_clock: FakeClock) -> Running:
    @asynccontextmanager
    async def run(sched: Scheduler) -> AsyncGenerator[Scheduler]:
        async with sched.run():
            await fake_clock.settle()
            yield sched

    return run
