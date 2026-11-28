"""pytest fixtures for testing code that uses deferd: fake_clock, rng, runs, scheduler.

Installed through the pytest11 entry point, so they're available automatically:

    async def test_reminder(scheduler, fake_clock, runs):
        @scheduler.handler()
        async def send_reminder(payload, ctx): ...

        await scheduler.schedule("send_reminder", {"order_id": 1}, delay=timedelta(minutes=30))
        await fake_clock.advance(minutes=30)
        assert runs.of("send_reminder") == [{"order_id": 1}]

`scheduler` is already running, with default_durability="memory", on fake_clock. Handlers can be
registered on it inside the test. Randomness (retry jitter) comes from `rng`, seeded from
--seed or else from the test's id, so a test does the same thing every run. The seed is printed
when a test fails.
"""

import random
import zlib
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import pytest

from deferd.engine.executor import AttemptResult
from deferd.jobs.job import Job
from deferd.scheduler import Scheduler
from deferd.testing.fake_clock import FakeClock

SEED_KEY = pytest.StashKey[int]()

try:  # pytest-asyncio's fixture works in strict mode too
    import pytest_asyncio

    async_fixture: Any = pytest_asyncio.fixture
except ImportError:  # pragma: no cover
    async_fixture = pytest.fixture


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--seed", type=int, default=None, help="replay a run with this seed")


@dataclass(frozen=True, slots=True)
class Run:
    """One handler attempt that actually ran."""

    job_id: UUID
    handler: str
    payload: dict
    attempt: int
    outcome: str
    error: str | None


class Runs:
    """Every attempt the scheduler ran, in order."""

    def __init__(self) -> None:
        self.all: list[Run] = []

    def record(self, job: Job, result: AttemptResult) -> None:
        self.all.append(
            Run(job.id, job.handler, job.payload, job.attempt, result.outcome, result.error)
        )

    def of(self, handler: str) -> list[dict]:
        """The payload of every attempt of `handler` (a retried job appears once per attempt)."""
        return [run.payload for run in self.all if run.handler == handler]

    def attempts(self, handler: str | None = None) -> list[Run]:
        return [run for run in self.all if handler is None or run.handler == handler]

    def job_ids(self, handler: str | None = None) -> list[UUID]:
        return [run.job_id for run in self.attempts(handler)]

    def __len__(self) -> int:
        return len(self.all)


@pytest.fixture
def fake_clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def rng(request: pytest.FixtureRequest) -> random.Random:
    """Seeded from --seed, else from the test id, so it's the same every run."""
    seed = request.config.getoption("--seed")
    if seed is None:
        seed = zlib.crc32(request.node.nodeid.encode())
    request.node.stash[SEED_KEY] = seed
    return random.Random(seed)


@pytest.fixture
def runs() -> Runs:
    return Runs()


@async_fixture
async def scheduler(fake_clock: FakeClock, runs: Runs, rng: random.Random):
    sched = Scheduler(
        app_name="test", default_durability="memory", clock=fake_clock, rng=rng, watchdog=False
    )
    sched.add_attempt_observer(runs.record)
    async with sched.run():
        await fake_clock.settle()
        yield sched


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call):
    report = yield
    seed = item.stash.get(SEED_KEY, None)
    if report.failed and seed is not None:
        report.sections.append(("deferd", f"seed: {seed} (rerun with --seed {seed})"))
    return report
