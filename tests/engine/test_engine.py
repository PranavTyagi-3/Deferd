"""Engine details: the copies interface, the commit point, metrics."""

import logging
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from deferd import memory
from deferd import metrics as m
from deferd.config import Settings
from deferd.engine.engine import Engine
from deferd.engine.executor import Executor
from deferd.engine.handlers import Handler, HandlerFunc, Handlers
from deferd.errors import ConfigurationError, DurabilityNotSatisfied, PermanentError
from deferd.jobs.durability import Durability
from deferd.jobs.job import FINAL_STATES, Job, JobContext, JobState
from deferd.jobs.retry import Backoff
from deferd.metrics import Metrics
from deferd.scheduler import Scheduler
from deferd.testing import FakeClock

Payload = dict[str, Any]


@dataclass
class Recorder:
    """Stands in for replication as the engine's `copies`: records every call."""

    new: list[Job] = field(default_factory=list)
    changes: list[tuple[JobState, int, int]] = field(
        default_factory=list
    )  # state, attempt, version
    refuse: bool = False
    jobs: list[Job] = field(default_factory=list)  # a copy of the job at every change

    async def on_new(self, job: Job) -> None:
        if self.refuse:
            raise DurabilityNotSatisfied("no backup")
        self.new.append(job)

    def on_change(self, job: Job) -> None:
        self.changes.append((job.state, job.attempt, job.version))
        self.jobs.append(job.copy())


@dataclass
class Rig:
    clock: FakeClock
    engine: Engine
    handlers: Handlers
    copies: Recorder
    metrics: Metrics

    def register(self, name: str, func: HandlerFunc, **options: Any) -> None:
        settings: dict[str, Any] = {
            "timeout": timedelta(seconds=30),
            "max_attempts": 3,
            "retry": Backoff(jitter=0),
            "expires_after": None,
            "durability": Durability.MEMORY,
        }
        settings.update(options)
        self.handlers.add(Handler(name=name, func=func, **settings))


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    clock = FakeClock()
    handlers = Handlers()
    copies = Recorder()
    metrics = Metrics()
    engine = Engine(
        clock,
        random.Random(1),
        handlers,
        Executor(clock, max_concurrency=4),
        Settings(app_name="ns", max_concurrency=4),
        "m1",
        uuid4(),
        metrics,
    )
    engine.copies = copies
    engine.start()
    await clock.settle()
    yield Rig(clock, engine, handlers, copies, metrics)
    await engine.shutdown(clock.now())


async def test_job_fields_are_built_from_the_handler_spec(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h, expires_after=timedelta(hours=1), max_attempts=7)
    job_id = await rig.engine.schedule("h", {"a": 1}, delay=timedelta(minutes=10))
    job = rig.engine.get(job_id)
    assert job is not None
    due = rig.clock.now() + timedelta(minutes=10)
    assert (job.app_name, job.handler, job.payload) == ("ns", "h", {"a": 1})
    assert job.original_due_at == job.due_at == due
    assert job.expires_at == due + timedelta(hours=1)
    assert (job.max_attempts, job.timeout, job.attempt, job.version) == (
        7,
        timedelta(seconds=30),
        1,
        0,
    )
    assert job.owner_member == "m1"
    assert job.state is JobState.PENDING
    assert job.id.version == 7  # UUID v7 from the clock
    assert rig.copies.new == [job]


async def test_refused_commit_drops_the_job_and_reraises(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h)
    rig.copies.refuse = True
    with pytest.raises(DurabilityNotSatisfied):
        await rig.engine.schedule("h", {})
    assert list(rig.engine.owned()) == []
    await rig.clock.advance(minutes=1)
    assert rig.copies.changes == []


async def test_listener_sees_one_combined_change_per_transition(rig: Rig) -> None:
    async def flaky(payload: Payload, ctx: JobContext) -> None:
        if ctx.attempt == 1:
            raise RuntimeError("x")

    rig.register("flaky", flaky)
    await rig.engine.schedule("flaky", {})
    await rig.clock.advance(seconds=10)
    # running (v1); failed+pending as one change (v3, attempt 2); running (v4); succeeded (v5)
    assert rig.copies.changes == [
        (JobState.RUNNING, 1, 1),
        (JobState.PENDING, 2, 3),
        (JobState.RUNNING, 2, 4),
        (JobState.SUCCEEDED, 2, 5),
    ]


async def test_permanent_failure_is_one_change_running_to_dead(rig: Rig) -> None:
    async def bad(payload: Payload, ctx: JobContext) -> None:
        raise PermanentError("no")

    rig.register("bad", bad)
    await rig.engine.schedule("bad", {})
    await rig.clock.settle()
    assert rig.copies.changes == [(JobState.RUNNING, 1, 1), (JobState.DEAD, 1, 3)]


async def test_retry_uses_the_handler_backoff(rig: Rig) -> None:
    async def fails(payload: Payload, ctx: JobContext) -> None:
        raise RuntimeError("x")

    rig.register("fails", fails, retry=Backoff(base=timedelta(seconds=30), jitter=0))
    job_id = await rig.engine.schedule("fails", {})
    await rig.clock.settle()
    job = rig.engine.get(job_id)
    assert job is not None
    assert job.due_at == rig.clock.now() + timedelta(seconds=30)
    assert job.original_due_at < job.due_at


async def test_lateness_duration_and_pending_metrics(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None:
        await rig.clock.sleep_until(rig.clock.now() + timedelta(seconds=2))

    rig.register("h", h)
    await rig.engine.schedule("h", {})
    await rig.engine.schedule("h", {}, delay=timedelta(hours=1))
    assert rig.metrics.gauge(m.JOBS_PENDING) == 2
    await rig.clock.advance(seconds=2)
    assert rig.metrics.observations(m.JOB_DURATION, {"handler": "h"}) == [2.0]
    assert rig.metrics.observations(m.JOB_LATENESS, {"handler": "h"}) == [0.0]
    assert rig.metrics.counter(m.JOBS_FINISHED, {"state": "succeeded"}) == 1
    assert rig.metrics.gauge(m.JOBS_PENDING) == 1


async def test_observer_errors_do_not_break_the_engine(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    def bad_observer(job: Job, result: object) -> None:
        raise RuntimeError("observer bug")

    rig.engine.attempt_observers.append(bad_observer)
    rig.register("h", h)
    await rig.engine.schedule("h", {})
    await rig.clock.settle()
    assert rig.copies.changes[-1][0] is JobState.SUCCEEDED


# Retention

DEFAULT_RETENTION = Settings(app_name="ns").finished_retention


def final_job(rig: Rig) -> Job:
    finals = [j for j in rig.copies.jobs if j.state in FINAL_STATES]
    assert len(finals) == 1
    return finals[0]


async def test_purge_at_is_set_when_a_job_succeeds(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h)
    await rig.engine.schedule("h", {})
    await rig.clock.settle()
    job = final_job(rig)
    assert job.state is JobState.SUCCEEDED
    assert job.retain_for is None
    assert job.purge_at == job.updated_at + DEFAULT_RETENTION


async def test_purge_at_uses_the_handler_retain_for(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h, retain_for=timedelta(days=30))
    await rig.engine.schedule("h", {})
    await rig.clock.settle()
    job = final_job(rig)
    assert job.retain_for == timedelta(days=30)
    assert job.purge_at == job.updated_at + timedelta(days=30)


async def test_purge_at_is_set_on_permanent_failure_and_max_attempts(rig: Rig) -> None:
    async def bad(payload: Payload, ctx: JobContext) -> None:
        raise PermanentError("no")

    async def flaky(payload: Payload, ctx: JobContext) -> None:
        raise RuntimeError("x")

    rig.register("bad", bad, retain_for=timedelta(hours=2))
    rig.register("flaky", flaky, max_attempts=2, retain_for=timedelta(hours=3))
    await rig.engine.schedule("bad", {})
    await rig.engine.schedule("flaky", {})
    await rig.clock.advance(minutes=5)
    finals = {j.handler: j for j in rig.copies.jobs if j.state is JobState.DEAD}
    assert finals["bad"].purge_at == finals["bad"].updated_at + timedelta(hours=2)
    assert finals["flaky"].purge_at == finals["flaky"].updated_at + timedelta(hours=3)


async def test_purge_at_is_set_when_a_job_expires_before_running(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h, expires_after=timedelta(minutes=1))
    # Make the job expire before the timer reaches it.
    await rig.engine.schedule("h", {}, delay=timedelta(minutes=5))
    job = next(iter(rig.engine.owned()))
    job.expires_at = rig.clock.now() + timedelta(minutes=1)
    await rig.clock.advance(minutes=6)
    final = final_job(rig)
    assert final.state is JobState.EXPIRED
    assert final.purge_at == final.updated_at + DEFAULT_RETENTION


async def test_purge_at_is_set_when_a_retry_would_be_too_late(rig: Rig) -> None:
    async def fails(payload: Payload, ctx: JobContext) -> None:
        raise RuntimeError("x")

    rig.register("fails", fails, expires_after=timedelta(seconds=5), retain_for=timedelta(hours=1))
    await rig.engine.schedule("fails", {})
    await rig.clock.settle()
    job = final_job(rig)
    assert job.state is JobState.EXPIRED
    assert job.purge_at == job.updated_at + timedelta(hours=1)


async def test_purge_at_is_set_for_an_unknown_handler(rig: Rig) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h)
    await rig.engine.schedule("h", {}, delay=timedelta(minutes=1))
    rig.handlers._by_name.clear()
    await rig.clock.advance(minutes=2)
    job = final_job(rig)
    assert job.state is JobState.DEAD
    assert job.purge_at == job.updated_at + DEFAULT_RETENTION


def test_too_short_handler_retain_for_is_refused() -> None:
    with pytest.raises(ConfigurationError, match="retain_for must be at least 10 minutes"):
        Scheduler(app_name="ns").handler(retain_for=timedelta(minutes=1))


# Memory warning


def fake_memory(monkeypatch: pytest.MonkeyPatch, used: int) -> None:
    monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: 1000)
    monkeypatch.setattr(memory, "memory_used", lambda root=memory.CGROUP: used)


async def test_a_new_job_is_accepted_with_a_warning_when_memory_is_high(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h)
    fake_memory(monkeypatch, 850)
    with caplog.at_level(logging.WARNING, logger="deferd.runtime.engine"):
        job_id = await rig.engine.schedule("h", {})
    assert rig.engine.get(job_id) is not None
    assert "memory at 85% of the container limit" in caplog.text


async def test_no_warning_when_memory_is_fine_or_unknown(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h)
    fake_memory(monkeypatch, 700)
    with caplog.at_level(logging.WARNING, logger="deferd.runtime.engine"):
        await rig.engine.schedule("h", {})
        monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: None)
        await rig.clock.advance(seconds=5)
        await rig.engine.schedule("h", {})
    assert "memory at" not in caplog.text


async def test_the_memory_warning_comes_at_most_once_a_minute(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    rig.register("h", h)
    fake_memory(monkeypatch, 900)
    with caplog.at_level(logging.WARNING, logger="deferd.runtime.engine"):
        for _ in range(5):
            await rig.engine.schedule("h", {}, delay=timedelta(hours=1))
        await rig.clock.advance(seconds=30)
        await rig.engine.schedule("h", {}, delay=timedelta(hours=1))
        assert caplog.text.count("memory at") == 1
        await rig.clock.advance(seconds=31)
        await rig.engine.schedule("h", {}, delay=timedelta(hours=1))
    assert caplog.text.count("memory at") == 2
