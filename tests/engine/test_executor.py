"""Executor behaviour under FakeClock."""

import asyncio
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from deferd.engine.executor import Executor, Outcome
from deferd.engine.handlers import Handler, HandlerFunc
from deferd.errors import PermanentError, SchedulerShuttingDown
from deferd.jobs.durability import Durability
from deferd.jobs.job import Job, JobContext
from deferd.jobs.retry import Backoff
from deferd.testing import FakeClock


def make_job(
    clock: FakeClock,
    *,
    due_in: timedelta = timedelta(),
    timeout: timedelta = timedelta(seconds=30),
) -> Job:
    now = clock.now()
    return Job(
        id=uuid4(),
        app_name="ns",
        handler="h",
        payload={"x": 1},
        durability=Durability.MEMORY,
        original_due_at=now + due_in,
        due_at=now + due_in,
        expires_at=None,
        max_attempts=3,
        timeout=timeout,
        created_at=now,
        updated_at=now,
        attempt=2,
    )


def make_spec(func: HandlerFunc) -> Handler:
    return Handler(
        name="h",
        func=func,
        timeout=timedelta(seconds=30),
        max_attempts=3,
        retry=Backoff(),
        expires_after=None,
        durability=Durability.MEMORY,
    )


async def ok(payload: dict[str, Any], ctx: JobContext) -> None:
    return None


async def test_success() -> None:
    clock = FakeClock()
    ex = Executor(clock)
    res = await ex.submit(make_job(clock), make_spec(ok))
    assert res.outcome is Outcome.SUCCEEDED
    assert res.error is None
    assert res.started_at == res.finished_at == clock.now()
    assert ex.free_slots() == 100


async def test_failure_reports_error() -> None:
    clock = FakeClock()

    async def boom(payload: dict[str, Any], ctx: JobContext) -> None:
        raise ValueError("bad")

    res = await Executor(clock).submit(make_job(clock), make_spec(boom))
    assert res.outcome is Outcome.FAILED
    assert res.error == "ValueError: bad"


async def test_permanent_error() -> None:
    clock = FakeClock()

    async def boom(payload: dict[str, Any], ctx: JobContext) -> None:
        raise PermanentError("never")

    res = await Executor(clock).submit(make_job(clock), make_spec(boom))
    assert res.outcome is Outcome.FAILED_PERMANENT
    assert res.error == "PermanentError: never"


async def test_timeout_cancels_handler() -> None:
    clock = FakeClock()
    cancelled = asyncio.Event()

    async def slow(payload: dict[str, Any], ctx: JobContext) -> None:
        try:
            await clock.sleep_until(clock.now() + timedelta(hours=1))
        except asyncio.CancelledError:
            cancelled.set()
            raise

    ex = Executor(clock)
    job = make_job(clock, timeout=timedelta(seconds=5))
    t = asyncio.create_task(ex.submit(job, make_spec(slow)))
    await clock.advance(seconds=4)
    assert not t.done()
    assert len(ex.running()) == 1
    await clock.advance(seconds=1)
    res = await t
    assert res.outcome is Outcome.TIMED_OUT
    assert cancelled.is_set()
    assert res.finished_at - res.started_at == timedelta(seconds=5)
    assert ex.running() == []


async def test_lateness_and_never_negative() -> None:
    clock = FakeClock()
    ex = Executor(clock)
    late = make_job(clock, due_in=timedelta(seconds=-3))
    assert (await ex.submit(late, make_spec(ok))).lateness == timedelta(seconds=3)
    early = make_job(clock, due_in=timedelta(seconds=10))
    assert (await ex.submit(early, make_spec(ok))).lateness == timedelta()


async def test_context_contents() -> None:
    clock = FakeClock()
    seen: list[tuple[dict[str, Any], JobContext]] = []

    async def spy(payload: dict[str, Any], ctx: JobContext) -> None:
        seen.append((payload, ctx))

    job = make_job(clock)
    await Executor(clock).submit(job, make_spec(spy))
    payload, ctx = seen[0]
    assert payload == {"x": 1}
    assert ctx == JobContext(job_id=job.id, handler="h", attempt=2, due_at=job.due_at)


async def test_max_concurrency_makes_third_job_wait() -> None:
    clock = FakeClock()
    gate = asyncio.Event()
    started: list[int] = []

    def make(n: int) -> Handler:
        async def h(payload: dict[str, Any], ctx: JobContext) -> None:
            started.append(n)
            await gate.wait()

        return make_spec(h)

    ex = Executor(clock, max_concurrency=2)
    tasks = [asyncio.create_task(ex.submit(make_job(clock), make(n))) for n in range(3)]
    await clock.settle()
    assert started == [0, 1]
    assert ex.free_slots() == 0
    gate.set()
    results = await asyncio.gather(*tasks)
    assert started == [0, 1, 2]
    assert all(r.outcome is Outcome.SUCCEEDED for r in results)
    assert ex.free_slots() == 2


async def test_drain_waits_for_running_attempts() -> None:
    clock = FakeClock()
    gate = asyncio.Event()

    async def h(payload: dict[str, Any], ctx: JobContext) -> None:
        await gate.wait()

    ex = Executor(clock)
    sub = asyncio.create_task(ex.submit(make_job(clock), make_spec(h)))
    await clock.settle()
    drain = asyncio.create_task(ex.drain(clock.now() + timedelta(seconds=10)))
    await clock.advance(seconds=1)
    assert not drain.done()
    gate.set()
    await clock.settle()
    assert drain.done()
    assert (await sub).outcome is Outcome.SUCCEEDED


async def test_drain_deadline_cancels_remaining() -> None:
    clock = FakeClock()

    async def forever(payload: dict[str, Any], ctx: JobContext) -> None:
        await asyncio.Event().wait()

    ex = Executor(clock)
    sub = asyncio.create_task(ex.submit(make_job(clock), make_spec(forever)))
    await clock.settle()
    drain = asyncio.create_task(ex.drain(clock.now() + timedelta(seconds=10)))
    await clock.advance(seconds=10)
    await drain
    assert (await sub).outcome is Outcome.CANCELLED
    assert ex.running() == []


async def test_submit_after_drain_raises() -> None:
    clock = FakeClock()
    ex = Executor(clock)
    await ex.drain(clock.now())
    with pytest.raises(SchedulerShuttingDown):
        await ex.submit(make_job(clock), make_spec(ok))
