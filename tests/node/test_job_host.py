"""The Engine as a JobHost: adopt, release, get, owned."""

import asyncio
from datetime import timedelta
from typing import Any
from uuid import uuid4

from deferd import Durability, JobContext, Scheduler
from deferd.engine.engine import Engine
from deferd.jobs.job import Job, JobState
from deferd.jobs.retry import Backoff
from deferd.testing import FakeClock
from deferd.testing.pytest_plugin import Runs

from .conftest import MakeScheduler, Running

type Payload = dict[str, Any]


def engine_of(sched: Scheduler) -> Engine:
    assert sched.node is not None
    return sched.node.engine


def foreign_job(clock: FakeClock, *, due_in: timedelta, version: int = 3) -> Job:
    now = clock.now()
    return Job(
        id=uuid4(),
        app_name="test",
        handler="h",
        payload={"from": "elsewhere"},
        durability=Durability.MEMORY,
        original_due_at=now + due_in,
        due_at=now + due_in,
        expires_at=None,
        max_attempts=5,
        timeout=timedelta(minutes=5),
        created_at=now,
        updated_at=now,
        version=version,
        owner_member="other",
        owner_incarnation=uuid4(),
    )


async def test_adopt_future_job_takes_ownership_and_runs_on_time(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        engine = engine_of(sched)
        job = foreign_job(fake_clock, due_in=timedelta(minutes=5))
        await engine.adopt(job)
        held = engine.get(job.id)
        assert held is not None
        assert sched.node is not None
        assert held.owner_member == sched.node.member_id
        assert held.owner_incarnation == sched.node.incarnation
        assert [j.id for j in engine.owned()] == [job.id]
        await fake_clock.advance(minutes=4)
        assert runs.of("h") == []
        await fake_clock.advance(minutes=1)
        assert runs.of("h") == [{"from": "elsewhere"}]
        assert engine.get(job.id) is None


async def test_adopt_overdue_jobs_go_through_the_catch_up_limit(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler(catch_up_rate=10.0, catch_up_burst=5)

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        for _ in range(25):
            await engine_of(sched).adopt(foreign_job(fake_clock, due_in=-timedelta(minutes=1)))
        await fake_clock.settle()
        assert len(runs) == 5  # the burst
        await fake_clock.advance(seconds=1)
        assert len(runs) == 15  # then 10 per second
        await fake_clock.advance(seconds=1)
        assert len(runs) == 25


async def test_adopt_keeps_the_newer_copy_and_drops_final_ones(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    sched = make_scheduler()
    async with running(sched):
        engine = engine_of(sched)
        job = foreign_job(fake_clock, due_in=timedelta(minutes=5), version=3)
        await engine.adopt(job)
        older = foreign_job(fake_clock, due_in=timedelta(minutes=1), version=1)
        older.id = job.id
        await engine.adopt(older)
        held = engine.get(job.id)
        assert held is not None and held.version == 3
        assert held.due_at == fake_clock.now() + timedelta(minutes=5)

        done = foreign_job(fake_clock, due_in=timedelta(minutes=5), version=1)
        done.id = job.id
        done.state = JobState.SUCCEEDED
        await engine.adopt(done)  # a final copy wins: nothing left to run
        assert engine.get(job.id) is None


async def test_adopt_running_copy_uses_up_the_attempt_and_waits_its_backoff(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    # Its owner died during attempt 2: that counts, so attempt 3 runs after the backoff.
    sched = make_scheduler()

    @sched.handler(retry=Backoff(base=timedelta(seconds=30), jitter=0))
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        job = foreign_job(fake_clock, due_in=-timedelta(seconds=1))
        job.state = JobState.RUNNING
        job.attempt = 2
        await engine_of(sched).adopt(job)
        held = engine_of(sched).get(job.id)
        assert held is not None and held.state == JobState.PENDING
        assert held.last_error == "owner died during run"
        await fake_clock.advance(seconds=59)
        assert runs.attempts("h") == []  # backoff for attempt 2: 30 s * 2
        await fake_clock.advance(seconds=2)
    assert [r.attempt for r in runs.attempts("h")] == [3]


async def test_adopt_running_copy_on_its_last_attempt_is_dead(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    # A job that kills every pod it runs on stops after max_attempts.
    dead: list[Job] = []
    sched = make_scheduler(on_dead=dead.append)

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        job = foreign_job(fake_clock, due_in=-timedelta(seconds=1))
        job.state = JobState.RUNNING
        job.attempt = job.max_attempts
        await engine_of(sched).adopt(job)
        await fake_clock.settle()
        assert engine_of(sched).get(job.id) is None
    assert runs.attempts("h") == []
    assert [(d.id, d.state, d.last_error) for d in dead] == [
        (job.id, JobState.DEAD, "owner died during run")
    ]


async def test_release_pending_job_removes_it_from_the_timer(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        engine = engine_of(sched)
        job_id = await sched.schedule("h", {}, delay=timedelta(seconds=10))
        released = engine.release(job_id)
        assert released is not None and released.state is JobState.PENDING
        assert engine.get(job_id) is None
        assert engine.release(job_id) is None  # unknown now
        await fake_clock.advance(minutes=1)
    assert runs.of("h") == []


async def test_running_job_cannot_be_released_and_finishes_here(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    done: list[Job] = []
    sched = make_scheduler(on_succeeded=done.append)
    gate = asyncio.Event()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None:
        await gate.wait()

    async with running(sched):
        engine = engine_of(sched)
        job_id = await sched.schedule("h", {})
        await fake_clock.settle()
        assert engine.release(job_id) is None
        gate.set()
        await fake_clock.settle()
    assert [j.id for j in done] == [job_id]


async def test_released_job_already_in_the_ready_queue_does_not_run(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler(max_concurrency=1)
    gate = asyncio.Event()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None:
        await gate.wait()

    async with running(sched):
        engine = engine_of(sched)
        await sched.schedule("h", {"n": 1})
        waiting = await sched.schedule("h", {"n": 2})
        await fake_clock.settle()
        assert engine.release(waiting) is not None  # pending, waiting for the slot
        gate.set()
        await fake_clock.settle()
    assert runs.of("h") == [{"n": 1}]
