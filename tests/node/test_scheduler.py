"""End-to-end checks through Scheduler on the FakeClock: single-node scheduling and the
testing toolkit."""

import asyncio
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from deferd import (
    Backoff,
    CapacityExceeded,
    ConfigurationError,
    Durability,
    DurabilityNotSatisfied,
    JobContext,
    PayloadNotSerializable,
    PayloadTooLarge,
    PermanentError,
    Scheduler,
    SchedulerShuttingDown,
    UnknownHandler,
)
from deferd import metrics as m
from deferd.engine.engine import Engine
from deferd.engine.executor import Outcome
from deferd.jobs.job import Job, JobState
from deferd.metrics import Metrics
from deferd.testing import FakeClock
from deferd.testing.pytest_plugin import Runs

from .conftest import MakeScheduler, Running

type Payload = dict[str, Any]


def engine_of(sched: Scheduler) -> Engine:
    assert sched.node is not None
    return sched.node.engine


# ---------------------------------------------------------------- the 30-minute reminder


async def test_reminder_fires_after_30_minutes(
    scheduler: Scheduler, fake_clock: FakeClock, runs: Runs
) -> None:
    @scheduler.handler()
    async def send_reminder(payload: Payload, ctx: JobContext) -> None: ...

    await scheduler.schedule("send_reminder", {"order_id": 1}, delay=timedelta(minutes=30))
    await fake_clock.advance(minutes=29)
    assert runs.of("send_reminder") == []
    await fake_clock.advance(minutes=1)
    assert runs.of("send_reminder") == [{"order_id": 1}]


# ---------------------------------------------------------------- ordering and retries


async def test_later_scheduled_earlier_job_fires_first_and_on_time(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    sched = make_scheduler()
    fired: list[tuple[str, timedelta]] = []
    start = fake_clock.now()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None:
        fired.append((payload["name"], fake_clock.now() - start))

    async with running(sched):
        await sched.schedule("h", {"name": "slow"}, delay=timedelta(minutes=10))
        await sched.schedule("h", {"name": "fast"}, delay=timedelta(seconds=5))
        await fake_clock.advance(minutes=11)
    assert fired == [("fast", timedelta(seconds=5)), ("slow", timedelta(minutes=10))]


async def test_fail_twice_then_succeed_ends_succeeded_on_attempt_3(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    done: list[Job] = []
    sched = make_scheduler(on_succeeded=done.append)

    @sched.handler()
    async def flaky(payload: Payload, ctx: JobContext) -> None:
        if ctx.attempt < 3:
            raise RuntimeError(f"boom {ctx.attempt}")

    async with running(sched):
        job_id = await sched.schedule("flaky", {})
        await fake_clock.advance(minutes=2)
    assert [r.outcome for r in runs.attempts("flaky")] == [
        Outcome.FAILED,
        Outcome.FAILED,
        Outcome.SUCCEEDED,
    ]
    assert set(runs.job_ids()) == {job_id}  # a retry is the same job
    [job] = done
    assert (job.id, job.state, job.attempt) == (job_id, JobState.SUCCEEDED, 3)
    assert job.last_error == "RuntimeError: boom 2"


async def test_always_failing_handler_ends_dead_after_max_attempts(
    make_scheduler: MakeScheduler,
    running: Running,
    fake_clock: FakeClock,
    runs: Runs,
    metrics: Metrics,
) -> None:
    dead: list[Job] = []
    sched = make_scheduler(on_dead=dead.append)

    @sched.handler(max_attempts=3)
    async def broken(payload: Payload, ctx: JobContext) -> None:
        raise ValueError("nope")

    async with running(sched):
        await sched.schedule("broken", {})
        await fake_clock.advance(hours=1)
        assert engine_of(sched).owned() == []
    assert len(runs.of("broken")) == 3
    [job] = dead
    assert (job.state, job.attempt, job.last_error) == (JobState.DEAD, 3, "ValueError: nope")
    assert metrics.counter(m.RETRIES, {"handler": "broken"}) == 2
    assert metrics.counter(m.JOBS_FINISHED, {"state": "dead"}) == 1
    assert metrics.gauge(m.JOBS_PENDING) == 0


async def test_permanent_error_goes_dead_at_once(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    dead: list[Job] = []
    sched = make_scheduler(on_dead=dead.append)

    @sched.handler(max_attempts=5)
    async def refuse(payload: Payload, ctx: JobContext) -> None:
        raise PermanentError("bad order")

    async with running(sched):
        await sched.schedule("refuse", {})
        await fake_clock.advance(seconds=1)
    assert [r.outcome for r in runs.attempts()] == [Outcome.FAILED_PERMANENT]
    assert [(j.state, j.attempt) for j in dead] == [(JobState.DEAD, 1)]


async def test_timeout_counts_as_failed_attempt_and_retries(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    done: list[Job] = []
    sched = make_scheduler(on_succeeded=done.append)

    @sched.handler(timeout=timedelta(seconds=5))
    async def hangs_once(payload: Payload, ctx: JobContext) -> None:
        if ctx.attempt == 1:
            await asyncio.Event().wait()

    async with running(sched):
        await sched.schedule("hangs_once", {})
        await fake_clock.advance(seconds=5)
        assert [r.outcome for r in runs.attempts()] == [Outcome.TIMED_OUT]
        await fake_clock.advance(seconds=15)
    assert [r.outcome for r in runs.attempts()] == [Outcome.TIMED_OUT, Outcome.SUCCEEDED]
    [job] = done
    assert job.attempt == 2
    assert job.last_error is not None and "timed out" in job.last_error


# ---------------------------------------------------------------- expiry


async def test_retry_landing_after_expiry_expires_immediately(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    expired: list[Job] = []
    sched = make_scheduler(on_expired=expired.append)

    @sched.handler(expires_after=timedelta(seconds=5), retry=Backoff(base=timedelta(seconds=10)))
    async def fails(payload: Payload, ctx: JobContext) -> None:
        raise RuntimeError("down")

    async with running(sched):
        await sched.schedule("fails", {})
        await fake_clock.settle()  # the attempt ran at t=0; the retry (~10 s) is past expiry
        assert [(j.state, j.attempt) for j in expired] == [(JobState.EXPIRED, 1)]
    assert len(runs.attempts()) == 1


async def test_job_expiring_in_the_ready_queue_never_runs(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    expired: list[Job] = []
    sched = make_scheduler(max_concurrency=1, on_expired=expired.append)
    gate = asyncio.Event()

    @sched.handler()
    async def blocker(payload: Payload, ctx: JobContext) -> None:
        await gate.wait()

    @sched.handler(expires_after=timedelta(seconds=30))
    async def short_lived(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        await sched.schedule("blocker", {})
        await fake_clock.settle()
        await sched.schedule("short_lived", {})  # due now, waits for the one slot
        await fake_clock.advance(minutes=1)
        gate.set()
        await fake_clock.settle()
    assert runs.of("short_lived") == []
    assert [j.handler for j in expired] == ["short_lived"]
    assert expired[0].state is JobState.EXPIRED


# ---------------------------------------------------------------- concurrency


async def test_max_concurrency_2_makes_the_third_job_wait(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    sched = make_scheduler(max_concurrency=2)
    started: list[int] = []
    gates = {i: asyncio.Event() for i in range(3)}

    @sched.handler()
    async def work(payload: Payload, ctx: JobContext) -> None:
        started.append(payload["i"])
        await gates[payload["i"]].wait()

    async with running(sched):
        ids = [await sched.schedule("work", {"i": i}) for i in range(3)]
        await fake_clock.settle()
        assert started == [0, 1]
        third = engine_of(sched).get(ids[2])
        assert third is not None and third.state is JobState.PENDING  # waits as pending
        gates[0].set()
        await fake_clock.settle()
        assert started == [0, 1, 2]
        gates[1].set()
        gates[2].set()


# ---------------------------------------------------------------- unknown handler, capacity


async def test_unknown_handler_at_firing_time_goes_dead(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    dead: list[Job] = []
    sched = make_scheduler(on_dead=dead.append)
    async with running(sched):
        now = fake_clock.now()
        orphan = Job(
            id=uuid4(),
            app_name="test",
            handler="removed_by_deploy",
            payload={},
            durability=Durability.MEMORY,
            original_due_at=now,
            due_at=now,
            expires_at=None,
            max_attempts=5,
            timeout=timedelta(minutes=5),
            created_at=now,
            updated_at=now,
        )
        await engine_of(sched).adopt(orphan)
        await fake_clock.settle()
    [job] = dead
    assert job.state is JobState.DEAD
    assert job.last_error is not None and "removed_by_deploy" in job.last_error


async def test_capacity_exceeded_by_job_count(
    make_scheduler: MakeScheduler, running: Running
) -> None:
    sched = make_scheduler(max_pending_jobs=2)

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        await sched.schedule("h", {}, delay=timedelta(hours=1))
        await sched.schedule("h", {}, delay=timedelta(hours=1))
        with pytest.raises(CapacityExceeded):
            await sched.schedule("h", {}, delay=timedelta(hours=1))


async def test_capacity_exceeded_by_estimated_bytes(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    sched = make_scheduler(max_pending_bytes=2000)  # 512 bytes overhead per job

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        await sched.schedule("h", {"blob": "x" * 400}, delay=timedelta(hours=1))
        with pytest.raises(CapacityExceeded):
            await sched.schedule("h", {"blob": "x" * 1200}, delay=timedelta(hours=1))
        await sched.schedule("h", {}, delay=timedelta(hours=1))  # small ones still fit
        await fake_clock.advance(hours=1)  # finished jobs free their bytes
        await sched.schedule("h", {"blob": "x" * 1200})


# ---------------------------------------------------------------- schedule() arguments


async def test_schedule_argument_rules(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    with pytest.raises(ConfigurationError, match="run"):
        await sched.schedule("h", {})  # not running yet

    async with running(sched):
        now = fake_clock.now()
        with pytest.raises(ConfigurationError, match="not both"):
            await sched.schedule("h", {}, delay=timedelta(1), at=now)
        with pytest.raises(UnknownHandler):
            await sched.schedule("nope", {})
        with pytest.raises(PayloadNotSerializable):
            await sched.schedule("h", {"when": now})  # type: ignore[dict-item]
        with pytest.raises(PayloadNotSerializable):
            await sched.schedule("h", {"t": (1, 2)})
        with pytest.raises(ConfigurationError, match="timezone"):
            await sched.schedule("h", {}, at=now.replace(tzinfo=None))
        with pytest.raises(ConfigurationError):
            await sched.schedule("h", {}, durability="bogus")

        await sched.schedule("h", {"n": "neither"})
        await sched.schedule("h", {"n": "past"}, at=now - timedelta(hours=1))
        await sched.schedule("h", {"n": "at"}, at=now + timedelta(seconds=3))
        await fake_clock.settle()
        assert runs.of("h") == [{"n": "neither"}, {"n": "past"}]  # due now, not an error
        await fake_clock.advance(seconds=3)
        assert runs.of("h")[-1] == {"n": "at"}

    with pytest.raises(SchedulerShuttingDown):
        await sched.schedule("h", {})


async def test_registering_a_sync_function_raises(make_scheduler: MakeScheduler) -> None:
    sched = make_scheduler()

    def sync(payload: Payload, ctx: JobContext) -> None: ...

    with pytest.raises(ConfigurationError, match="async"):
        sched.handler()(sync)  # type: ignore[arg-type]


# ---------------------------------------------------------------- durability


async def test_persisted_without_store_as_default_raises() -> None:
    for preset in ("persisted", Durability.DURABLE):
        with pytest.raises(ConfigurationError, match="need a store"):
            Scheduler(app_name="t", default_durability=preset)


async def test_persisted_without_store_on_handler_raises(make_scheduler: MakeScheduler) -> None:
    sched = make_scheduler()
    with pytest.raises(ConfigurationError, match="need a store"):

        @sched.handler(durability=Durability.PERSISTED)
        async def h(payload: Payload, ctx: JobContext) -> None: ...


async def test_persisted_without_store_per_call_raises(
    make_scheduler: MakeScheduler, running: Running
) -> None:
    sched = make_scheduler()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        for policy in ("durable", Durability.PERSISTED):
            with pytest.raises(ConfigurationError, match="need a store"):
                await sched.schedule("h", {}, durability=policy)
        assert engine_of(sched).owned() == []


async def test_replicated_without_cluster_raises_suggesting_memory(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler(default_durability=Durability.REPLICATED)

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    async with running(sched):
        with pytest.raises(DurabilityNotSatisfied, match='default_durability="memory"'):
            await sched.schedule("h", {})
        assert engine_of(sched).owned() == []  # dropped, never downgraded
        await sched.schedule("h", {}, durability="memory")  # MEMORY passes
        await fake_clock.settle()
    assert runs.of("h") == [{}]


# ---------------------------------------------------------------- hooks


async def test_hooks_called_sync_and_async_and_errors_are_contained(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    seen: list[tuple[str, str]] = []

    async def on_succeeded(job: Job) -> None:
        seen.append(("succeeded", job.handler))

    def on_dead(job: Job) -> None:
        seen.append(("dead", job.handler))
        raise RuntimeError("hook bug")  # logged, never breaks the engine

    sched = make_scheduler(on_succeeded=on_succeeded, on_dead=on_dead)

    @sched.handler()
    async def ok(payload: Payload, ctx: JobContext) -> None: ...

    @sched.handler()
    async def bad(payload: Payload, ctx: JobContext) -> None:
        raise PermanentError("x")

    async with running(sched):
        await sched.schedule("bad", {})
        await sched.schedule("ok", {}, delay=timedelta(seconds=1))
        await fake_clock.advance(seconds=1)
    assert seen == [("dead", "bad"), ("succeeded", "ok")]


# ---------------------------------------------------------------- shutdown


async def test_shutdown_returns_running_jobs_to_pending(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock, runs: Runs
) -> None:
    sched = make_scheduler(shutdown_grace=timedelta(seconds=10))

    @sched.handler()
    async def long(payload: Payload, ctx: JobContext) -> None:
        await asyncio.Event().wait()

    async with running(sched):
        job_id = await sched.schedule("long", {})
        await fake_clock.settle()
        job = engine_of(sched).get(job_id)
        assert job is not None and job.state is JobState.RUNNING
        version = job.version
        stopping = asyncio.create_task(sched.shutdown())
        await fake_clock.advance(seconds=10)  # the grace window ends
        await stopping
        with pytest.raises(SchedulerShuttingDown):
            await sched.schedule("long", {})
    assert [r.outcome for r in runs.attempts()] == [Outcome.CANCELLED]
    held = engine_of(sched).get(job_id)
    assert held is not None
    assert (held.state, held.attempt) == (JobState.PENDING, 1)  # attempt not used up
    assert held.version == version + 1


async def test_shutdown_waits_for_jobs_that_finish_within_grace(
    make_scheduler: MakeScheduler, running: Running, fake_clock: FakeClock
) -> None:
    done: list[Job] = []
    sched = make_scheduler(on_succeeded=done.append, shutdown_grace=timedelta(seconds=10))
    gate = asyncio.Event()

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None:
        await gate.wait()

    async with running(sched):
        await sched.schedule("h", {})
        await fake_clock.settle()
        stopping = asyncio.create_task(sched.shutdown())
        await fake_clock.advance(seconds=2)
        gate.set()
        await fake_clock.settle()
        await stopping
    assert len(done) == 1


async def test_changing_the_dict_after_schedule_does_not_change_the_job(
    scheduler: Scheduler, fake_clock: FakeClock
) -> None:
    seen: list[Payload] = []

    @scheduler.handler()
    async def h(payload: Payload, ctx: JobContext) -> None:
        seen.append(payload)

    d: Payload = {"amount": 10}
    await scheduler.schedule("h", d, delay=timedelta(seconds=5))
    d["amount"] = 999
    d["when"] = object()  # would fail validation had it been there at schedule()
    await fake_clock.advance(seconds=5)
    assert seen == [{"amount": 10}]


async def test_a_handler_changing_its_payload_does_not_carry_into_the_retry(
    scheduler: Scheduler, fake_clock: FakeClock
) -> None:
    seen: list[int] = []

    @scheduler.handler(retry=Backoff(base=timedelta(seconds=1), jitter=0))
    async def h(payload: Payload, ctx: JobContext) -> None:
        payload["counter"] += 1
        seen.append(payload["counter"])
        if ctx.attempt == 1:
            raise RuntimeError("fail once")

    await scheduler.schedule("h", {"counter": 0})
    await fake_clock.advance(seconds=5)
    assert seen == [1, 1]


async def test_oversized_payload_is_refused_with_a_clear_error(scheduler: Scheduler) -> None:
    @scheduler.handler()
    async def big(payload: Payload, ctx: JobContext) -> None: ...

    with pytest.raises(PayloadTooLarge, match="max_payload_bytes"):
        await scheduler.schedule("big", {"blob": "x" * (1024 * 1024 + 1)})
    assert isinstance(PayloadTooLarge("x"), PayloadNotSerializable)
