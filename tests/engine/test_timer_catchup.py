import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import pytest

from deferd.engine.engine import CatchUp
from deferd.engine.timer import Timer
from deferd.errors import ConfigurationError
from deferd.testing import FakeClock

type Rig = tuple[FakeClock, Timer, asyncio.Queue[UUID]]


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    clock = FakeClock()
    ready: asyncio.Queue[UUID] = asyncio.Queue()
    timer = Timer(clock, ready)
    task = asyncio.create_task(timer.run())
    await clock.settle()
    yield clock, timer, ready
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def drain(q: asyncio.Queue[UUID]) -> list[UUID]:
    out: list[UUID] = []
    while not q.empty():
        out.append(q.get_nowait())
    return out


async def test_earlier_job_added_later_fires_first_and_on_time(rig: Rig) -> None:
    clock, timer, ready = rig
    slow, fast = uuid4(), uuid4()
    timer.add(slow, clock.now() + timedelta(minutes=10))
    await clock.settle()
    timer.add(fast, clock.now() + timedelta(seconds=5))
    await clock.settle()

    await clock.advance(seconds=4)
    assert drain(ready) == []
    await clock.advance(seconds=1)
    assert drain(ready) == [fast]
    await clock.advance(minutes=9, seconds=54)
    assert drain(ready) == []
    await clock.advance(seconds=1)
    assert drain(ready) == [slow]
    assert len(timer) == 0
    assert timer.next_due() is None


async def test_all_due_jobs_released_together_in_order(rig: Rig) -> None:
    clock, timer, ready = rig
    ids = [uuid4() for _ in range(3)]
    for jid, secs in zip(ids, [2, 1, 3], strict=True):
        timer.add(jid, clock.now() + timedelta(seconds=secs))
    await clock.advance(seconds=10)
    assert drain(ready) == [ids[1], ids[0], ids[2]]


async def test_same_due_time_keeps_insertion_order(rig: Rig) -> None:
    clock, timer, ready = rig
    ids = [uuid4() for _ in range(5)]
    due = clock.now() + timedelta(seconds=1)
    for jid in ids:
        timer.add(jid, due)
    await clock.advance(seconds=1)
    assert drain(ready) == ids


async def test_overdue_job_fires_immediately(rig: Rig) -> None:
    clock, timer, ready = rig
    jid = uuid4()
    timer.add(jid, clock.now() - timedelta(hours=1))
    await clock.settle()
    assert drain(ready) == [jid]


async def test_remove_is_lazy_and_skipped(rig: Rig) -> None:
    clock, timer, ready = rig
    a, b = uuid4(), uuid4()
    timer.add(a, clock.now() + timedelta(seconds=1))
    timer.add(b, clock.now() + timedelta(seconds=2))
    assert a in timer
    assert len(timer) == 2
    timer.remove(a)
    timer.remove(uuid4())  # unknown ids are ignored
    assert a not in timer
    assert len(timer) == 1
    assert timer.next_due() == clock.now() + timedelta(seconds=2)
    await clock.advance(seconds=5)
    assert drain(ready) == [b]


async def test_readd_replaces_due_time(rig: Rig) -> None:
    clock, timer, ready = rig
    jid = uuid4()
    timer.add(jid, clock.now() + timedelta(seconds=10))
    timer.add(jid, clock.now() + timedelta(seconds=60))
    assert len(timer) == 1
    await clock.advance(seconds=30)
    assert drain(ready) == []  # the old 10 s entry is stale
    await clock.advance(seconds=30)
    assert drain(ready) == [jid]  # once, not twice
    await clock.advance(minutes=5)
    assert drain(ready) == []


async def test_readd_to_earlier_time_wakes_the_loop(rig: Rig) -> None:
    clock, timer, ready = rig
    jid = uuid4()
    timer.add(jid, clock.now() + timedelta(hours=1))
    await clock.settle()
    timer.add(jid, clock.now() + timedelta(seconds=3))
    await clock.advance(seconds=3)
    assert drain(ready) == [jid]


async def test_timer_cancel_leaves_no_sleepers() -> None:
    clock = FakeClock()
    timer = Timer(clock, asyncio.Queue())
    task = asyncio.create_task(timer.run())
    timer.add(uuid4(), clock.now() + timedelta(hours=1))
    await clock.settle()
    assert clock.pending_sleepers() == 1
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert clock.pending_sleepers() == 0


async def test_catchup_burst_then_configured_rate() -> None:
    clock = FakeClock()
    limiter = CatchUp(clock, rate=10.0, burst=5)
    released: list[float] = []

    async def worker() -> None:
        for _ in range(25):
            await limiter.take()
            released.append(clock.monotonic())

    task = asyncio.create_task(worker())
    await clock.settle()
    assert len(released) == 5  # the burst goes through at once
    assert all(t == 0 for t in released)
    await clock.advance(seconds=1)
    assert len(released) == 15  # then 10 per second
    await clock.advance(seconds=1)
    assert len(released) == 25
    await task


async def test_catchup_refill_is_capped_at_burst() -> None:
    clock = FakeClock()
    limiter = CatchUp(clock, rate=100.0, burst=3)
    await clock.advance(hours=1)
    got = 0

    async def drain_it() -> None:
        nonlocal got
        for _ in range(10):
            await limiter.take()
            got += 1

    task = asyncio.create_task(drain_it())
    await clock.settle()
    assert got == 3
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def test_catchup_validates_config() -> None:
    clock = FakeClock()
    with pytest.raises(ConfigurationError):
        CatchUp(clock, rate=0, burst=1)
    with pytest.raises(ConfigurationError):
        CatchUp(clock, rate=1.0, burst=0)
