import asyncio
from datetime import timedelta

import pytest

from deferd.testing import FakeClock


async def test_sleepers_wake_in_due_order_and_only_when_due() -> None:
    clock = FakeClock()
    woke: list[str] = []

    async def sleeper(name: str, after: timedelta) -> None:
        await clock.sleep_until(clock.now() + after)
        woke.append(name)

    tasks = [
        asyncio.create_task(sleeper("late", timedelta(minutes=10))),
        asyncio.create_task(sleeper("early", timedelta(seconds=5))),
    ]
    await clock.advance(seconds=4)
    assert woke == []
    await clock.advance(seconds=1)
    assert woke == ["early"]
    await clock.advance(minutes=10)
    assert woke == ["early", "late"]
    await asyncio.gather(*tasks)


async def test_work_triggered_by_a_wakeup_settles_within_advance() -> None:
    clock = FakeClock()
    chain: list[int] = []

    async def step() -> None:
        await clock.sleep_until(clock.now() + timedelta(seconds=1))
        chain.append(1)
        await clock.sleep_until(clock.now() + timedelta(seconds=1))
        chain.append(2)

    task = asyncio.create_task(step())
    await clock.advance(seconds=5)
    assert chain == [1, 2]
    assert clock.monotonic() == 5.0
    await task


async def test_cancelled_sleeper_is_skipped() -> None:
    clock = FakeClock()
    task = asyncio.create_task(clock.sleep_until(clock.now() + timedelta(seconds=1)))
    await clock.settle()
    task.cancel()
    await clock.advance(seconds=2)
    assert task.cancelled()
    assert clock.pending_sleepers() == 0


async def test_cannot_go_backwards() -> None:
    with pytest.raises(ValueError):
        await FakeClock().advance(seconds=-1)
