"""An owner frozen longer than dead_after, in full-node simulation.

The other pods declare it dead and take its jobs over. When it wakes up, it checks with them
before starting any job, so it doesn't run the jobs they took over a second time.
"""

import random
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest

from deferd.testing.sim import SimCluster, check
from deferd.testing.sim import faults as f

pytestmark = pytest.mark.timeout(60)

SEEDS = range(3)

type Make = Callable[..., Awaitable[SimCluster]]


@pytest.fixture
async def sim(rng: random.Random) -> AsyncIterator[Make]:
    made: list[SimCluster] = []

    async def make(members: int = 5, **kw: Any) -> SimCluster:
        cluster = SimCluster(members, seed=rng.getrandbits(32), **kw)
        made.append(cluster)
        await cluster.start()
        return cluster

    yield make
    for cluster in made:
        await cluster.close()


@pytest.mark.parametrize("work", [0, 30])  # 30: still running elsewhere when it wakes
@pytest.mark.parametrize("run", SEEDS)
async def test_a_frozen_owner_does_not_rerun_jobs_taken_over_meanwhile(
    sim: Make, run: int, work: int
) -> None:
    # The tester's case: the owner's loop is blocked for 25 s while 300 of its jobs fall due.
    # Messages sent to it meanwhile are lost (peers had declared it dead), so when it wakes up
    # nothing has told it yet that its jobs were taken over.
    c = await sim(3, watchdog=True)
    frozen = f.random_member(c)
    others = [m.member_id for m in c.live() if m.member_id != frozen]
    jobs = await c.schedule_many(frozen, 300, payload={"work": work}, delay=20)
    assert len(jobs) == 300
    await c.advance(10)
    c.pause(frozen)
    for other in others:
        c.network.block(frozen, other)
    await c.advance(25)
    for other in others:
        c.network.unblock(frozen, other)
    c.resume(frozen)
    await c.advance(300)

    report = check(c)
    report.assert_ok()
    assert all(c.recorder.is_final(j) for j in jobs), report.summary()
    ran_on_frozen = [j for j in jobs if any(r.member == frozen for r in c.recorder.runs_of(j))]
    taken_over = [j for j in jobs if any(r.member != frozen for r in c.recorder.runs_of(j))]
    print(report.summary(), f"ran on the frozen pod {len(ran_on_frozen)}", end=" ")
    print(f"taken over {len(taken_over)}")
    assert taken_over, "the others should have taken the jobs over during the freeze"
    assert report.duplicate_total <= 3, report.summary()  # was 300/300 before the fix
