"""More multi-backup scenarios in full-node simulation: a partition between the backups of a
job, and legitimate losses (an owner killed before a backup was placed).
"""

import random
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest

from deferd.jobs.durability import Durability
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim import faults as f
from deferd.testing.sim.harness import HandlerOptions

pytestmark = pytest.mark.timeout(60)

SEEDS = range(3)
TWO = (HandlerOptions("h", durability=Durability(replicas=2)),)
ONE_BEST_EFFORT = (HandlerOptions("h", durability=Durability(replicas=1, min_replicas=0)),)
TWO_MIN_ONE = (HandlerOptions("h", durability=Durability(replicas=2, min_replicas=1)),)
STUCK = timedelta(minutes=3)

type Make = Callable[..., Awaitable[SimCluster]]


@pytest.fixture
async def sim(rng: random.Random) -> AsyncIterator[Make]:
    """Builds (and starts) clusters seeded from the test's ``rng``; closes them afterwards."""
    made: list[SimCluster] = []

    async def make(members: int = 5, **kw: Any) -> SimCluster:
        kw.setdefault("handlers", TWO)
        cluster = SimCluster(members, seed=rng.getrandbits(32), **kw)
        made.append(cluster)
        await cluster.start()
        return cluster

    yield make
    for cluster in made:
        await cluster.close()


async def _partition_scenario(c: SimCluster, side: Callable[[SimCluster, Any], set[str]]) -> None:
    jobs = await f.workload(c, 6, delay=(150, 300))
    assert await c.settle() < 30
    probe = jobs[0]
    [owner] = c.owners_of(probe)
    first, second = c.member(owner).node.replication.backups_of(probe)
    group = side(c, (owner, first, second))
    everyone = {m.member_id for m in c.live()}
    await f.partition_for(c, [group, everyone - group], 60)
    assert await c.settle() < 120
    check(c).assert_ok()
    await c.advance(400)
    assert await c.settle() < 120
    report = check(c, stuck_after=STUCK)
    report.assert_ok()  # duplicates allowed, copy counts restored
    assert report.finished == len(jobs), report.summary()
    assert not report.destroyed and not report.lost
    for job_id in jobs:
        assert len(c.owners_of(job_id)) == 0  # all finished
    print(f"duplicates: {report.duplicate_total} {dict(report.duplicates)}")


@pytest.mark.parametrize("run", SEEDS)
async def test_partition_splits_the_backups_nothing_is_lost(sim: Make, run: int) -> None:
    """Owner and rank-0 backup on one side, the rank-1 backup on the other."""
    c = await sim(5)
    await _partition_scenario(c, lambda _c, trio: {trio[0], trio[1]})


@pytest.mark.parametrize("run", SEEDS)
async def test_partition_isolates_the_owner_backups_take_over(sim: Make, run: int) -> None:
    """The owner alone on one side, both backups with the rest: rank 0 takes over, the old owner
    lets go after healing."""
    c = await sim(5)
    jobs = await f.workload(c, 6, delay=(150, 300))
    assert await c.settle() < 30
    probe = jobs[0]
    [owner] = c.owners_of(probe)
    first = c.member(owner).node.replication.backups_of(probe)[0]
    everyone = {m.member_id for m in c.live()}
    await f.partition_for(c, [{owner}, everyone - {owner}], 60)
    assert first in c.owners_of(probe)  # rank 0 took the job over
    assert await c.settle() < 120
    assert c.owners_of(probe) == [first]  # the old owner let go
    check(c).assert_ok()
    await c.advance(400)
    assert await c.settle() < 120
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == len(jobs), report.summary()
    print(f"duplicates: {report.duplicate_total} {dict(report.duplicates)}")


@pytest.mark.parametrize("run", SEEDS)
async def test_owner_killed_before_any_backup_the_loss_is_legitimate(sim: Make, run: int) -> None:
    c = await sim(1, handlers=ONE_BEST_EFFORT)
    jobs = await c.schedule_many("m0", 5, delay=300)
    assert len(jobs) == 5 and not any(c.backups_of(j) for j in jobs)
    await c.kill("m0")
    await c.add()  # a second member arrives too late: nothing left to recover
    assert await c.settle() < 60
    await c.advance(400)
    report = check(c)
    report.assert_ok(allow_destroyed=True)
    assert set(report.destroyed) == set(jobs) and not report.lost, report.summary()
    assert report.finished == 0


@pytest.mark.parametrize("run", SEEDS)
async def test_owner_and_only_backup_killed_before_second_backup_is_destroyed(
    sim: Make, run: int
) -> None:
    c = await sim(2, handlers=TWO_MIN_ONE)
    jobs = await c.schedule_many("m0", 5, delay=300)
    assert len(jobs) == 5
    assert all(c.backups_of(j) == ["m1"] for j in jobs)  # one of the two wanted backups
    await c.kill("m0", "m1")
    await c.add()
    assert await c.settle() < 60
    await c.advance(400)
    report = check(c)
    report.assert_ok(allow_destroyed=True)
    assert set(report.destroyed) == set(jobs) and not report.lost, report.summary()
