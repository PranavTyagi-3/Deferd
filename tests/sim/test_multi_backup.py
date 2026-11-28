"""Jobs with several backups (Durability.replicas=2), in full-node simulation.

Each scenario runs with a few seeds; a failure prints the pytest seed. A job needs every one
of its copies destroyed at once to be lost, so killing fewer than 3 holders must lose nothing.
"""

import random
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest

from deferd.jobs.durability import Durability
from deferd.testing.sim import SimCluster, check, copy_problems
from deferd.testing.sim import faults as f
from deferd.testing.sim.harness import HandlerOptions

pytestmark = pytest.mark.timeout(60)

SEEDS = range(2)
TWO = (HandlerOptions("h", durability=Durability(replicas=2)),)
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


@pytest.mark.parametrize("run", SEEDS)
async def test_every_job_has_two_backups_on_two_other_nodes(sim: Make, run: int) -> None:
    c = await sim(5)
    jobs = await f.workload(c, 6, delay=(100, 300))
    assert await c.settle() < 30
    for job_id in jobs:
        [owner] = c.owners_of(job_id)
        backups = c.backups_of(job_id)
        assert len(backups) == 2 and owner not in backups
        nodes = {c.member(m).node_name for m in [owner, *backups]}
        assert len(nodes) == 3
        assert sorted(c.member(owner).node.replication.backups_of(job_id)) == sorted(backups)
    check(c).assert_ok(max_duplicates=0)


@pytest.mark.parametrize("run", SEEDS)
async def test_owner_and_first_backup_die_together_nothing_is_lost(sim: Make, run: int) -> None:
    c = await sim(5)
    owner = f.random_member(c)
    jobs = await c.schedule_many(owner, 10, delay=lambda i: 100 + i)
    first = {c.member(owner).node.replication.backups_of(j)[0] for j in jobs}
    victims = [owner, *sorted(first)]
    assert len(victims) <= 4  # the rest of the cluster still has a copy of every job
    await c.kill(*victims)
    await c.advance(60)  # failure detection (15 s), then the rank 1 backups take over
    assert await c.settle() < 120
    await c.advance(300)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 10, report.summary()
    assert not report.destroyed
    assert all(len(c.recorder.runs_of(j)) == 1 for j in jobs)


@pytest.mark.parametrize("run", SEEDS)
async def test_any_two_of_three_holders_die_together_nothing_is_lost(sim: Make, run: int) -> None:
    c = await sim(5)
    await f.workload(c, 10, delay=(60, 300))
    assert await c.settle() < 30
    first, second = c.rng.sample(sorted(m.member_id for m in c.live()), 2)
    await c.kill(first, second)  # no job has all three holders among two members
    await c.advance(60)
    assert await c.settle() < 120
    check(c).assert_ok(max_duplicates=0)
    await c.advance(300)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 50, report.summary()


@pytest.mark.parametrize("run", SEEDS)
async def test_all_three_holders_die_together_the_loss_is_reported(sim: Make, run: int) -> None:
    c = await sim(6)
    jobs = await f.workload(c, 8, delay=(60, 300))
    assert await c.settle() < 30
    doomed = jobs[0]
    victims = sorted(c.holders_of(doomed))
    assert len(victims) == 3
    await c.kill(*victims)
    await c.advance(60)
    assert await c.settle() < 120
    await c.advance(300)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(allow_destroyed=True, max_duplicates=0)
    assert doomed in report.destroyed and not report.lost
    assert report.finished + len(report.destroyed) == len(jobs), report.summary()


@pytest.mark.parametrize("run", SEEDS)
async def test_rolling_deploy_loses_and_duplicates_nothing(sim: Make, run: int) -> None:
    c = await sim(5)
    await f.workload(c, 8, delay=(100, 400))
    await c.rolling_deploy()
    assert await c.settle() < 120
    check(c).assert_ok(max_duplicates=0)
    await c.advance(400)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 40, report.summary()


@pytest.mark.parametrize("run", SEEDS)
async def test_kill_random_members_repeatedly_on_a_lossy_network(sim: Make, run: int) -> None:
    c = await sim(5)
    with f.network_faults(c, drop=0.1):
        for _ in range(4):
            await f.workload(c, 4, delay=(30, 300), payload={"work": 2})
            await c.advance(c.rng.uniform(5, 30))
            await f.kill_and_replace(c, f.random_member(c), detect=25)
            assert await c.settle() < 120
            check(c).assert_ok()
        await c.advance(300)
    assert await c.settle() < 120
    await c.advance(100)
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == sum(report.committed.values()), report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_min_replicas_one_commits_with_one_backup_and_gets_the_second_later(
    sim: Make, run: int
) -> None:
    c = await sim(2, handlers=TWO_MIN_ONE)
    jobs = await c.schedule_many("m0", 5, delay=300)
    assert len(jobs) == 5
    assert all(len(c.backups_of(j)) == 1 for j in jobs)
    assert c.member("m0").node.replication.under_replicated == 5
    await c.add()
    assert await c.settle() < 60
    assert all(len(c.backups_of(j)) == 2 for j in jobs)
    assert c.member("m0").node.replication.under_replicated == 0
    assert copy_problems(c) == []
    await c.advance(400)
    report = check(c)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 5
