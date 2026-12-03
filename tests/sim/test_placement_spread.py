"""Backup copies spread over the pods: no pod gets them all (it used to be the newest one)."""

import random
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest

from deferd.jobs.durability import Durability
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim.harness import HandlerOptions

pytestmark = pytest.mark.timeout(60)

SEEDS = range(3)
ONE = (HandlerOptions("h", durability=Durability(replicas=1)),)

type Make = Callable[..., Awaitable[SimCluster]]


@pytest.fixture
async def sim(rng: random.Random) -> AsyncIterator[Make]:
    made: list[SimCluster] = []

    async def make(members: int = 3, **kw: Any) -> SimCluster:
        kw.setdefault("handlers", ONE)
        cluster = SimCluster(members, seed=rng.getrandbits(32), **kw)
        made.append(cluster)
        await cluster.start()
        return cluster

    yield make
    for cluster in made:
        await cluster.close()


@pytest.mark.parametrize("run", SEEDS)
async def test_backup_copies_are_spread_over_the_members(sim: Make, run: int) -> None:
    # Members join one after another, so their start times differ (the old rule sorted on them).
    c = await sim(1)
    await c.advance(60)
    await c.add()
    await c.advance(60)
    await c.add()
    assert len({m.node.member.started_at for m in c.live()}) == 3
    jobs: list[Any] = []
    for member in ("m0", "m1", "m2"):
        jobs += await c.schedule_many(member, 300, delay=3600)
    assert len(jobs) == 900
    assert await c.settle() < 60
    held = {m.member_id: 0 for m in c.live()}
    for job_id in jobs:
        for backup in c.backups_of(job_id):
            held[backup] += 1
    total = sum(held.values())
    print(f"backup copies per member: {held}")
    assert total == 900
    assert max(held.values()) <= 0.6 * total, held
    check(c).assert_ok()
