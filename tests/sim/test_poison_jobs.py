"""A job that kills every pod it runs on, in full-node simulation.

Its owner dying mid-run uses up the attempt, so the job moves to the next pod only after its
retry backoff, and is dead after max_attempts instead of taking down the whole cluster.
"""

import itertools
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


@pytest.mark.parametrize("run", SEEDS)
async def test_a_job_that_kills_its_pod_stops_after_max_attempts(sim: Make, run: int) -> None:
    c = await sim(5)
    owner = f.random_member(c)
    poison = await c.schedule(owner, payload={"crash": True, "work": 2}, delay=10)
    healthy = await c.schedule_many(owner, 5, delay=300)
    assert poison is not None
    await c.advance(600)

    runs = c.recorder.runs_of(poison)
    assert [r.attempt for r in runs] == [1, 2, 3]  # max_attempts is 3
    assert all(r.outcome == "interrupted" for r in runs)
    assert len({r.member for r in runs}) == 3  # it took down three pods, not all five
    for prev, nxt in itertools.pairwise(runs):
        # never straight away: at least the retry backoff (5 s base, -10% jitter) in between
        assert (nxt.started_at - prev.started_at).total_seconds() >= 4.5
    [final] = c.recorder.finals[poison]
    assert final.state == "dead"

    report = check(c)
    report.assert_ok(allow_destroyed=True)
    assert all(c.recorder.is_final(j) for j in healthy), report.summary()
    print(report.summary())
