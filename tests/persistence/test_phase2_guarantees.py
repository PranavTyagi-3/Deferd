"""The persistence guarantees, in full-node simulation with one MemoryStore shared by all members:
PERSISTED and DURABLE jobs survive crashes at random moments, a DURABLE job needs no backup to
be accepted, a backup and a recovering member never both own a job, and an unsafe store is
refused at startup.
"""

import random
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest

from deferd.errors import ConfigurationError
from deferd.jobs.durability import Durability
from deferd.jobs.job import is_final
from deferd.stores.base import Safety, StoreGuarantees
from deferd.stores.memory import MemoryStore
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim import faults as f
from deferd.testing.sim.harness import HandlerOptions

pytestmark = pytest.mark.timeout(120)

HANDLERS = (
    HandlerOptions("p", durability=Durability.PERSISTED),
    HandlerOptions("d", durability=Durability.DURABLE),
)
SEEDS = range(4)

type Make = Callable[..., Awaitable[SimCluster]]


@pytest.fixture
async def sim(rng: random.Random) -> AsyncIterator[Make]:
    """Builds (and starts) clusters seeded from the test's ``rng``; closes them afterwards."""
    made: list[SimCluster] = []

    async def make(members: int = 3, **kw: Any) -> SimCluster:
        kw.setdefault("handlers", HANDLERS)
        kw.setdefault("store", MemoryStore())
        kw.setdefault("recovery_interval", timedelta(seconds=5))
        cluster = SimCluster(members, seed=rng.getrandbits(32), **kw)
        made.append(cluster)
        await cluster.start()
        return cluster

    yield make
    for cluster in made:
        await cluster.close()


def succeeded_runs(c: SimCluster, job_id: UUID) -> int:
    return sum(1 for run in c.recorder.runs_of(job_id) if run.outcome == "succeeded")


def single_owner_in_store(c: SimCluster, job_ids: list[UUID]) -> None:
    """Every job has one owner in memory, and the store names that member as its owner."""
    for job_id in job_ids:
        [owner] = c.owners_of(job_id)
        assert c.store.jobs[job_id].owner_member == owner, job_id


# 1. Crashes at random moments


@pytest.mark.parametrize("run", SEEDS)
async def test_random_crashes_lose_no_persisted_or_durable_job(sim: Make, run: int) -> None:
    c = await sim(3)
    jobs: list[UUID] = []
    for handler in ("p", "d"):
        jobs += await f.workload(
            c, 10, delay=(10, 240), handler=handler, payload={"work": 15}
        )  # 60 jobs; handlers take 15 s, so some are running at every crash
    assert len(jobs) == 60

    for _ in range(6):
        await c.advance(c.rng.uniform(1, 40))
        victim = f.random_member(c)
        if c.rng.random() < 0.5:
            await c.restart(victim)
        else:
            await c.kill(victim)
            await c.advance(c.rng.uniform(0, 20))
            await c.add()  # the replacement pod
        # A few new jobs right before the next crash: their store writes are still queued.
        jobs += await f.workload(
            c, 2, delay=(5, 120), handler=c.rng.choice("pd"), members=[f.random_member(c)]
        )

    await c.advance(400)  # every job is due and recovered by now
    await c.settle()
    await c.advance(100)
    await c.settle()
    report = check(c, stuck_after=timedelta(minutes=3))
    report.assert_ok()  # duplicates are allowed (at least once), losses are not
    assert report.finished == len(jobs) == sum(report.committed.values()), report.summary()
    assert all(c.store.jobs[j].state.value == "succeeded" for j in jobs)
    print(report.summary())


# 2. DURABLE with no backup available


async def test_durable_job_is_accepted_without_a_backup_and_gets_one_later(sim: Make) -> None:
    c = await sim(1)
    job_id = await c.schedule("m0", "d", delay=60)
    assert job_id is not None  # the store write is the commit point
    assert job_id in c.store.jobs
    assert c.backups_of(job_id) == []
    assert c.member("m0").node.replication.under_replicated > 0

    await c.add()
    assert await c.settle() < 60
    assert len(c.backups_of(job_id)) == 1
    assert c.member("m0").node.replication.under_replicated == 0

    await c.advance(80)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    check(c).assert_ok(max_duplicates=0)


async def test_durable_job_runs_with_no_backup(sim: Make) -> None:
    c = await sim(1)
    job_id = await c.schedule("m0", "d", delay=20)
    assert job_id is not None
    await c.advance(30)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    assert c.store.jobs[job_id].state.value == "succeeded"
    check(c).assert_ok(max_duplicates=0)


# 3. A backup and a recovering member race for a DURABLE job


@pytest.mark.parametrize("run", SEEDS)
async def test_backup_and_recovery_never_both_own_a_durable_job(sim: Make, run: int) -> None:
    c = await sim(4, recovery_interval=timedelta(seconds=1))
    jobs = await c.schedule_many("m0", 12, "d", delay=lambda i: 150 + i)
    assert await c.settle() < 30
    assert len(jobs) == 12 and all(c.backups_of(j) for j in jobs)

    # The owner dies, and at the same moment another member restarts: its cold recovery claims
    # orphans while the backups (membership event) claim the same jobs.
    other = f.random_member(c, exclude=["m0"])
    await c.kill("m0")
    await c.restart(other)
    for _ in range(40):  # check the invariant all through the takeover, not only at the end
        await c.advance(1)
        for job_id in jobs:
            assert len(c.owners_of(job_id)) <= 1, f"two owners of {job_id} (seed {c.seed})"
    assert await c.settle() < 120
    single_owner_in_store(c, jobs)
    check(c).assert_ok()

    await c.advance(300)
    await c.settle()
    report = check(c)
    report.assert_ok(max_duplicates=0)  # nothing was running when the owner died
    assert report.finished == 12, report.summary()
    assert all(succeeded_runs(c, job_id) == 1 for job_id in jobs)
    assert all(is_final(c.store.jobs[job_id].state) for job_id in jobs)
    print(report.summary())


# 4. Startup refuses an unsafe store


class UnsafeStore:
    """A MemoryStore that says its configuration can lose jobs."""

    def __init__(self) -> None:
        self.inner = MemoryStore()

    @property
    def jobs(self) -> dict[UUID, Any]:
        return self.inner.jobs

    def guarantees(self) -> StoreGuarantees:
        return StoreGuarantees(False, Safety.UNSAFE, ("no persistence configured",))

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


async def test_an_unsafe_store_is_refused_at_startup(sim: Make) -> None:
    with pytest.raises(ConfigurationError, match="allow_unsafe_store") as refused:
        await sim(1, store=UnsafeStore())
    assert "no persistence configured" in str(refused.value)


async def test_an_unsafe_store_is_used_when_allowed(sim: Make) -> None:
    c = await sim(1, store=UnsafeStore(), allow_unsafe_store=True)
    job_id = await c.schedule("m0", "p", delay=10)
    assert job_id is not None and job_id in c.store.jobs
    await c.advance(20)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
