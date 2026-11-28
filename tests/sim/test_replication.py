"""Replication across simulated members: placement, commit point, state pushes, network faults.

Real Membership and ReplicationService over a SimNetwork, a fake JobHost per member, one
FakeClock.
"""

from collections.abc import AsyncIterator
from datetime import timedelta

import pytest

from deferd.errors import DurabilityNotSatisfied
from deferd.jobs.durability import Durability
from deferd.metrics import UNDER_REPLICATED, WEAKLY_PLACED
from tests.replication.harness import SimCluster


@pytest.fixture
async def abc() -> AsyncIterator[SimCluster]:
    # a and b share a node; c is alone on its own.
    c = SimCluster(["a", "b", "c"], nodes={"a": "n1", "b": "n1", "c": "n2"})
    await c.start()
    yield c
    await c.close()


async def test_every_pending_job_has_one_backup_on_another_member(abc: SimCluster) -> None:
    for mid in ("a", "b", "c"):
        await abc.schedule_many(mid, 10, delay=120)
    assert abc.copy_problems() == []
    assert len(abc.pending_jobs()) == 30


async def test_backup_prefers_a_different_node(abc: SimCluster) -> None:
    jobs = await abc.schedule_many("a", 5, delay=120)
    for job in jobs:
        assert abc.backups_of(job.id) == ["c"]
    jobs = await abc.schedule_many("c", 5, delay=120)
    for job in jobs:
        assert abc.backups_of(job.id)[0] in ("a", "b")
    assert abc.members["a"].metrics.counter(WEAKLY_PLACED) == 0
    assert abc.members["c"].metrics.counter(WEAKLY_PLACED) == 0


async def test_all_members_on_one_node_are_weakly_placed() -> None:
    c = SimCluster(["a", "b", "c"], nodes={"a": "n1", "b": "n1", "c": "n1"})
    await c.start()
    try:
        await c.schedule_many("a", 4, delay=120)
        assert c.copy_problems() == []
        assert c.members["a"].metrics.counter(WEAKLY_PLACED) == 4
    finally:
        await c.close()


async def test_no_eligible_backup_refuses_replicated_jobs() -> None:
    c = SimCluster(["solo"])
    await c.start()
    try:
        with pytest.raises(DurabilityNotSatisfied, match='default_durability="memory"'):
            await c.schedule("solo")
        assert c.members["solo"].host.jobs == {}
        # MEMORY jobs need no backup.
        await c.schedule("solo", durability=Durability.MEMORY)
        assert len(c.members["solo"].host.jobs) == 1
    finally:
        await c.close()


async def test_unreachable_backup_falls_back_to_the_next_candidate(abc: SimCluster) -> None:
    abc.network.block("a", "c")  # c is a's preferred backup (other node), but unreachable
    job = await abc.schedule("a", delay=120)
    assert abc.backups_of(job.id) == ["b"]


async def test_jobs_run_once_and_backups_drop_their_copies(abc: SimCluster) -> None:
    jobs = await abc.schedule_many("a", 10, delay=5, spread=10)
    await abc.advance(30)
    assert {j.id for j in jobs} <= abc.recorder.finished
    assert abc.recorder.duplicates() == 0
    assert all(len(sm.service.backups) == 0 for sm in abc.live())
    assert abc.members["a"].service.replicator.backups == {}


async def test_backup_follows_every_state_change(abc: SimCluster) -> None:
    job = await abc.schedule("a", delay=5, timeout=30)
    c = abc.members["c"].service.backups
    held = c.get(job.id)
    assert held is not None and held.job.state.value == "pending"
    await abc.advance(6)  # due, picked up by the 1 s tick, running for 1 s
    a_job = abc.members["a"].host.jobs.get(job.id)
    copy = c.get(job.id)
    if a_job is not None:  # still running
        assert copy is not None and copy.job.version == a_job.version
    await abc.advance(5)
    assert c.get(job.id) is None
    assert job.id in abc.recorder.finished


@pytest.mark.parametrize("seed", [1, 2])
async def test_faulty_network_never_leaves_a_wrong_state(seed: int) -> None:
    c = SimCluster(["a", "b", "c", "d"], seed=seed, run_for=timedelta(seconds=2))
    await c.start()
    try:
        c.network.drop_rate = 0.2
        c.network.duplicate_rate = 0.3
        c.network.reorder_jitter = timedelta(milliseconds=300)
        committed = 0
        for mid in ("a", "b", "c", "d"):
            for _ in range(8):
                try:
                    await c.schedule(mid, delay=5 + 40 * c.rng.random())
                    committed += 1
                except DurabilityNotSatisfied:
                    pass  # every candidate's STORE (or ack) was dropped: refused, not kept
        assert committed >= 25
        # Mid-way: every copy a backup holds is never newer than the owner's job.
        await c.advance(20)
        for sm in c.live():
            for copy in sm.service.backups.all():
                owners = c.owners_of(copy.job.id)
                if owners:
                    owned = c.members[owners[0]].host.jobs[copy.job.id]
                    assert copy.job.version <= owned.version
        c.network.drop_rate = 0
        c.network.duplicate_rate = 0
        await c.advance(120)
        assert c.lost() == set()
        assert c.pending_jobs() == {}
        assert c.copy_problems() == []
        for sm in c.live():
            assert sm.metrics.gauge(UNDER_REPLICATED) in (None, 0)
    finally:
        await c.close()
