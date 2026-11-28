"""Graceful handoff and rolling deploys."""

from collections.abc import AsyncIterator
from datetime import timedelta

import pytest

from deferd.cluster.discovery.base import Peer
from deferd.jobs.durability import Durability
from deferd.metrics import HANDOFF_FAILED
from deferd.replication.handoff import HandoffReport
from tests.replication.harness import SimCluster

IDS = ["a", "b", "c", "d"]


@pytest.fixture
async def cluster() -> AsyncIterator[SimCluster]:
    c = SimCluster(IDS)
    await c.start()
    yield c
    await c.close()


async def test_hand_off_loses_nothing_including_memory_jobs(cluster: SimCluster) -> None:
    replicated = await cluster.schedule_many("a", 20, delay=120, spread=60)
    memory = await cluster.schedule_many("a", 10, delay=120, durability=Durability.MEMORY)
    for mid in ("b", "c", "d"):
        await cluster.schedule_many(mid, 10, delay=120)
    backed_by_a = len(cluster.members["a"].service.backups)
    assert backed_by_a > 0

    report = await cluster.leave("a")
    assert isinstance(report, HandoffReport)
    assert report.handed_off == 30
    assert report.memory_jobs == 10
    assert report.readopted == 0
    # The owners see "a" leaving and DISCARD their copies there themselves; "a" releases
    # whatever is left. Either way it ends up holding none.
    assert report.backups_released <= backed_by_a
    assert len(cluster.members["a"].service.backups) == 0

    await cluster.advance(5)
    assert cluster.lost() == set()
    assert cluster.copy_problems() == []
    for job in memory:
        assert len(cluster.owners_of(job.id)) == 1
        assert cluster.backups_of(job.id) == []
    for job in replicated:
        assert cluster.owners_of(job.id)[0] != "a"
    await cluster.advance(200)
    assert set(cluster.scheduled) <= cluster.recorder.finished
    assert cluster.recorder.duplicates() == 0


async def test_running_jobs_finish_on_the_leaving_member(cluster: SimCluster) -> None:
    for sm in cluster.members.values():
        sm.host.run_for = timedelta(seconds=10)
    job = await cluster.schedule("a", delay=2, timeout=60)
    await cluster.advance(4)
    assert job.id in cluster.members["a"].host.active
    report = await cluster.leave("a", grace=30)
    assert report.still_running == 1
    assert job.id in cluster.recorder.finished
    assert cluster.recorder.runs[job.id] == ["a"]
    await cluster.advance(60)
    assert cluster.recorder.duplicates() == 0
    assert cluster.copy_problems() == []


async def test_rolling_deploy_loses_nothing_and_runs_nothing_twice() -> None:
    c = SimCluster(IDS, seed=3)
    await c.start()
    try:
        for mid in IDS:
            await c.schedule_many(mid, 15, delay=60, spread=240)
            await c.schedule_many(mid, 5, delay=60, spread=240, durability=Durability.MEMORY)
        for i, old in enumerate(IDS):
            new = f"{old}2"
            c.peers[new] = Peer(new, f"{new}:7946", node=f"node-{new}")
            for d in c.discoveries:
                d.publish(c.snapshot())
            await c.start(new)  # ready before the old one goes
            report = await c.leave(old)
            assert report.readopted == 0
            await c.advance(5)
            assert c.lost() == set(), f"after replacing {old} (step {i})"
            assert c.copy_problems() == []
        await c.advance(400)
        assert set(c.scheduled) <= c.recorder.finished
        assert c.recorder.duplicates() == 0
    finally:
        await c.close()


async def test_handoff_is_batched_and_fast(cluster: SimCluster) -> None:
    await cluster.schedule_many("a", 1500, delay=600)
    start = cluster.clock.now()
    sm = cluster.members["a"]
    await cluster.run(sm.membership.announce_leaving())
    report = await cluster.run(sm.service.hand_off(cluster.clock.now() + timedelta(seconds=30)))
    assert report.handed_off == 1500
    assert cluster.clock.now() - start < timedelta(seconds=2)
    await cluster.advance(10)  # new backups chosen (rate-limited at 200 jobs/s)
    assert cluster.lost() == set()


async def test_unreachable_target_falls_back_to_another_member(cluster: SimCluster) -> None:
    jobs = await cluster.schedule_many("a", 10, delay=120, durability=Durability.MEMORY)
    # MEMORY jobs go to the selector's first choice; make every other member but d unreachable.
    cluster.network.block("a", "b")
    cluster.network.block("a", "c")
    report = await cluster.leave("a")
    assert report.handed_off == 10 and report.readopted == 0
    for job in jobs:
        assert cluster.owners_of(job.id) == ["d"]


async def test_nobody_to_hand_off_to_keeps_the_jobs_and_counts_them() -> None:
    c = SimCluster(["a", "b"])
    await c.start()
    try:
        jobs = await c.schedule_many("a", 5, delay=120)
        memory = await c.schedule_many("a", 3, delay=120, durability=Durability.MEMORY)
        await c.run(c.members["b"].membership.announce_leaving())  # b is leaving too
        await c.advance(1)
        a = c.members["a"]
        await c.run(a.membership.announce_leaving())
        report = await c.run(a.service.hand_off(c.clock.now() + timedelta(seconds=10)))
        assert report.handed_off == 0
        assert report.readopted == 8
        assert a.metrics.counter(HANDOFF_FAILED) == 8
        # Never dropped silently: still owned here (and b still holds the REPLICATED copies).
        assert {j.id for j in jobs + memory} <= set(a.host.jobs)
    finally:
        await c.close()
