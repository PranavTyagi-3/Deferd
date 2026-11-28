"""Replication under member failures: takeover, re-replication, restarts, pauses, double
failures.
"""

import copy
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import uuid4

import pytest

from deferd.cluster.network.base import Sender
from deferd.config import Settings
from deferd.errors import DurabilityNotSatisfied
from deferd.metrics import SINGLE_COPY, TAKEOVERS, UNDER_REPLICATED
from deferd.replication.messages import Ack, Store
from tests.replication.harness import SimCluster, make_job

IDS = ["a", "b", "c", "d"]


@pytest.fixture
async def cluster() -> AsyncIterator[SimCluster]:
    c = SimCluster(IDS)
    await c.start()
    yield c
    await c.close()


def takeovers(c: SimCluster, mid: str, reason: str) -> float:
    return c.members[mid].metrics.counter(TAKEOVERS, {"reason": reason})


async def test_killed_owner_backup_adopts_and_picks_a_new_backup(cluster: SimCluster) -> None:
    jobs = await cluster.schedule_many("a", 20, delay=300)
    backups = {cluster.backups_of(j.id)[0] for j in jobs}
    await cluster.kill("a")
    await cluster.advance(20)  # dead after 15 s of silence
    for job in jobs:
        owners = cluster.owners_of(job.id)
        assert len(owners) == 1 and owners[0] in backups
    assert cluster.copy_problems() == []
    assert sum(takeovers(cluster, m, "failed") for m in backups) == 20
    # And they all still run, once.
    await cluster.advance(300)
    assert {j.id for j in jobs} <= cluster.recorder.finished
    assert cluster.recorder.duplicates() == 0


async def test_owner_killed_mid_job_reruns_on_the_backup(cluster: SimCluster) -> None:
    job = await cluster.schedule("a", delay=5, timeout=60)
    cluster.run_for = timedelta(seconds=30)
    cluster.members["a"].host.run_for = timedelta(seconds=30)
    await cluster.advance(7)  # running on a
    assert cluster.recorder.runs[job.id] == ["a"]
    await cluster.kill("a")
    await cluster.advance(60)
    assert job.id in cluster.recorder.finished
    assert len(cluster.recorder.runs[job.id]) == 2  # at-least-once: a duplicate, counted
    assert cluster.recorder.duplicates() == 1


async def test_killed_backup_owners_re_replicate(cluster: SimCluster) -> None:
    for mid in IDS:
        await cluster.schedule_many(mid, 10, delay=300)
    victim = "b"
    affected = [j for j in cluster.pending_jobs() if cluster.backups_of(j) == [victim]]
    owned = [j for j in cluster.pending_jobs() if cluster.owners_of(j) == [victim]]
    assert affected and owned
    await cluster.kill(victim)
    await cluster.advance(20)
    assert cluster.copy_problems() == []
    assert cluster.lost() == set()
    for sm in cluster.live():
        assert sm.metrics.gauge(UNDER_REPLICATED) in (None, 0)
    # Jobs it backed got new backups; jobs it owned were promoted, then got new backups.
    observed = sum(len(sm.metrics.observations(SINGLE_COPY)) for sm in cluster.live())
    assert observed == len(affected) + len(owned)


async def test_restarted_owner_jobs_taken_over_immediately(cluster: SimCluster) -> None:
    jobs = await cluster.schedule_many("a", 10, delay=300)
    await cluster.restart("a")
    await cluster.advance(3)  # well before any failure-detector timeout
    for job in jobs:
        owners = cluster.owners_of(job.id)
        assert len(owners) == 1 and owners[0] != "a"
    assert sum(takeovers(cluster, m, "restarted") for m in ("b", "c", "d")) == 10
    assert cluster.copy_problems() == []
    await cluster.advance(300)
    assert {j.id for j in jobs} <= cluster.recorder.finished


async def test_restarted_owners_late_messages_are_fenced(cluster: SimCluster) -> None:
    job = await cluster.schedule("a", delay=300)
    backup = cluster.backups_of(job.id)[0]
    old = cluster.members["a"]
    await cluster.restart("a")
    await cluster.advance(3)
    # A late STORE from the old incarnation is refused.
    svc = cluster.members[backup].service
    stale = Sender("a", old.member.incarnation)
    reply = await svc.on_store(stale, Store([job], uuid4()))
    assert isinstance(reply, Ack) and not reply.ok


async def test_paused_owner_taken_over_after_no_reply_timeout() -> None:
    # A failure detector that never declares death: only the no-reply rule can act.
    settings = Settings(app_name="default")
    c = SimCluster(IDS, dead_after=timedelta(hours=1), settings=settings)
    await c.start()
    try:
        job = await c.schedule("a", delay=10)
        backup = c.backups_of(job.id)[0]
        c.pause("a")
        # due 10 s, + takeover delay 30 s → first query; no reply for 2 min → take over.
        await c.advance(10 + 30 + 60)
        assert c.owners_of(job.id) == ["a"]  # still waiting
        await c.advance(80)
        assert takeovers(c, backup, "no reply") == 1
        assert job.id in c.recorder.finished  # overdue on adoption: ran at once
        assert c.recorder.runs[job.id] == [backup]
        # The owner wakes up: the TAKEOVER makes it let go, so it doesn't run the job too.
        c.resume("a")
        await c.advance(30)
        assert c.recorder.runs[job.id] == [backup]
        assert c.copy_problems() == []
    finally:
        await c.close()


async def test_owner_and_backup_killed_together_lose_their_jobs(cluster: SimCluster) -> None:
    for mid in IDS:
        await cluster.schedule_many(mid, 10, delay=300)
    doomed = {j for j in cluster.pending_jobs() if cluster.owners_of(j) == ["a"]}
    doomed |= {j for j in cluster.pending_jobs() if cluster.owners_of(j) == ["b"]}
    both = {j for j in doomed if set(cluster.owners_of(j) + cluster.backups_of(j)) == {"a", "b"}}
    await cluster.kill("a", "b")
    await cluster.advance(30)
    # Exactly the jobs whose every copy was on a or b are lost, and that is detectable.
    assert cluster.lost() == both
    assert cluster.copy_problems() == []
    await cluster.advance(300)
    assert cluster.lost() == both
    assert set(cluster.scheduled) - both <= cluster.recorder.finished


@pytest.mark.parametrize("victim", IDS)
async def test_copy_counts_restored_after_any_single_failure(victim: str) -> None:
    c = SimCluster(IDS, nodes={"a": "n1", "b": "n2", "c": "n1", "d": "n2"}, seed=7)
    await c.start()
    try:
        for mid in IDS:
            await c.schedule_many(mid, 15, delay=200, spread=100)
        await c.kill(victim)
        await c.advance(25)
        assert c.lost() == set()
        assert c.copy_problems() == []
        await c.advance(290)  # every job was due within 300 s
        assert c.pending_jobs() == {}
        assert set(c.scheduled) <= c.recorder.finished
        assert c.recorder.duplicates() == 0
    finally:
        await c.close()


async def test_no_backup_available_keeps_running_with_one_copy() -> None:
    c = SimCluster(["a", "b"])
    await c.start()
    try:
        jobs = await c.schedule_many("a", 5, delay=300)
        await c.kill("b")
        await c.advance(20)
        a = c.members["a"]
        assert a.metrics.gauge(UNDER_REPLICATED) == 5
        assert len(a.host.jobs) == 5
        # A new member joins: the jobs get their backup back.
        c.peers["e"] = c.peers["b"].__class__("e", "e:7946", node="node-e")
        for d in c.discoveries:
            d.publish(c.snapshot())
        await c.start("e")
        await c.advance(10)
        assert a.metrics.gauge(UNDER_REPLICATED) == 0
        for job in jobs:
            assert c.backups_of(job.id) == ["e"]
    finally:
        await c.close()


@pytest.mark.parametrize("seed", [11])
async def test_kill_one_member_on_a_faulty_network(seed: int) -> None:
    ids = ["a", "b", "c", "d", "e"]
    c = SimCluster(ids, seed=seed)
    await c.start()
    try:
        c.network.drop_rate = 0.1
        c.network.duplicate_rate = 0.2
        c.network.reorder_jitter = timedelta(milliseconds=200)
        for mid in ids:
            for _ in range(6):
                try:
                    await c.schedule(mid, delay=30 + 200 * c.rng.random())
                except DurabilityNotSatisfied:
                    pass  # refused, never kept with fewer copies
        await c.kill(ids[seed % 5])
        await c.advance(40)
        c.network.drop_rate = 0
        c.network.duplicate_rate = 0
        await c.advance(30)
        assert c.lost() == set()
        assert c.copy_problems() == []
        await c.advance(180)  # every job was due within 230 s
        assert c.pending_jobs() == {}
        assert set(c.scheduled) <= c.recorder.finished
    finally:
        await c.close()


async def test_a_stray_copy_is_deleted_when_it_checks_with_the_owner(cluster: SimCluster) -> None:
    job = await cluster.schedule("a", delay=10)
    backup = cluster.backups_of(job.id)[0]
    stray = next(m for m in IDS if m not in ("a", backup))
    a = cluster.members["a"]
    # As if a STORE reached ``stray`` but its ack and the DISCARD were both lost.
    sender = Sender("a", a.member.incarnation)
    svc = cluster.members[stray].service
    await svc.on_store(sender, Store([copy.copy(job)], uuid4()))
    await cluster.advance(45)  # due + takeover delay: it asks a, hears "released"
    assert cluster.members[stray].service.backups.get(job.id) is None
    assert cluster.recorder.runs[job.id] == ["a"]
    assert takeovers(cluster, stray, "owner lost the job") == 0


async def test_owner_that_forgot_a_job_loses_it_to_the_backup_loudly(
    cluster: SimCluster, caplog: pytest.LogCaptureFixture
) -> None:
    a = cluster.members["a"]
    orphan = make_job(cluster.clock.now(), cluster.rng, delay=timedelta(seconds=10))
    # A copy a's current incarnation never heard of (a bug, or a lost message).
    svc = cluster.members["b"].service
    await svc.on_store(Sender("a", a.member.incarnation), Store([orphan], uuid4()))
    cluster.scheduled[orphan.id] = orphan
    await cluster.advance(45)
    assert takeovers(cluster, "b", "owner lost the job") == 1
    assert any("doesn't know job" in r.getMessage() for r in caplog.records)
    await cluster.advance(5)
    assert cluster.recorder.runs[orphan.id] == ["b"]
