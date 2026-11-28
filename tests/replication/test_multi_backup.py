"""Jobs with several backups: placement, partial acknowledgement, takeover by rank."""

import pytest

from deferd.cluster.network.base import Sender
from deferd.errors import DurabilityNotSatisfied
from deferd.jobs.durability import Durability
from deferd.metrics import ACCEPTED_WITHOUT_BACKUP
from deferd.replication.messages import Takeover
from deferd.replication.owner import snapshot
from tests.replication.harness import SimCluster

TWO = Durability(replicas=2)


async def test_two_backups_on_two_other_nodes() -> None:
    c = SimCluster(["a", "b", "c", "d"])
    await c.start()
    try:
        job = await c.schedule("a", delay=100, durability=TWO)
        backups = c.backups_of(job.id)
        assert len(backups) == 2 and "a" not in backups
        assert len({c.peers[member].node for member in backups}) == 2
        assert c.copy_problems() == []
    finally:
        await c.close()


async def test_min_replicas_accepts_one_backup_and_adds_the_second_later() -> None:
    c = SimCluster(["a", "b", "c"])
    await c.start("a", "b")
    try:
        job = await c.schedule("a", delay=100, durability=Durability(replicas=2, min_replicas=1))
        assert c.backups_of(job.id) == ["b"]
        assert c.members["a"].service.under_replicated == 1
        await c.start("c")
        await c.advance(10)
        assert sorted(c.backups_of(job.id)) == ["b", "c"]
        assert c.members["a"].service.under_replicated == 0
    finally:
        await c.close()


async def test_min_replicas_zero_accepts_a_job_without_a_backup() -> None:
    c = SimCluster(["solo"])
    await c.start()
    try:
        job = await c.schedule("solo", delay=10, durability=Durability(replicas=1, min_replicas=0))
        assert c.members["solo"].metrics.counter(ACCEPTED_WITHOUT_BACKUP) == 1
        await c.advance(20)
        assert c.recorder.runs[job.id] == ["solo"]
    finally:
        await c.close()


async def test_default_durability_still_refuses_a_single_member() -> None:
    c = SimCluster(["solo"])
    await c.start()
    try:
        with pytest.raises(DurabilityNotSatisfied):
            await c.schedule("solo", delay=10)
    finally:
        await c.close()


async def test_owner_dies_one_backup_takes_over_and_the_second_backup_is_restored() -> None:
    c = SimCluster(["a", "b", "c", "d"])
    await c.start()
    try:
        job = await c.schedule("a", delay=100, durability=TWO)
        await c.kill("a")
        await c.advance(40)
        assert len(c.owners_of(job.id)) == 1
        assert len(c.backups_of(job.id)) == 2
        assert c.copy_problems() == []
        await c.advance(100)
        assert len(c.recorder.runs[job.id]) == 1
    finally:
        await c.close()


async def test_owner_and_first_backup_die_the_second_backup_takes_over() -> None:
    c = SimCluster(["a", "b", "c", "d"])
    await c.start()
    try:
        job = await c.schedule("a", delay=10, durability=TWO)
        first, second = c.members["a"].service.backups_of(job.id)
        await c.kill("a", first)
        await c.advance(60)
        assert c.recorder.runs[job.id] == [second]
    finally:
        await c.close()


async def test_leaving_owner_hands_the_job_to_a_backup() -> None:
    c = SimCluster(["a", "b", "c", "d"])
    await c.start()
    try:
        job = await c.schedule("a", delay=100, durability=TWO)
        await c.leave("a")
        await c.advance(10)
        assert len(c.owners_of(job.id)) == 1
        assert c.copy_problems() == []
        await c.advance(100)
        assert len(c.recorder.runs[job.id]) == 1
    finally:
        await c.close()


async def test_too_few_acknowledgements_fail_and_leave_no_copy() -> None:
    c = SimCluster(["a", "b"])
    await c.start()
    try:
        with pytest.raises(DurabilityNotSatisfied, match="2 backup"):
            await c.schedule("a", delay=100, durability=Durability(replicas=2, min_replicas=2))
        await c.advance(30)
        assert all(len(sm.service.backups) == 0 for sm in c.live())
    finally:
        await c.close()


async def test_two_owners_at_the_same_version_settle_on_the_lower_member_id() -> None:
    # Two backups took the same job over (the first TAKEOVER was lost), so both own it at the
    # same version. The one with the lower member id keeps it and tells the other.
    c = SimCluster(["a", "b", "c"])
    await c.start()
    try:
        job = await c.schedule("a", delay=600)
        a, b = c.members["a"], c.members["b"]
        mine = a.host.jobs[job.id]
        twin = snapshot(mine)
        twin.owner_member = "b"
        b.host.jobs[job.id] = twin
        takeover = Takeover([job.id], [mine.version])

        # b hears from a: a has the lower id, so b lets go.
        await b.service.on_takeover(Sender("a", a.member.incarnation), takeover)
        assert job.id not in b.host.jobs

        # a hears from b: a keeps the job and answers b, which then lets go.
        b.host.jobs[job.id] = twin
        await a.service.on_takeover(Sender("b", b.member.incarnation), takeover)
        assert job.id in a.host.jobs
        await c.advance(1)
        assert job.id not in b.host.jobs
    finally:
        await c.close()
