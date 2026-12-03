"""The backup side refuses copies when its bytes or the container's memory run out."""

import random
from datetime import timedelta
from uuid import uuid4

import pytest

from deferd import memory
from deferd.cluster.network.base import Sender
from deferd.config import Settings
from deferd.jobs.job import Job, JobState
from deferd.jobs.payload import encode_payload
from deferd.replication.backup import BackupStore
from deferd.replication.messages import Ack, Started, Store
from deferd.testing import FakeClock
from tests.replication.harness import SimCluster, make_job

OVERHEAD = 1000
A = ("a", uuid4())
SENDER = Sender("a", A[1])


def make_jobs(clock: FakeClock, n: int, pad: int = 0) -> list[Job]:
    rng = random.Random(5)
    out = []
    for i in range(n):
        job = make_job(clock.now(), rng)
        job.payload = {"i": i, "pad": "x" * pad}
        out.append(job)
    return out


def size_of(job: Job, overhead: int = OVERHEAD) -> int:
    return len(encode_payload(job.payload)) + overhead


def make_store(clock: FakeClock, overhead: int) -> BackupStore:
    return BackupStore(
        clock, timedelta(seconds=30), timedelta(seconds=5), timedelta(minutes=10), overhead
    )


async def one_member(**settings) -> SimCluster:
    settings.setdefault("backup_overhead_bytes", OVERHEAD)
    cluster = SimCluster(["m"], settings=Settings(app_name="default", **settings))
    await cluster.start()
    return cluster


# Byte tracking


def test_bytes_follow_stores_and_removals() -> None:
    clock = FakeClock()
    store = make_store(clock, 7)
    a, b, c, d = make_jobs(clock, 4, pad=100)
    for job in (a, b, c, d):
        store.apply(A, job, store=True)
    total = sum(size_of(j, 7) for j in (a, b, c, d))
    assert store.bytes == total
    # a duplicate and a state change don't change the total
    store.apply(A, a, store=True)
    running = a.copy()
    running.transition(JobState.RUNNING, now=clock.now())
    store.apply(A, running, store=False, lease_until=clock.now())
    assert store.bytes == total
    store.complete("a", a.id)
    held = store.get(b.id)
    assert held is not None and held.store_id is None
    store.remove(b.id, tombstone=False)
    assert store.bytes == size_of(c, 7) + size_of(d, 7)
    taken = store.take_owner("a")
    assert len(taken) == 2
    assert store.bytes == 0 and len(store) == 0
    store.remove(c.id)  # already gone: nothing to subtract
    assert store.bytes == 0


def test_discard_subtracts_the_bytes() -> None:
    clock = FakeClock()
    store = make_store(clock, 7)
    a, b = make_jobs(clock, 2)
    sid = uuid4()
    store.apply(A, a, store=True, store_id=sid)
    store.apply(A, b, store=True, store_id=uuid4())
    store.discard("a", sid, [a.id, b.id])  # b was placed by another STORE: stays
    assert store.bytes == size_of(b, 7)


def test_a_final_snapshot_removes_the_copy_and_its_bytes() -> None:
    clock = FakeClock()
    store = make_store(clock, 7)
    [job] = make_jobs(clock, 1)
    store.apply(A, job, store=True)
    done = job.copy()
    done.transition(JobState.RUNNING, now=clock.now())
    done.transition(JobState.SUCCEEDED, now=clock.now())
    assert store.apply(A, done, store=False) == "removed"
    assert store.bytes == 0


# on_store


async def test_store_is_refused_over_max_backup_bytes() -> None:
    cluster = await one_member(max_backup_bytes=3 * 1100)
    try:
        service = cluster.members["m"].service
        batch = make_jobs(cluster.clock, 4)
        assert await service.on_store(SENDER, Store(batch[:2], uuid4())) == Ack()
        assert service.backups.bytes == sum(size_of(j) for j in batch[:2])
        refused = await service.on_store(SENDER, Store(batch[2:], uuid4()))
        assert refused == Ack(ok=False, reason="backup bytes full")
        assert len(service.backups) == 2
        assert (await service.on_store(SENDER, Store(batch[2:3], uuid4()))).ok
        assert service.backups.bytes == sum(size_of(j) for j in batch[:3])
        assert cluster.members["m"].metrics.gauge("deferd_backup_bytes") == service.backups.bytes
    finally:
        await cluster.close()


async def test_removing_copies_makes_room_again() -> None:
    cluster = await one_member(max_backup_bytes=2 * 1100)
    try:
        service = cluster.members["m"].service
        batch = make_jobs(cluster.clock, 3)
        assert (await service.on_store(SENDER, Store(batch[:2], uuid4()))).ok
        assert not (await service.on_store(SENDER, Store(batch[2:], uuid4()))).ok
        service.backups.complete("a", batch[0].id)
        assert (await service.on_store(SENDER, Store(batch[2:], uuid4()))).ok
    finally:
        await cluster.close()


async def test_a_resent_store_is_not_counted_twice() -> None:
    cluster = await one_member(max_backup_bytes=2 * 1100)
    try:
        service = cluster.members["m"].service
        batch = make_jobs(cluster.clock, 2)
        assert (await service.on_store(SENDER, Store(batch, uuid4()))).ok
        assert (await service.on_store(SENDER, Store(batch, uuid4()))).ok
        assert service.backups.bytes == sum(size_of(j) for j in batch)
    finally:
        await cluster.close()


async def test_store_is_refused_when_memory_is_high(monkeypatch: pytest.MonkeyPatch) -> None:
    cluster = await one_member()
    try:
        service = cluster.members["m"].service
        state = {"used": 700}
        monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: 1000)
        monkeypatch.setattr(memory, "memory_used", lambda root=memory.CGROUP: state["used"])
        batch = make_jobs(cluster.clock, 2)
        assert (await service.on_store(SENDER, Store(batch[:1], uuid4()))).ok
        state["used"] = 900
        await cluster.advance(2)  # the reading is cached for a second
        reply = await service.on_store(SENDER, Store(batch[1:], uuid4()))
        assert reply == Ack(ok=False, reason="memory nearly full")
        state["used"] = 500
        await cluster.advance(2)
        assert (await service.on_store(SENDER, Store(batch[1:], uuid4()))).ok
    finally:
        await cluster.close()


async def test_state_changes_are_not_refused_when_memory_is_high(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = await one_member()
    try:
        service = cluster.members["m"].service
        [job] = make_jobs(cluster.clock, 1)
        assert (await service.on_store(SENDER, Store([job], uuid4()))).ok
        monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: 1000)
        monkeypatch.setattr(memory, "memory_used", lambda root=memory.CGROUP: 990)
        await cluster.advance(2)
        running = job.copy()
        running.transition(JobState.RUNNING, now=cluster.clock.now())
        reply = await service.on_started(SENDER, Started([running], [cluster.clock.now()]))
        assert reply == Ack()
    finally:
        await cluster.close()


# The automatic default


@pytest.mark.parametrize(
    ("limit", "expected"),
    [(None, 512 * 1024 * 1024), (1000 * 1024 * 1024, 400 * 1024 * 1024)],
)
async def test_default_max_backup_bytes(
    monkeypatch: pytest.MonkeyPatch, limit: int | None, expected: int
) -> None:
    monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: limit)
    cluster = await one_member()
    try:
        assert cluster.members["m"].service.max_backup_bytes == expected
    finally:
        await cluster.close()


async def test_an_explicit_max_backup_bytes_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: 1000)
    cluster = await one_member(max_backup_bytes=12345)
    try:
        assert cluster.members["m"].service.max_backup_bytes == 12345
    finally:
        await cluster.close()
