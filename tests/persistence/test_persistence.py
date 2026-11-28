"""PERSISTED and DURABLE jobs in full-node simulation, with one MemoryStore shared by all members.

The store is the commit point and the arbiter: the owner of a persisted job is the store's
owner, a dead owner's jobs are claimed from the store, and a pod whose write is refused lets go.
"""

import logging
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from deferd.errors import ConfigurationError, DurabilityNotSatisfied
from deferd.jobs.durability import Durability
from deferd.jobs.job import JobState
from deferd.metrics import STORE_CLAIMED, STORE_PENDING_WRITES, STORE_UP
from deferd.node import redact_url
from deferd.stores.base import AppRecord
from deferd.stores.memory import MemoryStore
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim.harness import HandlerOptions

pytestmark = pytest.mark.timeout(60)

HANDLERS = (
    HandlerOptions("p", durability=Durability.PERSISTED),
    HandlerOptions("d", durability=Durability.DURABLE),
    HandlerOptions("h", durability=Durability.REPLICATED),
    HandlerOptions("m", durability=Durability.MEMORY),
)
RECOVERY = timedelta(seconds=5)


class FlakyStore:
    """A MemoryStore whose calls raise while `down` is set."""

    def __init__(self) -> None:
        self.inner = MemoryStore()
        self.down = False

    @property
    def jobs(self) -> dict[UUID, Any]:
        return self.inner.jobs

    def guarantees(self) -> Any:
        return self.inner.guarantees()

    def __getattr__(self, name: str) -> Any:
        method = getattr(self.inner, name)

        async def call(*args: Any, **kwargs: Any) -> Any:
            if self.down:
                raise ConnectionError("the store is down")
            return await method(*args, **kwargs)

        return call


type Make = Callable[..., Awaitable[SimCluster]]


@pytest.fixture
async def sim(rng: random.Random) -> AsyncIterator[Make]:
    """Builds (and starts) clusters seeded from the test's ``rng``; closes them afterwards."""
    made: list[SimCluster] = []

    async def make(members: int = 3, **kw: Any) -> SimCluster:
        kw.setdefault("handlers", HANDLERS)
        kw.setdefault("store", MemoryStore())
        kw.setdefault("recovery_interval", RECOVERY)
        cluster = SimCluster(members, seed=rng.getrandbits(32), **kw)
        made.append(cluster)
        await cluster.start()
        return cluster

    yield make
    for cluster in made:
        await cluster.close()


def succeeded_runs(c: SimCluster, job_id: UUID) -> int:
    return sum(1 for run in c.recorder.runs_of(job_id) if run.outcome == "succeeded")


async def test_persisted_job_is_stored_runs_once_and_is_cleaned_up(sim: Make) -> None:
    c = await sim(
        3, finished_retention=timedelta(minutes=10), cleanup_interval=timedelta(minutes=1)
    )
    job_id = await c.schedule("m0", "p", delay=30)
    assert job_id is not None
    stored = c.store.jobs[job_id]
    assert stored.owner_member == "m0" and stored.state == JobState.PENDING

    await c.advance(40)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    assert c.store.jobs[job_id].state == JobState.SUCCEEDED

    await c.advance(15 * 60)  # finished_retention passes, then the cleanup loop runs
    assert job_id not in c.store.jobs
    check(c).assert_ok(max_duplicates=0)


async def test_store_down_refuses_new_jobs_and_queues_writes(sim: Make) -> None:
    store = FlakyStore()
    c = await sim(3, store=store)
    job_id = await c.schedule("m0", "p", delay=30)
    assert job_id is not None

    store.down = True
    engine = c.member("m0").node.engine
    with pytest.raises(DurabilityNotSatisfied, match="store is unavailable"):
        await c.run(engine.schedule("p", {}, delay=timedelta(seconds=5)))

    await c.advance(40)  # the job runs while the store is down
    owner = c.member("m0")
    assert succeeded_runs(c, job_id) == 1
    assert (owner.metrics.gauge(STORE_PENDING_WRITES) or 0) > 0
    assert owner.metrics.gauge(STORE_UP) == 0
    assert owner.node.ready() == (True, "ready (store unreachable)")
    assert store.jobs[job_id].state == JobState.PENDING

    store.down = False
    await c.advance(30)
    await c.settle()
    assert owner.metrics.gauge(STORE_PENDING_WRITES) == 0
    assert owner.metrics.gauge(STORE_UP) == 1
    assert store.jobs[job_id].state == JobState.SUCCEEDED
    assert succeeded_runs(c, job_id) == 1
    check(c).assert_ok(max_duplicates=0)


async def test_another_member_claims_the_jobs_of_a_killed_owner(sim: Make) -> None:
    c = await sim(3)
    job_id = await c.schedule("m0", "p", delay=60)
    assert job_id is not None

    await c.kill("m0")
    await c.advance(40)  # dead after 15 s, then two recovery rounds
    [new_owner] = c.owners_of(job_id)
    assert new_owner != "m0"
    assert c.store.jobs[job_id].owner_member == new_owner
    assert c.metric(STORE_CLAIMED) == 1

    await c.advance(60)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    assert c.store.jobs[job_id].state == JobState.SUCCEEDED
    check(c).assert_ok(max_duplicates=0)


async def test_restarting_every_member_recovers_stored_jobs_and_reports_lost_ones(
    sim: Make,
) -> None:
    c = await sim(3)
    persisted = await c.schedule_many("m0", 3, "p", delay=60)
    durable = await c.schedule_many("m1", 3, "d", delay=60)
    replicated = await c.schedule_many("m1", 2, "h", delay=60)
    memory = await c.schedule_many("m2", 2, "m", delay=60)
    await c.settle()

    await c.restart("m0", "m1", "m2")
    await c.advance(120)
    await c.settle()

    for job_id in persisted + durable:
        assert succeeded_runs(c, job_id) == 1
        assert c.store.jobs[job_id].state == JobState.SUCCEEDED
    report = check(c)
    assert set(report.destroyed) == set(replicated + memory)
    report.assert_ok(max_duplicates=0, allow_destroyed=True)


async def test_durable_backup_claims_the_job_in_the_store_when_the_owner_dies(sim: Make) -> None:
    c = await sim(4)
    job_id = await c.schedule("m0", "d", delay=60)
    assert job_id is not None
    await c.settle()
    [backup] = c.backups_of(job_id)

    await c.kill("m0")
    await c.advance(30)
    assert c.owners_of(job_id) == [backup]
    assert c.store.jobs[job_id].owner_member == backup
    assert c.takeovers()["failed"] == 1

    await c.advance(60)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    check(c).assert_ok(max_duplicates=0)


async def test_graceful_stop_hands_a_persisted_job_to_a_new_owner(sim: Make) -> None:
    c = await sim(3)
    job_id = await c.schedule("m0", "p", delay=60)
    assert job_id is not None

    await c.stop("m0")
    [new_owner] = c.owners_of(job_id)
    assert new_owner != "m0"
    assert c.store.jobs[job_id].owner_member == new_owner

    await c.advance(60)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    check(c).assert_ok(max_duplicates=0)


async def test_an_owner_whose_write_is_refused_lets_go_of_the_job(sim: Make) -> None:
    c = await sim(3)
    job_id = await c.schedule("m0", "p", payload={"fail": 1}, delay=30)
    assert job_id is not None

    # Another live member claims it in the store behind m0's back.
    thief = c.member("m1")
    old = c.member("m0")
    stolen = await c.run(
        c.store.claim(
            from_owners={(old.member_id, old.incarnation)},
            to_owner=(thief.member_id, thief.incarnation),
            limit=10,
        )
    )
    assert [job.id for job in stolen] == [job_id]

    await c.advance(60)  # m0 runs it once, fails, and its write is refused
    await c.settle()
    assert c.owners_of(job_id) == []
    assert len(c.recorder.runs_of(job_id)) == 1
    assert c.store.jobs[job_id].owner_member == "m1"
    assert old.metrics.gauge(STORE_PENDING_WRITES) == 0


async def test_replicated_and_memory_jobs_never_touch_the_store(sim: Make) -> None:
    c = await sim(3)
    replicated = await c.schedule_many("m0", 3, "h", delay=30)
    memory = await c.schedule_many("m0", 3, "m", delay=30)
    assert c.store.jobs == {}

    await c.advance(40)
    await c.settle()
    assert c.store.jobs == {}
    assert all(succeeded_runs(c, job_id) == 1 for job_id in replicated + memory)
    assert not c.member("m0").metrics.gauge(STORE_PENDING_WRITES)

    await c.kill("m0")  # nothing of m0's is in the store to claim
    await c.advance(30)
    assert c.metric(STORE_CLAIMED) == 0
    check(c).assert_ok(max_duplicates=0)


def messages(caplog: pytest.LogCaptureFixture, text: str) -> list[str]:
    return [r.getMessage() for r in caplog.records if text in r.getMessage()]


async def test_pods_start_without_the_store_and_use_it_once_it_is_back(
    sim: Make, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="deferd.node")
    store = FlakyStore()
    store.down = True
    c = await sim(2, store=store)
    assert len(messages(caplog, "is unreachable")) == 2  # one warning per pod
    assert "starting without it: persisted jobs are refused until it connects" in caplog.text
    owner = c.member("m0")
    assert owner.node.ready() == (True, "ready (store unreachable)")
    assert owner.metrics.gauge(STORE_UP) == 0

    memory = await c.schedule("m0", "m", delay=10)
    replicated = await c.schedule("m0", "h", delay=10)
    with pytest.raises(DurabilityNotSatisfied, match="not connected yet"):
        await c.run(owner.node.engine.schedule("p", {}, delay=timedelta(seconds=5)))
    with pytest.raises(DurabilityNotSatisfied, match="not connected yet"):
        await c.run(owner.node.engine.schedule("d", {}, delay=timedelta(seconds=5)))
    await c.advance(20)
    assert memory is not None and replicated is not None
    assert succeeded_runs(c, memory) == 1 and succeeded_runs(c, replicated) == 1
    assert len(messages(caplog, "is unreachable")) == 2  # not logged again

    store.down = False
    await c.advance(30)
    assert len(messages(caplog, "connected")) == 2
    assert owner.metrics.gauge(STORE_UP) == 1
    assert owner.node.ready() == (True, "ready")
    persisted = await c.schedule("m0", "p", delay=10)
    assert persisted is not None and persisted in store.jobs
    await c.advance(20)
    await c.settle()
    assert succeeded_runs(c, persisted) == 1
    assert store.jobs[persisted].state == JobState.SUCCEEDED


async def test_jobs_of_a_dead_pod_are_recovered_once_the_store_is_reachable(sim: Make) -> None:
    store = FlakyStore()
    c = await sim(3, store=store)
    job_id = await c.schedule("m0", "p", delay=120)
    assert job_id is not None
    await c.settle()

    await c.kill("m0")
    store.down = True
    await c.restart("m1", "m2")  # the new pods start while the store is down
    await c.advance(60)
    assert succeeded_runs(c, job_id) == 0
    assert c.member("m1").node.ready() == (True, "ready (store unreachable)")

    store.down = False
    await c.advance(180)
    await c.settle()
    assert succeeded_runs(c, job_id) == 1
    assert store.jobs[job_id].state == JobState.SUCCEEDED


async def test_a_configuration_error_from_connect_still_fails_the_start(sim: Make) -> None:
    class Unmigrated(FlakyStore):
        async def connect(self) -> None:
            raise ConfigurationError("the tables are missing: run deferd migrate")

    with pytest.raises(ConfigurationError, match="deferd migrate"):
        await sim(2, store=Unmigrated())


# app_name clashes: two applications must not share an app_name in one store

OLD = datetime(2000, 1, 1, tzinfo=UTC)
START = datetime(2030, 1, 1, tzinfo=UTC)  # where the simulated clock starts


def seed_app(store: MemoryStore, fingerprint: str, last_seen: datetime) -> None:
    store.apps["sim"] = AppRecord("sim", fingerprint, f"app {fingerprint}", last_seen, last_seen)


async def test_the_same_application_can_start_again(sim: Make) -> None:
    store = MemoryStore()
    await sim(2, store=store, app="shop/app=orders")
    first = store.apps["sim"]
    assert first.fingerprint == "shop/app=orders"
    assert first.description == "sim app shop/app=orders"
    await sim(2, store=store, app="shop/app=orders")  # a rolling update, or a restart
    assert store.apps["sim"].first_seen == first.first_seen


async def test_another_application_with_the_same_app_name_is_refused(sim: Make) -> None:
    store = MemoryStore()
    await sim(1, store=store, app="shop/app=orders")
    with pytest.raises(ConfigurationError) as refused:
        await sim(1, store=store, app="shop/app=billing")
    message = str(refused.value)
    assert 'app_name "sim" is already used by another application' in message
    assert "sim app shop/app=orders, last seen " in message
    assert "Choose a different app_name, or set DEFERD_APP_NAME_TAKEOVER=1" in message
    assert store.apps["sim"].fingerprint == "shop/app=orders"


async def test_takeover_lets_another_application_in_and_logs_a_warning(
    sim: Make, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="deferd.node")
    store = MemoryStore()
    await sim(1, store=store, app="shop/app=orders")
    await sim(1, store=store, app="shop/app=billing", app_name_takeover=True)
    assert store.apps["sim"].fingerprint == "shop/app=billing"
    assert len(messages(caplog, "took it over")) == 1
    assert "shop/app=orders" in messages(caplog, "took it over")[0]


async def test_a_stale_record_is_replaced(sim: Make, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="deferd.node")
    store = MemoryStore()
    seed_app(store, "shop/app=old", OLD)
    await sim(1, store=store, app="shop/app=orders")
    assert store.apps["sim"].fingerprint == "shop/app=orders"
    assert "shop/app=old" in messages(caplog, "took it over")[0]


async def test_a_record_that_is_not_stale_yet_is_refused(sim: Make) -> None:
    store = MemoryStore()
    seed_app(store, "shop/app=old", OLD)
    with pytest.raises(ConfigurationError, match="already used by another application"):
        await sim(1, store=store, app="shop/app=orders", app_stale_after=timedelta(days=365 * 100))


async def test_without_a_fingerprint_the_check_is_skipped(sim: Make) -> None:
    store = MemoryStore()
    seed_app(store, "shop/app=orders", START)
    c = await sim(1, store=store)  # static or custom discovery: no fingerprint
    assert store.apps["sim"].fingerprint == "shop/app=orders"
    assert await c.schedule("m0", "p", delay=10) is not None


async def test_a_clash_found_after_a_late_connect_refuses_persisted_jobs(
    sim: Make, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR, logger="deferd.node")
    store = FlakyStore()
    store.down = True
    seed_app(store.inner, "shop/app=orders", START)
    c = await sim(1, store=store, app="shop/app=billing")  # the pod starts anyway
    store.down = False
    await c.advance(30)
    assert len(messages(caplog, "already used by another application")) == 1
    node = c.member("m0").node
    assert node.persistence is not None and not node.persistence.connected
    with pytest.raises(DurabilityNotSatisfied, match="not connected yet"):
        await c.run(node.engine.schedule("p", {}, delay=timedelta(seconds=5)))
    assert await c.schedule("m0", "m", delay=10) is not None  # other jobs still work


async def test_the_record_is_renewed_and_a_later_clash_refuses_persisted_jobs(
    sim: Make, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR, logger="deferd.persistence")
    store = MemoryStore()
    c = await sim(1, store=store, app="shop/app=orders")
    started = store.apps["sim"].last_seen
    await c.advance(15 * 60)
    assert store.apps["sim"].last_seen > started

    seed_app(store, "shop/app=billing", c.clock.now())  # someone took the app_name over
    await c.advance(15 * 60)
    assert len(messages(caplog, "is now used by another application")) == 1
    node = c.member("m0").node
    with pytest.raises(DurabilityNotSatisfied, match="another application"):
        await c.run(node.engine.schedule("p", {}, delay=timedelta(seconds=5)))
    assert store.apps["sim"].fingerprint == "shop/app=billing"


def test_redact_url_drops_the_password() -> None:
    assert redact_url("redis://user:secret@host:6379/0?x=1") == "redis://user@host:6379/0?x=1"
    assert redact_url("redis://:secret@host:6379") == "redis://@host:6379"
    assert redact_url("mysql://host/db") == "mysql://host/db"
