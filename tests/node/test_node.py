"""Node.build, start and stop: full members on one FakeClock over a SimNetwork."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any

import pytest

from deferd import DurabilityNotSatisfied, JobContext, Scheduler, SchedulerShuttingDown
from deferd import metrics as m
from deferd.cluster.membership import MemberState
from deferd.jobs.durability import Durability
from deferd.metrics import Metrics
from deferd.node import LocalTransport
from deferd.testing import FakeClock
from tests.node.cluster import Cluster

pytestmark = pytest.mark.timeout(30)


@pytest.fixture
async def cluster() -> AsyncIterator[Cluster]:
    c = Cluster(["a", "b", "c"])
    await c.start()
    yield c
    await c.close()


async def test_members_join_and_become_ready(cluster: Cluster) -> None:
    for mid, node in cluster.nodes.items():
        assert node.ready() == (True, "ready")
        view = node.membership.view()
        assert {peer: state for peer, (_, state) in view.members.items()} == {
            other: MemberState.ALIVE for other in cluster.ids if other != mid
        }
        assert isinstance(node.metrics, Metrics)
        assert node.metrics.gauge(m.MEMBERS, {"state": "alive"}) == 2.0


async def test_replicated_job_fires_once_on_time_with_a_backup(cluster: Cluster) -> None:
    a = cluster.nodes["a"]
    job_id = await cluster.run(a.engine.schedule("h", {"n": 1}, delay=timedelta(seconds=60)))
    assert cluster.owners(job_id) == ["a"]
    backups = cluster.backups(job_id)
    assert len(backups) == 1 and backups[0] != "a"
    assert a.replication.backup_of(job_id) == backups[0]

    await cluster.advance(59)
    assert cluster.runs == []
    await cluster.advance(2)
    assert cluster.runs == [("a", job_id)]
    await cluster.advance(5)  # the final state reaches the backup
    assert cluster.backups(job_id) == []
    assert cluster.runs == [("a", job_id)]


async def test_crashed_owner_job_runs_once_on_its_backup(cluster: Cluster) -> None:
    a = cluster.nodes["a"]
    job_id = await cluster.run(a.engine.schedule("h", {}, delay=timedelta(seconds=10)))
    [backup] = cluster.backups(job_id)
    await cluster.crash("a")
    await cluster.advance(90)  # dead after 15 s, then takeover
    assert cluster.runs == [(backup, job_id)]


async def test_graceful_shutdown_hands_jobs_off(cluster: Cluster) -> None:
    a = cluster.nodes["a"]
    replicated = await cluster.run(a.engine.schedule("h", {}, delay=timedelta(seconds=60)))
    memory = await cluster.run(
        a.engine.schedule("h", {}, delay=timedelta(seconds=60), durability=Durability.MEMORY)
    )
    [backup] = cluster.backups(replicated)

    stopping = asyncio.create_task(a.stop())
    await cluster.clock.settle()  # stop() is now waiting on the network
    assert a.ready() == (False, "shutting down")

    async def stopped() -> None:
        await stopping

    await cluster.run(stopped())
    assert a.stopped
    with pytest.raises(SchedulerShuttingDown):
        await a.engine.schedule("h", {})

    assert cluster.owners(replicated) == [backup]  # the backup owns it now
    [new_backup] = cluster.backups(replicated)
    assert new_backup not in ("a", backup)
    [memory_owner] = cluster.owners(memory)  # MEMORY jobs are handed off too
    assert memory_owner != "a"

    await cluster.advance(120)
    assert sorted(cluster.runs) == sorted([(backup, replicated), (memory_owner, memory)])


async def test_stop_is_idempotent(cluster: Cluster) -> None:
    b = cluster.nodes["b"]
    await cluster.run(b.stop())
    await cluster.run(b.stop())
    assert b.stopped and b.ready() == (False, "shutting down")


async def test_admin_providers(cluster: Cluster) -> None:
    a, b = cluster.nodes["a"], cluster.nodes["b"]
    assert a.healthy()
    job_id = await cluster.run(a.engine.schedule("h", {"x": 1}, delay=timedelta(minutes=5)))
    owner = cluster.nodes[cluster.backups(job_id)[0]]

    members = json.loads(json.dumps(a.members_info()))
    assert members["me"]["member_id"] == "a"
    assert members["me"]["node"] == "host-a"
    assert members["joined"] is True
    assert [(p["member_id"], p["state"], p["node"], p["self"]) for p in members["members"]] == [
        ("a", "alive", "host-a", True),
        ("b", "alive", "host-b", False),
        ("c", "alive", "host-c", False),
    ]

    counts = json.loads(json.dumps(a.jobs_info(None)))
    assert counts["owned"] == 1 and counts["by_state"] == {"pending": 1}
    assert json.loads(json.dumps(owner.jobs_info(None)))["backups"] == 1

    one = json.loads(json.dumps(a.jobs_info(str(job_id))))
    assert one["role"] == "owner" and one["job"]["handler"] == "h"
    assert one["job"]["state"] == "pending"
    assert (one["owner"], one["backups"]) == ("a", [owner.member_id])
    copy = owner.jobs_info(str(job_id))
    assert copy is not None and copy["role"] == "backup"
    assert (copy["owner"], copy["backups"]) == ("a", [owner.member_id])
    third = next(n for mid, n in cluster.nodes.items() if mid not in ("a", owner.member_id))
    assert third.jobs_info(str(job_id)) is None
    assert b.jobs_info("not-a-uuid") is None
    assert b"deferd_jobs_pending 1" in a.metrics.render()


# ---------------------------------------------------------------- a cluster of one


async def test_single_member_refuses_replicated_and_runs_memory() -> None:
    clock = FakeClock()
    sched = Scheduler(app_name="solo", clock=clock, watchdog=False)
    seen: list[dict[str, Any]] = []

    @sched.handler()
    async def replicated(payload: dict[str, Any], ctx: JobContext) -> None: ...

    @sched.handler(durability="memory")
    async def memory(payload: dict[str, Any], ctx: JobContext) -> None:
        seen.append(payload)

    async with sched.run():
        node = sched.node
        assert node is not None and isinstance(node.transport, LocalTransport)
        assert node.ready() == (True, "ready")
        with pytest.raises(DurabilityNotSatisfied, match='default_durability="memory"'):
            await sched.schedule("replicated", {})
        await sched.schedule("memory", {"k": 1}, delay=timedelta(seconds=5))
        await clock.advance(seconds=5)
        assert seen == [{"k": 1}]
        assert node.jobs_info(None) == {
            "member_id": "solo-local",
            "owned": 0,
            "by_state": {},
            "backups": 0,
            "under_replicated": 0,
        }
    assert node.stopped and node.ready() == (False, "shutting down")


async def test_readiness_flips_during_startup() -> None:
    c = Cluster(["a", "b"])
    a = await c.build("a")
    assert a.ready() == (False, "starting")
    await c.build("b")
    await c.start_nodes()
    assert a.ready() == (True, "ready")
    await c.close()


def test_every_layer_registers_its_messages() -> None:
    import deferd.node  # noqa: F401  (imports every layer)
    from deferd.cluster.network import wire

    for name in ("cluster.join", "cluster.heartbeat", "replication.store", "client.schedule"):
        assert name in wire.MESSAGES, name
