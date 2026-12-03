"""A member whose copy budget is full refuses STOREs; owners place their backups elsewhere."""

import random
from collections.abc import AsyncIterator

import pytest

from deferd.jobs.durability import Durability
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim import faults as f
from deferd.testing.sim.harness import HandlerOptions

pytestmark = pytest.mark.timeout(60)

ONE = (HandlerOptions("h", durability=Durability(replicas=1)),)


@pytest.fixture
async def cluster(rng: random.Random) -> AsyncIterator[SimCluster]:
    c = SimCluster(4, seed=rng.getrandbits(32), handlers=ONE)
    yield c
    await c.close()


async def test_backups_go_elsewhere_when_one_member_has_no_room(cluster: SimCluster) -> None:
    await cluster.start()
    # m0 has room for no copy at all.
    cluster.member("m0").node.replication.max_backup_bytes = 1
    jobs = await f.workload(cluster, 10, delay=(150, 300), members=["m1", "m2", "m3"])
    assert await cluster.settle() < 30
    assert len(cluster.member("m0").node.replication.backups) == 0
    for job_id in jobs:
        assert len(cluster.backups_of(job_id)) == 1
        assert "m0" not in cluster.backups_of(job_id)
    check(cluster).assert_ok()
    await cluster.advance(400)
    assert await cluster.settle() < 120
    report = check(cluster)
    report.assert_ok()
    assert report.finished == len(jobs), report.summary()
