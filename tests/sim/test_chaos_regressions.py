"""Regressions for bugs the chaos scenarios found (one test each, fixed seeds).

1. Concurrent ``schedule()`` calls all chose the same backup (copy counts were only updated on
   acknowledgement), so one member backed every job of a burst.
2. A member declared failed that was only frozen kept its backup copies after the owners had
   re-replicated: two backups per job, and both would take the job over if the owner failed.
3. After a partition healed, both sides kept owning the jobs one side had taken over (the
   TAKEOVER broadcast was lost in the partition): two owners, and every such job ran twice.
4. Graceful shutdown slept a fixed 1 s for final states to reach the backups; on a slow
   network the COMPLETED wasn't acknowledged in time and the backup re-ran the job.
"""

from collections import Counter
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest

from deferd.testing.sim import Run, SimCluster, check, copy_problems
from deferd.testing.sim import faults as f

pytestmark = pytest.mark.timeout(60)


@pytest.fixture
async def cluster() -> AsyncIterator[SimCluster]:
    c = SimCluster(5, seed=5)
    await c.start()
    yield c
    await c.close()


async def test_concurrent_schedules_spread_their_backups(cluster: SimCluster) -> None:
    await f.workload(cluster, 20, delay=(200, 400))
    for sm in cluster.live():
        per_backup = Counter(
            member for ranks in sm.node.replication.replicator.backups.values() for member in ranks
        )
        assert sorted(per_backup.values()) == [5, 5, 5, 5], (sm.member_id, per_backup)


async def test_member_wrongly_declared_dead_loses_its_stale_copies() -> None:
    # The watchdog makes the frozen member forgive its own silence instead of blaming (and
    # taking over from) everyone else when it wakes up.
    cluster = SimCluster(5, seed=5, watchdog=True)
    await cluster.start()
    try:
        await _stale_copies(cluster)
    finally:
        await cluster.close()


async def _stale_copies(cluster: SimCluster) -> None:
    await f.workload(cluster, 20, delay=(300, 400))
    victim = "m2"
    assert len(cluster.member(victim).node.replication.backups) == 20
    for other in cluster.live():
        if other.member_id != victim:
            cluster.network.block(victim, other.member_id)  # nothing reaches it while frozen
    await f.pause_for(cluster, victim, 25)  # declared dead; its 20 jobs get new backups
    cluster.network.heal()
    await cluster.advance(5)
    assert len(cluster.member(victim).node.replication.backups) == 0
    assert copy_problems(cluster) == []
    # The owners failing now must not make the formerly frozen member take their jobs over.
    await cluster.kill("m0")
    await cluster.advance(20)
    assert await cluster.settle() < 60
    await cluster.advance(400)
    check(cluster).assert_ok(max_duplicates=0)


async def test_healed_partition_leaves_one_owner_per_job(cluster: SimCluster) -> None:
    await f.workload(cluster, 20, delay=(200, 400))
    await f.partition_for(cluster, [{"m0", "m1", "m2"}, {"m3", "m4"}], 60)
    await cluster.wait_until(cluster.converged, 10, "never converged")
    assert await cluster.settle() < 30
    assert all(len(owners) == 1 for owners in cluster.pending().values())
    await cluster.advance(400)
    report = check(cluster)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 100


async def test_graceful_stop_waits_for_final_states_to_be_acknowledged() -> None:
    # 1.5 s each way: a COMPLETED takes 3 s to be acknowledged, longer than the old fixed
    # 1 s flush.
    c = SimCluster(3, seed=9, latency=timedelta(seconds=1.5))
    await c.start()
    try:
        job = await c.schedule("m0", payload={"work": 5}, delay=10)
        assert job is not None
        await c.advance(12)  # running on m0
        await c.stop("m0")  # the running job finishes here, then its final state is flushed
        assert c.recorder.is_final(job)
        await c.advance(120)
        report = check(c)
        report.assert_ok(max_duplicates=0)
        assert [r.member for r in c.recorder.runs_of(job)] == ["m0"]
    finally:
        await c.close()


async def test_the_invariants_catch_planted_violations(cluster: SimCluster) -> None:
    """The checks themselves: a silently dropped job, a run after a final state, and an
    attempt past max_attempts are each reported."""
    [lost, done] = await cluster.schedule_many("m0", 2, delay=lambda i: 300 if i == 0 else 5)
    await cluster.advance(10)
    assert cluster.recorder.is_final(done) and not cluster.recorder.is_final(lost)
    [backup] = cluster.backups_of(lost)
    # Drop every copy of ``lost`` without telling anyone.
    cluster.member("m0").node.engine.release(lost)
    cluster.member(backup).node.replication.backups.remove(lost)
    # A run of ``done`` after it succeeded, on the same member, at attempt 9 of 3.
    [first] = cluster.recorder.runs_of(done)
    cluster.recorder.runs.append(
        Run(done, first.member, first.incarnation, 9, cluster.clock.now(), outcome="succeeded")
    )
    report = check(cluster)
    assert set(report.lost) == {lost}
    assert len(report.final_violations) == 1 and str(done) in report.final_violations[0]
    assert any("attempt 9" in v for v in report.limit_violations)
    assert report.duplicate_total == 0  # a different attempt number: not a duplicate
    with pytest.raises(AssertionError, match="lost without a reason"):
        report.assert_ok()


async def test_backup_seen_leaving_before_it_knows_drops_its_copies() -> None:
    """Found on a real kind cluster (rolling deploy, 5 duplicates in 3 of 4 runs). Peers learn
    a pod is leaving from its deletionTimestamp while its preStop hook still delays the SIGTERM
    that tells the pod itself. Owners moved their jobs' backups away from it but left its copies
    in place, then stopped updating them; when an owner later left, the still-running pod took
    its stale copies over and ran jobs the owner had already finished."""
    c = SimCluster(3, seed=7)
    await c.start()
    try:
        owner = "m0"
        job = await c.schedule(owner, delay=20)
        assert job is not None
        [backup] = c.backups_of(job)
        # The backup's pod is being deleted: peers see it leaving; it doesn't know yet.
        c.directory.set_leaving(backup)
        await c.advance(5)
        assert job not in c.member(backup).node.replication.backups, "stale copy kept"
        await c.advance(20)  # the job runs on its owner
        assert [r.member for r in c.recorder.runs_of(job)] == [owner]
        await c.stop(owner)  # the owner leaves; the backup must have nothing to take over
        await c.advance(60)
        assert [r.member for r in c.recorder.runs_of(job)] == [owner]
        check(c).assert_ok(max_duplicates=0)
    finally:
        await c.close()


async def test_large_payload_handoff_is_split_into_messages_that_fit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Found under load on kind: a handoff of 500 jobs with 64 KB payloads made a 33 MB message,
    over the 16 MiB frame limit, so it could never be sent and every graceful shutdown fell back
    to takeover. Messages are now split by size; here the budget is shrunk to show it."""
    monkeypatch.setattr("deferd.replication.messages.MESSAGE_BUDGET", 50_000)
    c = SimCluster(3, seed=3)
    await c.start()
    try:
        ids = await c.schedule_many("m0", 40, payload={"pad": "x" * 4000}, delay=120)
        assert len(ids) == 40
        await c.stop("m0")
        handoffs = [
            r
            for r in c.network.log
            if r.type_name == "replication.handoff" and r.kind == "delivered"
        ]
        assert len(handoffs) >= 3, f"40 jobs of ~5 KB should need several messages: {handoffs}"
        await c.advance(200)
        check(c).assert_ok(max_duplicates=0)
        assert all(c.recorder.runs_of(j) for j in ids)
    finally:
        await c.close()
