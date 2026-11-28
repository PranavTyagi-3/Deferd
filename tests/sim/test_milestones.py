"""Cluster, replication, failure and handoff checks in simulation: full members
(``build_node``) on one FakeClock over a SimNetwork, driven by ``deferd.testing.sim.SimCluster``.

Each scenario runs with ``DEFERD_SIM_SEEDS`` seeds (default 2). A failure prints the pytest
seed; ``--seed N`` replays it (the cluster's own seed is derived from it and printed in the
assertion message).
"""

import os
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest

from deferd.cluster.membership import EventKind, MemberState
from deferd.errors import DurabilityNotSatisfied
from deferd.jobs.durability import Durability
from deferd.metrics import EVENT_LOOP_LAG, WEAKLY_PLACED
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim import faults as f
from deferd.testing.sim.harness import one_node, spread_over_nodes

pytestmark = pytest.mark.timeout(60)

SEEDS = range(int(os.environ.get("DEFERD_SIM_SEEDS", "2")))

type Make = Callable[..., Awaitable[SimCluster]]


@pytest.fixture
async def sim(rng: random.Random) -> AsyncIterator[Make]:
    """Builds (and starts) clusters seeded from the test's ``rng``; closes them afterwards."""
    made: list[SimCluster] = []

    async def make(members: int = 5, *, start: bool = True, **kw: Any) -> SimCluster:
        cluster = SimCluster(members, seed=rng.getrandbits(32), **kw)
        made.append(cluster)
        if start:
            await cluster.start()
        return cluster

    yield make
    for cluster in made:
        await cluster.close()


# ====================================================================== cluster


@pytest.mark.parametrize("run", SEEDS)
async def test_m3_five_members_converge_on_the_same_alive_view(sim: Make, run: int) -> None:
    c = await sim(5)
    ids = {sm.member_id for sm in c.live()}
    views = [sm.alive_peers() | {sm.member_id} for sm in c.live()]
    assert all(view == ids for view in views), views
    for sm in c.live():
        assert sm.node.ready() == (True, "ready")
        assert all(kind == EventKind.JOINED for _, e in sm.events for kind in [e.kind])


@pytest.mark.parametrize("run", SEEDS)
async def test_m3_killed_member_declared_dead_within_the_timeout(sim: Make, run: int) -> None:
    c = await sim(5)
    victim = f.random_member(c)
    await c.kill(victim)
    took = await c.wait_until(
        lambda: all(sm.state_of(victim) is MemberState.DEAD for sm in c.live()),
        30,
        f"{victim} was never declared dead",
        step=0.25,
    )
    dead_after = 15.0  # Settings default
    assert dead_after - 1 <= took <= dead_after + 1, took  # not early, and on time
    for sm in c.live():
        assert sm.event_kinds(victim)[-2:] == ["suspected", "failed"]


@pytest.mark.parametrize("run", SEEDS)
async def test_m3_paused_member_is_suspected_then_alive_again(sim: Make, run: int) -> None:
    c = await sim(5)
    victim = f.random_member(c)
    others = [sm for sm in c.live() if sm.member_id != victim]
    c.pause(victim)
    took = await c.wait_until(
        lambda: all(sm.state_of(victim) is MemberState.SUSPECT for sm in others),
        10,
        f"{victim} was never suspected",
        step=0.25,
    )
    assert 2 <= took <= 5, took
    await c.advance(5)  # paused 8-10 s: well short of dead_after (15 s)
    c.resume(victim)
    await c.wait_until(c.converged, 3, "the cluster never converged after the resume")
    for sm in others:
        assert sm.event_kinds(victim)[-2:] == ["suspected", "joined"]
        assert "failed" not in sm.event_kinds(victim)
    paused = c.member(victim)
    assert not [e for _, e in paused.events if e.kind is not EventKind.JOINED], paused.events


@pytest.mark.parametrize("run", SEEDS)
async def test_m3_restarted_member_is_reported_as_restarted(sim: Make, run: int) -> None:
    c = await sim(5)
    victim = f.random_member(c)
    old = c.member(victim).incarnation
    [fresh] = await c.restart(victim)
    await c.wait_until(c.converged, 5, "the cluster never converged after the restart")
    for sm in c.live():
        if sm is fresh:
            continue
        kinds = sm.event_kinds(victim)
        assert "restarted" in kinds and "failed" not in kinds, kinds
        view = sm.node.membership.view()
        member, state = view.members[victim]  # one entry: never two different members
        assert (member.incarnation, state) == (fresh.incarnation, MemberState.ALIVE)
        assert member.incarnation != old
        assert len([m for m in view.members if m == victim]) == 1


@pytest.mark.parametrize("drop_inbound", [False, True], ids=["held", "dropped"])
@pytest.mark.parametrize("run", SEEDS)
async def test_m3_frozen_member_does_not_declare_others_dead(
    sim: Make, run: int, drop_inbound: bool
) -> None:
    """A handler blocks its member's event loop for 20 s (> dead_after). The others declare it
    dead (correctly); once unfrozen, it must not blame them: the watchdog's lag tells the
    failure detector the silence was its own fault. ``dropped``: messages sent to it during
    the freeze are lost (as with reset connections), so only the self-lag check can save it."""
    c = await sim(5, watchdog=True)
    frozen = f.random_member(c)
    others = [sm.member_id for sm in c.live() if sm.member_id != frozen]
    # MEMORY: only the frozen member holds it, so no takeover re-runs (and re-blocks) it.
    job = await c.schedule(frozen, payload={"block": 20}, delay=5, durability="memory")
    assert job is not None
    await c.advance(5)
    if drop_inbound:
        for other in others:
            c.network.block(frozen, other)
    await c.advance(20)
    c.network.heal()
    await c.advance(10)
    me = c.member(frozen)
    blamed = [
        (str(e.kind), e.member.member_id)
        for _, e in me.events
        if e.kind in (EventKind.FAILED, EventKind.SUSPECTED)
    ]
    assert blamed == [], blamed
    assert max(me.metrics.observations(EVENT_LOOP_LAG)) >= 19  # the watchdog saw the freeze
    for other in others:  # the others did see it die, then come back
        assert "failed" in c.member(other).event_kinds(frozen)
    await c.wait_until(c.converged, 10, "the cluster never converged after the freeze")


# ====================================================================== replication


@pytest.mark.parametrize("run", SEEDS)
async def test_m4_every_pending_job_has_its_copies_after_settling(sim: Make, run: int) -> None:
    c = await sim(5)
    await f.workload(c, 30, delay=(120, 600), memory_share=0.25)
    assert await c.settle() < 120
    report = check(c)
    report.assert_ok(max_duplicates=0)
    for job_id, owners in c.pending().items():
        info = c.recorder.committed[job_id]
        backups = c.backups_of(job_id)
        assert len(owners) == 1
        if info.durability == Durability.MEMORY:
            assert backups == []
        else:
            assert len(backups) == 1 and backups != owners


@pytest.mark.parametrize("run", SEEDS)
async def test_m4_duplicated_dropped_reordered_messages_leave_no_wrong_state(
    sim: Make, run: int
) -> None:
    c = await sim(5)
    with f.network_faults(c, drop=0.2, duplicate=0.3, jitter=0.3):
        await f.workload(c, 20, delay=(20, 200), memory_share=0.2, payload={"work": 2})
        await c.advance(120)  # jobs run, retry, finish while messages misbehave
    assert await c.settle() < 120
    check(c).assert_ok()  # copy checks compare every backup's version and state to its owner
    await c.advance(200)
    report = check(c, stuck_after=timedelta(minutes=2))
    report.assert_ok(max_duplicates=0)
    assert report.pending == 0, report.summary()


@pytest.mark.parametrize("run", SEEDS)
async def test_m4_members_on_several_nodes_never_back_up_on_their_own_node(
    sim: Make, run: int
) -> None:
    c = await sim(6, nodes=spread_over_nodes(3))
    await f.workload(c, 20, delay=(300, 600))
    await c.settle()
    pending = c.pending()
    assert pending
    for job_id, [owner] in pending.items():
        [backup] = c.backups_of(job_id)
        assert c.member(backup).node_name != c.member(owner).node_name
    assert c.metric(WEAKLY_PLACED) == 0
    check(c).assert_ok(max_duplicates=0)


@pytest.mark.parametrize("run", SEEDS)
async def test_m4_members_on_one_node_back_up_there_weakly_placed(sim: Make, run: int) -> None:
    c = await sim(4, nodes=one_node())
    jobs = await f.workload(c, 10, delay=(300, 600))
    await c.settle()
    assert len(jobs) == 40  # placed anyway, never refused
    for job_id in jobs:
        assert len(c.backups_of(job_id)) == 1
    assert c.metric(WEAKLY_PLACED) == 40
    check(c).assert_ok(max_duplicates=0)


@pytest.mark.parametrize("run", SEEDS)
async def test_m4_replicated_with_no_eligible_backup_raises(sim: Make, run: int) -> None:
    c = await sim(2)
    survivor, victim = sorted(sm.member_id for sm in c.live())
    await c.kill(victim)
    await c.advance(20)  # declared dead
    with pytest.raises(DurabilityNotSatisfied):
        await c.run(c.member(survivor).node.engine.schedule("h", {}, delay=timedelta(minutes=1)))
    assert await c.schedule(survivor, durability="memory") is not None  # MEMORY still works
    assert await c.schedule(survivor) is None
    assert c.recorder.refused == 1


# ====================================================================== failures


@pytest.mark.parametrize("victim", range(5))
async def test_m5_killing_any_single_member_loses_no_replicated_job(sim: Make, victim: int) -> None:
    c = await sim(5)
    await f.workload(c, 25, delay=(5, 300), memory_share=0.2, payload={"work": 3})
    await c.advance(30)  # some jobs are running or done
    target = sorted(sm.member_id for sm in c.live())[victim]
    await c.kill(target)
    await c.advance(20)
    assert await c.settle() < 120
    check(c).assert_ok(allow_destroyed=True)  # copy counts restored after the failure
    await c.advance(320)
    report = check(c, stuck_after=timedelta(minutes=2))
    report.assert_ok(allow_destroyed=True)
    assert report.lost_by_policy["replicated"] == 0, report.summary()
    assert report.pending == 0, report.summary()
    print(report.summary())  # duplicate runs (jobs the victim was running) are counted here


@pytest.mark.parametrize("run", SEEDS)
async def test_m5_owner_and_backup_killed_together_lose_jobs_and_report_them(
    sim: Make, run: int
) -> None:
    c = await sim(5)
    await f.workload(c, 25, delay=(60, 300))
    a, b = f.random_member(c), ""
    pairs = {tuple(sorted(c.holders_of(j))) for j in c.pending()}
    a, b = c.rng.choice(sorted(p for p in pairs if a in p))
    doomed = {j for j in c.pending() if c.holders_of(j) == {a, b}}
    assert doomed
    await c.kill(a, b)
    await c.advance(30)
    assert await c.settle() < 120
    await c.advance(300)
    report = check(c, stuck_after=timedelta(minutes=2))
    report.assert_ok(allow_destroyed=True)
    assert set(report.destroyed) == doomed, report.summary()  # exactly those, all reported
    assert report.lost == {}
    assert report.finished == sum(report.committed.values()) - len(doomed)


@pytest.mark.parametrize("fault", ["kill", "restart", "pause", "stop"])
@pytest.mark.parametrize("run", SEEDS)
async def test_m5_copy_counts_restored_after_any_single_failure(
    sim: Make, run: int, fault: str
) -> None:
    c = await sim(5, nodes=spread_over_nodes(3))
    await f.workload(c, 20, delay=(200, 400), memory_share=0.2)
    victim = f.random_member(c)
    match fault:
        case "kill":
            await c.kill(victim)
        case "restart":
            await c.restart(victim)
        case "pause":
            await f.pause_for(c, victim, 25)  # declared dead, then back
        case _:
            await c.stop(victim)
    await c.advance(20)
    waited = await c.settle()
    report = check(c)
    report.assert_ok(allow_destroyed=fault in ("kill", "restart"), max_duplicates=0)
    assert waited < 120, report.summary()
    assert report.lost_by_policy["replicated"] == 0


# ====================================================================== hand-off


@pytest.mark.parametrize("run", SEEDS)
async def test_m6_rolling_deploy_loses_nothing_and_runs_nothing_twice(sim: Make, run: int) -> None:
    c = await sim(5)
    await f.workload(c, 30, delay=(30, 900), memory_share=0.2, payload={"work": 2})
    await c.rolling_deploy()
    await c.advance(900)
    report = check(c, stuck_after=timedelta(minutes=2))
    report.assert_ok(max_duplicates=0)
    assert report.pending == 0 and report.finished == sum(report.committed.values())
    assert report.max_handoffs <= 2, report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_m6_scale_down_five_to_two_loses_no_replicated_job(sim: Make, run: int) -> None:
    c = await sim(5)
    await f.workload(c, 30, delay=(30, 600), memory_share=0.2, payload={"work": 2})
    await c.advance(20)
    stopped = await c.scale_down(2)
    assert len(stopped) == 3 and len(c.live()) == 2
    assert await c.settle() < 120
    check(c).assert_ok(max_duplicates=0)
    await c.advance(600)
    report = check(c, stuck_after=timedelta(minutes=2))
    report.assert_ok(max_duplicates=0)
    assert report.finished == sum(report.committed.values()), report.summary()
    print(report.summary())
