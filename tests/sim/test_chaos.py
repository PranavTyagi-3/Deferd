"""Chaos scenarios for jobs without a store, in simulation.

Rows covered in test_milestones.py instead: rolling deploy across 5 members, scale down 5 → 2,
members spread over 3 nodes, every member on one node, owner and backup killed together.

Each scenario runs with ``DEFERD_SIM_SEEDS`` seeds (default 2; 1 for the heaviest). A failure
prints the pytest seed; ``--seed N`` replays it. ``-s`` shows each scenario's summary (jobs,
losses, duplicates).
"""

import os
import random
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest

from deferd.cluster.membership import EventKind, MemberState
from deferd.metrics import EVENT_LOOP_LAG, TAKEOVERS
from deferd.testing.sim import SimCluster, check
from deferd.testing.sim import faults as f
from deferd.testing.sim.harness import spread_over_nodes

pytestmark = pytest.mark.timeout(60)

_SEEDS_ENV = os.environ.get("DEFERD_SIM_SEEDS")
SEEDS = range(int(_SEEDS_ENV or 2))
# The heaviest scenarios run once by default; DEFERD_SIM_SEEDS applies to them too.
FEW_SEEDS = range(int(_SEEDS_ENV or 1))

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


STUCK = timedelta(minutes=3)


# ---------------------------------------------------------------------- member failures


@pytest.mark.parametrize("run", SEEDS)
async def test_kill_one_member_at_random_repeatedly(sim: Make, run: int) -> None:
    """No REPLICATED job lost. Each round: more jobs, a random member dies (sometimes while
    running jobs), the rest recover, and a replacement pod (or a restart) comes up."""
    c = await sim(5)
    for round_ in range(6):
        await f.workload(c, 10, delay=(1, 240), memory_share=0.2, payload={"work": 2})
        await c.advance(c.rng.uniform(5, 40))
        victim = f.random_member(c)
        if round_ % 2:
            await c.restart(victim)
        else:
            await f.kill_and_replace(c, victim, detect=20)
        await c.advance(5)
        waited = await c.settle()
        check(c).assert_ok(allow_destroyed=True)  # copy counts restored after every failure
        assert waited < 120
    await c.advance(300)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(allow_destroyed=True)
    assert report.lost_by_policy["replicated"] == 0, report.summary()
    assert report.pending == 0, report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_kill_an_owner_mid_job(sim: Make, run: int) -> None:
    """The job re-runs on the backup; the duplicate is counted with its cause."""
    c = await sim(5)
    owner = f.random_member(c)
    jobs = await c.schedule_many(owner, 10, payload={"work": 20}, delay=10)
    await c.advance(15)  # all ten running on the owner
    assert all(c.recorder.runs_of(j)[0].outcome is None for j in jobs)
    await c.kill(owner)
    await c.advance(120)
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == 10
    assert report.duplicates == {"owner died mid-job; re-run by the new owner": 10}
    for job_id in jobs:
        first, second = c.recorder.runs_of(job_id)
        assert (first.member, first.outcome) == (owner, "interrupted")
        assert second.member != owner and second.outcome == "succeeded"
    print(report.summary())


@pytest.mark.parametrize("inbound", ["held", "dropped"])
@pytest.mark.parametrize("detector", ["no-reply", "failure-detector"])
@pytest.mark.parametrize("run", FEW_SEEDS)
async def test_pause_an_owner_past_the_no_reply_timeout(
    sim: Make, run: int, detector: str, inbound: str
) -> None:
    """Its backups take over; when it resumes, the TAKEOVERs make it let go.
    ``no-reply``: the failure detector never declares death, so only the STATUS_QUERY
    no-reply rule (2 min) acts. ``dropped``: messages sent to it while frozen are lost (reset
    connections), so it learns of the takeovers only when they are repeated on its return."""
    settings: dict[str, Any] = {}
    if detector == "no-reply":
        settings["dead_after"] = timedelta(hours=1)
    c = await sim(5, **settings)
    await f.workload(c, 20, delay=(10, 300), memory_share=0.2, payload={"work": 5})
    victim = f.random_member(c)
    replicated = [
        j
        for j, [owner] in c.pending().items()
        if owner == victim and c.recorder.committed[j].durability.replicas
    ]
    await c.advance(20)
    if inbound == "dropped":
        for other in c.live():
            if other.member_id != victim:
                c.network.block(victim, other.member_id)
    await f.pause_for(c, victim, 200)
    c.network.heal()
    await c.advance(10)
    assert c.takeovers(), "nobody took over the paused member's jobs"
    waited = await c.settle()
    report = check(c)
    report.assert_ok()
    assert waited < 120, report.summary()
    await c.advance(300)
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == sum(report.committed.values()), report.summary()
    assert replicated, "the paused member owned no REPLICATED job"
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_restart_a_container_its_jobs_are_taken_over_immediately(sim: Make, run: int) -> None:
    c = await sim(5)
    victim = f.random_member(c)
    jobs = await c.schedule_many(victim, 30, delay=lambda i: 120 + i)
    await c.restart(victim)
    await c.advance(2)  # well before any failure-detector timeout (suspect 3 s, dead 15 s)
    for job_id in jobs:
        [owner] = c.owners_of(job_id)
        assert owner != victim
    assert c.metric(TAKEOVERS, {"reason": "restarted"}) == 30
    await c.settle()
    await c.advance(200)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 30


@pytest.mark.parametrize("run", SEEDS)
async def test_a_whole_node_fails_with_members_spread_over_three_nodes(sim: Make, run: int) -> None:
    """Owner and backup are never on the same node, so losing a node (both its members at
    once) loses no REPLICATED job; only that node's MEMORY jobs are lost, and reported."""
    c = await sim(6, nodes=spread_over_nodes(3))
    await f.workload(c, 15, delay=(30, 300), memory_share=0.2)
    node = c.rng.choice(["node-0", "node-1", "node-2"])
    victims = [sm.member_id for sm in c.live() if sm.node_name == node]
    await c.kill(*victims)
    await c.advance(20)
    assert await c.settle() < 120
    await c.advance(300)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(allow_destroyed=True)
    assert report.lost_by_policy["replicated"] == 0, report.summary()
    assert report.lost_by_policy["memory"] > 0, report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_every_member_restarts_at_once(sim: Make, run: int) -> None:
    """Without a store, MEMORY and REPLICATED jobs are lost, as documented, and every one is
    reported. Jobs that already finished aren't affected; new jobs work afterwards."""
    c = await sim(5)
    early = await f.workload(c, 5, delay=(1, 20))
    late = await f.workload(c, 20, delay=(300, 600), memory_share=0.3)
    await c.advance(30)
    await f.restart_all(c)
    await c.wait_until(c.converged, 30, "the restarted cluster never converged")
    after = await f.workload(c, 5, delay=(10, 60))
    await c.advance(600)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(allow_destroyed=True)
    assert set(report.destroyed) == set(late), report.summary()
    assert report.lost_by_policy["memory"] > 0 and report.lost_by_policy["replicated"] > 0
    assert all(c.recorder.is_final(j) for j in early + after)
    print(report.summary())


# ---------------------------------------------------------------------- network faults


@pytest.mark.parametrize("run", SEEDS)
async def test_drop_20_percent_of_messages(sim: Make, run: int) -> None:
    """No loss: retries recover. A schedule() whose STORE never got through is refused, never
    kept with fewer copies (counted as refused, and must never run)."""
    c = await sim(5)
    with f.network_faults(c, drop=0.2):
        await f.workload(c, 30, delay=(5, 300), memory_share=0.1, payload={"work": 1})
        await c.advance(320)
    assert await c.settle() < 120
    await c.advance(60)
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == sum(report.committed.values()), report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_duplicate_and_reorder_messages_with_a_failure(sim: Make, run: int) -> None:
    """No wrong state anywhere: every backup matches its owner after settling, final states
    stay final, and nothing runs twice although every other message arrives twice and late."""
    c = await sim(5)
    with f.network_faults(c, duplicate=0.5, jitter=0.5):
        await f.workload(c, 25, delay=(5, 300), memory_share=0.1, payload={"work": 3, "fail": 1})
        await c.advance(60)
        victim = f.random_member(c)
        await c.kill(victim)
        await c.advance(30)
        assert await c.settle() < 120
        check(c).assert_ok(allow_destroyed=True)
        await c.advance(400)
    report = check(c, stuck_after=STUCK)
    report.assert_ok(allow_destroyed=True)
    assert report.lost_by_policy["replicated"] == 0, report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_network_partition_3_2(sim: Make, run: int) -> None:
    """Each side declares the other dead and takes over what it can: duplicates are possible
    and counted. After healing nothing is lost and every job finishes."""
    c = await sim(5)
    await f.workload(c, 20, delay=(30, 400), memory_share=0.1, payload={"work": 2})
    ids = sorted(sm.member_id for sm in c.live())
    c.rng.shuffle(ids)
    await f.partition_for(c, [set(ids[:3]), set(ids[3:])], 90)
    await c.wait_until(c.converged, 30, "the cluster never converged after healing")
    # Whoever took jobs over repeats the TAKEOVER to the healed side: one owner per job again.
    assert await c.settle() < 120, check(c).summary()
    check(c).assert_ok()
    await c.advance(400)
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == sum(report.committed.values()), report.summary()
    print(report.summary())


# ---------------------------------------------------------------------- load


@pytest.mark.parametrize("run", FEW_SEEDS)
async def test_10000_jobs_due_at_once(sim: Make, run: int) -> None:
    """All run. Each member runs its 2,000 one-second jobs 100 at a time (max_concurrency),
    so the last starts about 19 s late; nothing is later than that bound."""
    c = await sim(5)
    for sm in c.live():
        await c.schedule_many(sm.member_id, 2000, payload={"work": 1}, delay=60)
    await c.advance(60 + 25)
    report = check(c, settled=False)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 10_000, report.summary()
    bound = 2000 / 100 * 1.0  # jobs per member / max_concurrency * seconds per job
    assert report.max_lateness <= bound, report.summary()
    print(report.summary())


@pytest.mark.parametrize("run", FEW_SEEDS)
async def test_overdue_jobs_after_a_takeover_respect_the_catch_up_rate(sim: Make, run: int) -> None:
    """2,000 jobs are overdue when the backups of a dead owner adopt them: each backup
    releases its share through the catch-up limit (here 20/s after a burst of 10), so they all
    run, and the last one is late by detection time + share / rate, no more and no less."""
    rate, burst = 20.0, 10
    c = await sim(5, catch_up_rate=rate, catch_up_burst=burst)
    owner = f.random_member(c)
    jobs = await c.schedule_many(owner, 2000, delay=5)
    shares = Counter(c.backups_of(j)[0] for j in jobs)
    await c.kill(owner)  # dies before they're due; declared dead ~15 s later, 10 s overdue
    await c.advance(15 + max(shares.values()) / rate + 10)
    report = check(c, settled=False)
    report.assert_ok(max_duplicates=0)
    assert report.finished == 2000, report.summary()
    expected = (15 - 5) + (max(shares.values()) - burst) / rate
    assert expected - 2 <= report.max_lateness <= expected + 2, (expected, report.summary())
    print(report.summary())


@pytest.mark.parametrize("run", SEEDS)
async def test_blocking_handler_freezes_one_member(sim: Make, run: int) -> None:
    """The watchdog fires; the frozen member doesn't declare others dead. The others do take
    over its REPLICATED jobs while it is frozen; duplicates are counted."""
    c = await sim(5, watchdog=True)
    await f.workload(c, 10, delay=(10, 200), payload={"work": 1})
    frozen = f.random_member(c)
    blocker = await c.schedule(frozen, payload={"block": 30}, delay=5, durability="memory")
    assert blocker is not None
    await c.advance(60)
    me = c.member(frozen)
    assert max(me.metrics.observations(EVENT_LOOP_LAG)) >= 29
    blamed = [e for _, e in me.events if e.kind in (EventKind.FAILED, EventKind.SUSPECTED)]
    assert blamed == []
    assert all(me.state_of(o.member_id) is MemberState.ALIVE for o in c.live() if o is not me)
    assert await c.settle() < 120
    await c.advance(250)
    report = check(c, stuck_after=STUCK)
    report.assert_ok()
    assert report.finished == sum(report.committed.values()), report.summary()
    print(report.summary())
