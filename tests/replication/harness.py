"""A small simulated cluster for replication tests.

Each member runs the real Membership and Replication over a SimNetwork, with FakeHost standing
in for the engine: it runs a job (running for `run_for`, then succeeded) when it's due.
Everything runs on one FakeClock; nothing sleeps in real time.
"""

import asyncio
import random
from collections.abc import Coroutine, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from deferd.cluster.discovery.base import Peer
from deferd.cluster.member import Member
from deferd.cluster.membership import Membership
from deferd.config import Settings
from deferd.jobs.durability import Durability
from deferd.jobs.job import Job, JobState, is_final, new_job_id, newer
from deferd.metrics import Metrics
from deferd.replication.replication import Replication
from deferd.testing import FakeClock
from deferd.testing.sim import SimNetwork, SimTransport
from tests.cluster.loopback import FreezableClock, Lag, QueueDiscovery

SECOND = timedelta(seconds=1)


def make_job(
    now: datetime,
    rng: random.Random,
    *,
    delay: timedelta = timedelta(minutes=1),
    durability: Durability = Durability.REPLICATED,
    timeout: timedelta = timedelta(seconds=10),
) -> Job:
    return Job(
        id=new_job_id(now, rng),
        app_name="default",
        handler="h",
        payload={"n": 1},
        durability=durability,
        original_due_at=now + delay,
        due_at=now + delay,
        expires_at=None,
        max_attempts=3,
        timeout=timeout,
        created_at=now,
        updated_at=now,
    )


@dataclass
class Recorder:
    """Cluster-wide record of what ran where."""

    runs: dict[UUID, list[str]] = field(default_factory=dict)
    finished: set[UUID] = field(default_factory=set)

    def duplicates(self) -> int:
        return sum(len(r) - 1 for r in self.runs.values() if len(r) > 1)


class FakeHost:
    """Stands in for the engine: a dict of jobs and a loop that runs them when due, with the
    engine's adopt/release rules."""

    def __init__(
        self,
        clock: FreezableClock,
        member_id: str,
        incarnation: UUID,
        recorder: Recorder,
        run_for: timedelta = SECOND,
        tick: timedelta = SECOND,
    ) -> None:
        self.clock = clock
        self.member_id = member_id
        self.incarnation = incarnation
        self.recorder = recorder
        self.run_for = run_for
        self.tick = tick
        self.jobs: dict[UUID, Job] = {}
        self.active: set[UUID] = set()
        self.copies: Any = None  # the Replication
        self.adopted: list[UUID] = []
        self._tasks: set[asyncio.Task[Any]] = set()

    # What replication calls

    def get(self, job_id: UUID) -> Job | None:
        return self.jobs.get(job_id)

    def owned(self) -> list[Job]:
        return list(self.jobs.values())

    async def adopt(self, job: Job) -> None:
        if job.id in self.active:
            return
        held = self.jobs.get(job.id)
        chosen = newer(held, job) if held is not None else job
        if is_final(chosen.state):
            self.jobs.pop(job.id, None)
            return
        if chosen.state is JobState.RUNNING:
            chosen.transition(JobState.PENDING, now=self.clock.now())
        chosen.owner_member = self.member_id
        chosen.owner_incarnation = self.incarnation
        self.jobs[chosen.id] = chosen
        self.adopted.append(chosen.id)

    def release(self, job_id: UUID) -> Job | None:
        job = self.jobs.get(job_id)
        if job is None or job_id in self.active or job.state is not JobState.PENDING:
            return None
        del self.jobs[job_id]
        return job

    # Scheduling and running

    async def schedule(self, job: Job) -> Job:
        job.owner_member = self.member_id
        job.owner_incarnation = self.incarnation
        await self.copies.on_new(job)  # the commit point; raises to refuse
        self.jobs[job.id] = job
        return job

    def start(self) -> None:
        self._spawn(self._loop())

    async def stop(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _loop(self) -> None:
        while True:
            await self.clock.sleep_until(self.clock.now() + self.tick)
            now = self.clock.now()
            for job in list(self.jobs.values()):
                if (
                    job.state is JobState.PENDING
                    and job.due_at <= now
                    and job.id not in self.active
                ):
                    self.active.add(job.id)
                    self._spawn(self._run(job))

    async def _run(self, job: Job) -> None:
        try:
            job.transition(JobState.RUNNING, now=self.clock.now())
            self.recorder.runs.setdefault(job.id, []).append(self.member_id)
            self.copies.on_change(job)
            await self.clock.sleep_until(self.clock.now() + self.run_for)
            job.transition(JobState.SUCCEEDED, now=self.clock.now())
            self.recorder.finished.add(job.id)
            self.jobs.pop(job.id, None)
            self.copies.on_change(job)
        finally:
            self.active.discard(job.id)


@dataclass
class SimMember:
    member: Member
    clock: FreezableClock
    transport: SimTransport
    membership: Membership
    host: FakeHost
    service: Replication
    metrics: Metrics
    alive: bool = True

    @property
    def id(self) -> str:
        return self.member.member_id


class SimCluster:
    def __init__(
        self,
        ids: Iterable[str],
        *,
        nodes: dict[str, str] | None = None,
        seed: int = 1,
        dead_after: timedelta = timedelta(seconds=15),
        settings: Settings | None = None,
        run_for: timedelta = SECOND,
    ) -> None:
        self.clock = FakeClock()
        self.rng = random.Random(seed)
        self.network = SimNetwork(self.clock, random.Random(seed + 1))
        self.ids = list(ids)
        nodes = nodes or {mid: f"node-{mid}" for mid in self.ids}
        self.peers = {mid: Peer(mid, f"{mid}:7946", node=nodes.get(mid)) for mid in self.ids}
        self.dead_after = dead_after
        self.settings = settings or Settings(app_name="default")
        self.run_for = run_for
        self.recorder = Recorder()
        self.members: dict[str, SimMember] = {}
        self.discoveries: list[QueueDiscovery] = []
        self.scheduled: dict[UUID, Job] = {}  # committed jobs, as scheduled

    # Lifecycle

    def snapshot(self) -> list[Peer]:
        return list(self.peers.values())

    async def start(self, *ids: str, settle: float = 3) -> None:
        for mid in ids or self.ids:
            await self._build(mid)
        await self.advance(settle)

    async def _build(self, mid: str) -> SimMember:
        peer = self.peers[mid]
        incarnation = UUID(int=self.rng.getrandbits(128), version=4)
        member = Member(
            member_id=mid,
            incarnation=incarnation,
            address=peer.address,
            node=peer.node,
            zone=None,
            started_at=self.clock.now(),
            protocol_version=1,
        )
        clock = FreezableClock(self.clock)
        transport = self.network.endpoint(mid, incarnation, peer.address)
        discovery = QueueDiscovery(peer, self.snapshot())
        self.discoveries.append(discovery)
        membership = Membership(
            member,
            discovery,
            transport,
            clock,
            self_lag=Lag(),
            suspect_after=timedelta(seconds=3),
            dead_after=self.dead_after,
        )
        host = FakeHost(clock, mid, incarnation, self.recorder, run_for=self.run_for)
        metrics = Metrics()
        service = Replication(
            membership,
            transport,
            host,
            clock,
            random.Random(self.rng.getrandbits(32)),
            self.settings,
            metrics,
        )
        host.copies = service
        await transport.start()
        await membership.start()
        await service.start()
        host.start()
        sm = SimMember(member, clock, transport, membership, host, service, metrics)
        self.members[mid] = sm
        return sm

    async def kill(self, *ids: str) -> None:
        """Crash: memory lost, nothing said to anyone."""
        for mid in ids:
            self.network.kill(mid)
            await self._shutdown(self.members[mid])

    async def _shutdown(self, sm: SimMember) -> None:
        sm.alive = False
        await sm.host.stop()
        await sm.service.stop()
        await sm.membership.stop()

    async def restart(self, mid: str) -> SimMember:
        """Kill, then start a new incarnation at the same address."""
        await self.kill(mid)
        await self.advance(0.5)
        sm = await self._build(mid)
        return sm

    def pause(self, mid: str) -> None:
        self.network.pause(mid)
        self.members[mid].clock.freeze()

    def resume(self, mid: str) -> None:
        # Messages that arrived during the pause are handled before its timers fire.
        self.network.resume(mid)
        self.members[mid].clock.unfreeze()

    async def leave(self, mid: str, grace: float = 30) -> Any:
        """Graceful shutdown: announce leaving, hand off, let running jobs finish, exit."""
        sm = self.members[mid]
        await self.run(sm.membership.announce_leaving())
        deadline = self.clock.now() + timedelta(seconds=grace)
        report = await self.run(sm.service.hand_off(deadline))
        while sm.host.active and self.clock.now() < deadline:
            await self.advance(1)
        await self.advance(1)  # final states pushed
        del self.peers[mid]
        for d in self.discoveries:
            d.publish(self.snapshot())
        self.network.kill(mid)
        await self._shutdown(sm)
        return report

    async def close(self) -> None:
        for sm in self.members.values():
            if sm.alive:
                await self._shutdown(sm)
        await self.network.close()

    # Driving time

    async def advance(self, seconds: float) -> None:
        await self.clock.advance(timedelta(seconds=seconds))

    async def run[T](self, coro: Coroutine[Any, Any, T], limit: float = 120) -> T:
        """Run `coro` while advancing the clock in small steps until it finishes."""
        task = asyncio.get_running_loop().create_task(coro)
        waited = 0.0
        await self.clock.settle()
        while not task.done():
            if waited > limit:
                task.cancel()
                raise AssertionError(f"still running after {limit}s of fake time")
            await self.advance(0.01)
            waited += 0.01
        return task.result()

    async def schedule(
        self,
        mid: str,
        *,
        delay: float = 60,
        durability: Durability = Durability.REPLICATED,
        timeout: float = 10,
    ) -> Job:
        job = make_job(
            self.clock.now(),
            self.rng,
            delay=timedelta(seconds=delay),
            durability=durability,
            timeout=timedelta(seconds=timeout),
        )
        await self.run(self.members[mid].host.schedule(job))
        self.scheduled[job.id] = job
        return job

    async def schedule_many(
        self, mid: str, count: int, *, delay: float = 60, spread: float = 0, **kw: Any
    ) -> list[Job]:
        """Schedule `count` jobs concurrently (one STORE round trip of fake time)."""
        host = self.members[mid].host
        jobs = [
            make_job(
                self.clock.now(),
                self.rng,
                delay=timedelta(seconds=delay + spread * self.rng.random()),
                **kw,
            )
            for _ in range(count)
        ]

        async def all_of() -> None:
            await asyncio.gather(*(host.schedule(j) for j in jobs))

        await self.run(all_of())
        for job in jobs:
            self.scheduled[job.id] = job
        return jobs

    # Inspection

    def live(self) -> list[SimMember]:
        return [sm for sm in self.members.values() if sm.alive]

    def owners_of(self, job_id: UUID) -> list[str]:
        return [sm.id for sm in self.live() if job_id in sm.host.jobs]

    def backups_of(self, job_id: UUID) -> list[str]:
        return [sm.id for sm in self.live() if sm.service.backups.get(job_id) is not None]

    def pending_jobs(self) -> dict[UUID, Job]:
        """Every non-final job some live member owns."""
        out: dict[UUID, Job] = {}
        for sm in self.live():
            for job in sm.host.jobs.values():
                if not is_final(job.state):
                    out[job.id] = job
        return out

    def copy_problems(self) -> list[str]:
        """Every pending job has exactly one owner, and each REPLICATED one enough backup
        copies (up to `replicas`, as many as there are other live members), none on the owner,
        that the owner points at. No member holds a copy of a job that isn't pending anywhere."""
        problems: list[str] = []
        pending = self.pending_jobs()
        for job_id, job in pending.items():
            owners = self.owners_of(job_id)
            if len(owners) != 1:
                problems.append(f"{job_id}: owners {owners}")
                continue
            if job.durability.replicas == 0:
                continue
            backups = self.backups_of(job_id)
            owner = self.members[owners[0]]
            wanted = min(job.durability.replicas, len(self.live()) - 1)
            if owners[0] in backups or not wanted <= len(backups) <= job.durability.replicas:
                problems.append(f"{job_id}: owner {owners[0]} backups {backups}")
            elif set(owner.service.backups_of(job_id)) != set(backups):
                problems.append(
                    f"{job_id}: owner says {owner.service.backups_of(job_id)}, copies on {backups}"
                )
        for sm in self.live():
            for copy in sm.service.backups.all():
                if copy.job.id not in pending:
                    problems.append(f"{sm.id} holds a stray copy of {copy.job.id}")
        return problems

    def lost(self) -> set[UUID]:
        """Committed jobs that neither finished nor exist anywhere."""
        pending = self.pending_jobs()
        held = {c.job.id for sm in self.live() for c in sm.service.backups.all()}
        return {
            job_id
            for job_id in self.scheduled
            if job_id not in self.recorder.finished and job_id not in pending and job_id not in held
        }
