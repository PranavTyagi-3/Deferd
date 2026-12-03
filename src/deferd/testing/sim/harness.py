"""Many full members in one process, for simulation tests: kill, pause, restart, stop.

SimCluster builds each member with Node.build, the same code production uses. All members share
one FakeClock and one SimNetwork, and all randomness comes from one seeded random.Random, so a
scenario replays exactly from its seed:

    c = SimCluster(5, seed=seed)
    await c.start()
    job = await c.schedule("m0", delay=60)
    await c.kill("m0")
    await c.advance(120)
    report = check(c)          # deferd.testing.sim.invariants
    await c.close()

- Each member has its own MemberClock, a view of the shared clock whose sleepers are held while
  the member is paused: a paused member's timers, heartbeats, handlers and request timeouts
  don't move (a frozen process), and the network holds its messages.
- kill: memory lost, nothing said to anyone. restart: kill, then a new incarnation with the
  same member_id and address. stop: graceful node.stop() (discovery first marks the member
  leaving, as Kubernetes does with a deleted pod).
- Discovery is a SimDirectory every member watches (like the Kubernetes API), so members can
  be added and removed: rolling_deploy and scale_down work like Kubernetes.

Every handler run is recorded (job, member, incarnation, attempt, start, end, outcome) in
Recorder, and so is every committed job, every final state, and every event that destroyed
all copies of a job.
"""

import asyncio
import random
from collections import Counter
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from deferd.clock import Clock
from deferd.cluster.discovery.base import Discovery, Peer
from deferd.cluster.membership import MembershipEvent, MemberState
from deferd.config import Settings
from deferd.engine.handlers import Handler, Handlers
from deferd.errors import DurabilityNotSatisfied, SchedulerShuttingDown
from deferd.jobs.durability import Durability
from deferd.jobs.job import Job, JobContext, JobState, is_final
from deferd.jobs.retry import Backoff
from deferd.metrics import TAKEOVERS, Metrics
from deferd.node import Node, cancel_tasks
from deferd.testing.fake_clock import FakeClock
from deferd.testing.sim.invariants import copy_problems, policy_name
from deferd.testing.sim.network import SimNetwork

SECOND = timedelta(seconds=1)
# Every "reason" label of deferd_takeovers_total.
TAKEOVER_REASONS = (
    "failed",
    "left",
    "restarted",
    "owner gone",
    "owner restarted",
    "owner lost the job",
    "no reply",
    "claimed",
)


def _seconds(value: float | timedelta) -> timedelta:
    return value if isinstance(value, timedelta) else timedelta(seconds=value)


# per-member clock


class MemberClock(Clock):
    """One member's view of the shared FakeClock. While paused, sleepers that come due are held
    until `resume` (in the order they came due): the member's code doesn't run, as in a frozen
    process. Time itself keeps moving, so after a resume the member sees the jump.

    `kill` ends the process: every sleeper, held or future, is cancelled, so nothing of the
    member runs again (and tearing it down never waits on its frozen time).
    """

    def __init__(self, inner: FakeClock) -> None:
        self._inner = inner
        self._running = asyncio.Event()
        self._running.set()
        self._dead = False

    @property
    def paused(self) -> bool:
        return not self._running.is_set()

    def now(self) -> datetime:
        return self._inner.now()

    def monotonic(self) -> float:
        return self._inner.monotonic()

    async def sleep_until(self, t: datetime) -> None:
        if not self._dead:
            await self._inner.sleep_until(t)
        if not self._dead and not self._running.is_set():
            await self._running.wait()
        if self._dead:
            raise asyncio.CancelledError("the member was killed")

    def pause(self) -> None:
        if not self._dead:
            self._running.clear()

    def resume(self) -> None:
        if not self._dead:
            self._running.set()

    def kill(self) -> None:
        self._dead = True
        self._running.set()


# discovery


class SimDirectory:
    """The cluster's peer list, as the Kubernetes API would report it. Every member watches it
    through its own `SimDiscovery`; every change publishes a full snapshot."""

    def __init__(self) -> None:
        self.peers: dict[str, Peer] = {}
        self._queues: list[asyncio.Queue[list[Peer]]] = []

    def snapshot(self) -> list[Peer]:
        return [self.peers[m] for m in sorted(self.peers)]

    def add(self, peer: Peer) -> None:
        self.peers[peer.member_id] = peer
        self._publish()

    def set_leaving(self, member_id: str) -> None:
        peer = self.peers.get(member_id)
        if peer is not None and not peer.leaving:
            self.peers[member_id] = Peer(
                peer.member_id, peer.address, peer.node, peer.zone, leaving=True
            )
            self._publish()

    def remove(self, member_id: str) -> None:
        if self.peers.pop(member_id, None) is not None:
            self._publish()

    def _publish(self) -> None:
        snapshot = self.snapshot()
        for queue in self._queues:
            queue.put_nowait(snapshot)

    async def watch(self) -> AsyncIterator[list[Peer]]:
        queue: asyncio.Queue[list[Peer]] = asyncio.Queue()
        self._queues.append(queue)
        try:
            yield self.snapshot()
            while True:
                yield await queue.get()
        finally:
            self._queues.remove(queue)


class SimDiscovery(Discovery):
    def __init__(self, directory: SimDirectory, me: Peer, app: str | None = None) -> None:
        self._directory = directory
        self._me = me
        self._app = app

    async def self_info(self) -> Peer:
        return self._me

    async def fingerprint(self) -> str | None:
        return self._app

    async def description(self) -> str:
        return f"sim app {self._app}"

    def watch(self) -> AsyncIterator[list[Peer]]:
        return self._directory.watch()


# recording


@dataclass(slots=True)
class Run:
    """One handler invocation. `outcome` is None while it runs; "interrupted" means its member
    was killed (or restarted) during it; "cancelled" means a graceful shutdown cancelled it."""

    job_id: UUID
    member: str
    incarnation: UUID
    attempt: int
    started_at: datetime
    finished_at: datetime | None = None
    outcome: str | None = None
    faults: frozenset[str] = frozenset()  # fault labels active when it started


@dataclass(frozen=True, slots=True)
class Committed:
    """A job whose `schedule()` returned: it officially exists."""

    job_id: UUID
    member: str
    handler: str
    durability: Durability
    due_at: datetime
    expires_at: datetime | None
    max_attempts: int
    committed_at: datetime


@dataclass(frozen=True, slots=True)
class Final:
    job_id: UUID
    member: str
    incarnation: UUID
    state: str
    at: datetime


@dataclass(slots=True)
class Recorder:
    """Everything a scenario did, for the invariants (invariants.py)."""

    committed: dict[UUID, Committed] = field(default_factory=dict[UUID, Committed])
    refused: int = 0  # schedule() raised: never committed
    runs: list[Run] = field(default_factory=list[Run])
    finals: dict[UUID, list[Final]] = field(default_factory=dict[UUID, list[Final]])
    # Jobs whose every copy was destroyed at once, with the reason (legitimate losses).
    destroyed: dict[UUID, str] = field(default_factory=dict[UUID, str])
    # Jobs left without a copy by a graceful shutdown (hand-off didn't complete).
    dropped_in_shutdown: dict[UUID, str] = field(default_factory=dict[UUID, str])
    handoffs: Counter[UUID] = field(default_factory=Counter[UUID])
    events: list[tuple[datetime, str]] = field(default_factory=list[tuple[datetime, str]])

    def runs_of(self, job_id: UUID) -> list[Run]:
        return [r for r in self.runs if r.job_id == job_id]

    def is_final(self, job_id: UUID) -> bool:
        return job_id in self.finals


# members and handlers


@dataclass(frozen=True, slots=True)
class HandlerOptions:
    """A handler every member registers. Its behaviour comes from the payload:

    - `work`: seconds the handler takes (on the member's clock)
    - `fail`: attempts up to this number raise (then it succeeds)
    - `block`: seconds the handler blocks the member's whole event loop first
    - `crash`: true: after `work`, the handler kills its own member, like a job that runs its pod
      out of memory
    """

    name: str = "h"
    durability: Durability = Durability.REPLICATED
    timeout: timedelta = timedelta(seconds=30)
    max_attempts: int = 3
    retry: Backoff = field(default_factory=lambda: Backoff(base=timedelta(seconds=5)))
    expires_after: timedelta | None = None


DEFAULT_HANDLERS: tuple[HandlerOptions, ...] = (
    HandlerOptions("h"),
    HandlerOptions("x", expires_after=timedelta(seconds=60)),
)


@dataclass(slots=True)
class SimMember:
    """One incarnation of one member."""

    member_id: str
    node_name: str | None
    clock: MemberClock
    node: Node
    metrics: Metrics
    alive: bool = True
    stopped_gracefully: bool = False
    events: list[tuple[datetime, MembershipEvent]] = field(
        default_factory=list[tuple[datetime, MembershipEvent]]
    )

    @property
    def incarnation(self) -> UUID:
        return self.node.incarnation

    def state_of(self, other: str) -> MemberState | None:
        return self.node.membership.view().state_of(other)

    def alive_peers(self) -> set[str]:
        return {m.member_id for m in self.node.membership.view().alive()}

    def event_kinds(self, about: str) -> list[str]:
        return [str(e.kind) for _, e in self.events if e.member.member_id == about]


type NodePlacement = Mapping[str, str] | Callable[[str, int], str | None] | None


def spread_over_nodes(count: int) -> Callable[[str, int], str | None]:
    """Placement: the i-th member created goes on `node-{i % count}`."""
    return lambda _member_id, index: f"node-{index % count}"


def one_node(name: str = "the-only-node") -> Callable[[str, int], str | None]:
    """Placement: every member on the same node."""
    return lambda _member_id, _index: name


class SimCluster:
    """N full members on one FakeClock and one SimNetwork. See the module docstring."""

    def __init__(
        self,
        members: int | Sequence[str] = 5,
        *,
        seed: int = 0,
        nodes: NodePlacement = None,
        handlers: Sequence[HandlerOptions] = DEFAULT_HANDLERS,
        latency: timedelta = timedelta(milliseconds=1),
        watchdog: bool = False,
        app: str | None = None,
        **settings: Any,
    ) -> None:
        self.seed = seed
        self.app = app  # the discovery's application fingerprint
        self.rng = random.Random(seed)
        self.clock = FakeClock()
        self.network = SimNetwork(self.clock, random.Random(self.rng.getrandbits(32)), latency)
        self.directory = SimDirectory()
        self.recorder = Recorder()
        self.handler_options = tuple(handlers)
        self.watchdog = watchdog
        self.settings_overrides = settings
        self.members: dict[str, SimMember] = {}  # current incarnation per member id
        self.history: list[SimMember] = []  # every incarnation ever started
        self.faults: set[str] = set()  # active fault labels, attached to runs
        self.crashes: set[asyncio.Task[None]] = set()  # kills started by crashing handlers
        self._initial = (
            [f"m{i}" for i in range(members)] if isinstance(members, int) else list(members)
        )
        self._nodes = nodes
        self._created = 0
        self.revision = "r0"  # the pod template revision new members get; a deploy bumps it
        self._next_id = len(self._initial)

    # building

    def _node_for(self, member_id: str, index: int) -> str | None:
        placement = self._nodes
        if placement is None:
            return f"node-{member_id}"
        if callable(placement):
            return placement(member_id, index)
        return placement.get(member_id)

    def _settings(self, discovery: Discovery) -> Settings:
        values: dict[str, Any] = {
            "app_name": "sim",
            "watchdog": False,
            "admin_port": 0,
            "shutdown_grace": timedelta(seconds=30),
            # not the real machine's memory: simulated members must not depend on it
            "memory_high_water": 1.0,
            "max_backup_bytes": 1 << 40,
        }
        values.update(self.settings_overrides)
        return Settings(discovery=discovery, **values)

    async def _build(self, member_id: str, node_name: str | None) -> SimMember:
        incarnation = UUID(int=self.rng.getrandbits(128), version=4)
        address = f"{member_id}:7946"
        peer = Peer(member_id, address, node=node_name, revision=self.revision)
        clock = MemberClock(self.clock)
        metrics = Metrics()
        node = await Node.build(
            self._settings(SimDiscovery(self.directory, peer, self.app)),
            self._handlers(member_id, incarnation, clock),
            clock=clock,
            rng=random.Random(self.rng.getrandbits(32)),
            hooks=self._hooks(member_id, incarnation, clock),
            metrics=metrics,
            transport=self.network.endpoint(member_id, incarnation, address, clock),
            member_id=member_id,
            incarnation=incarnation,
            watchdog=self.watchdog,
        )
        sm = SimMember(member_id, node_name, clock, node, metrics)
        node.membership.subscribe(lambda e: sm.events.append((self.clock.now(), e)))
        self.members[member_id] = sm
        self.history.append(sm)
        self._created += 1
        if member_id not in self.directory.peers:
            self.directory.add(peer)
        return sm

    def _handlers(self, member_id: str, incarnation: UUID, clock: MemberClock) -> Handlers:
        handlers = Handlers()
        for opts in self.handler_options:
            handlers.add(
                Handler(
                    name=opts.name,
                    func=self._handler(member_id, incarnation, clock),
                    timeout=opts.timeout,
                    max_attempts=opts.max_attempts,
                    retry=opts.retry,
                    expires_after=opts.expires_after,
                    durability=opts.durability,
                )
            )
        return handlers

    def _handler(
        self, member_id: str, incarnation: UUID, clock: MemberClock
    ) -> Callable[[dict[str, Any], JobContext], Coroutine[Any, Any, None]]:
        async def handler(payload: dict[str, Any], ctx: JobContext) -> None:
            run = Run(
                ctx.job_id,
                member_id,
                incarnation,
                ctx.attempt,
                clock.now(),
                faults=frozenset(self.faults),
            )
            self.recorder.runs.append(run)
            try:
                block = float(payload.get("block", 0))
                if block > 0:
                    await self._block(member_id, block)
                work = float(payload.get("work", 0))
                if work > 0:
                    await clock.sleep_until(clock.now() + timedelta(seconds=work))
                if payload.get("crash"):
                    await self._crash(member_id)
                if ctx.attempt <= int(payload.get("fail", 0)):
                    raise RuntimeError(f"planned failure of attempt {ctx.attempt}")
            except asyncio.CancelledError:
                self._end(
                    run, "cancelled" if self._alive(member_id, incarnation) else "interrupted"
                )
                raise
            except Exception:
                self._end(run, "failed")
                raise
            self._end(run, "succeeded")

        return handler

    def _end(self, run: Run, outcome: str) -> None:
        if run.outcome is None:
            run.outcome = outcome
            run.finished_at = self.clock.now()

    def _alive(self, member_id: str, incarnation: UUID) -> bool:
        sm = self.members.get(member_id)
        return sm is not None and sm.incarnation == incarnation and sm.alive

    def _hooks(self, member_id: str, incarnation: UUID, clock: MemberClock) -> dict:
        def final(job: Job) -> None:
            self.recorder.finals.setdefault(job.id, []).append(
                Final(job.id, member_id, incarnation, job.state.value, clock.now())
            )

        return {JobState.SUCCEEDED: final, JobState.DEAD: final, JobState.EXPIRED: final}

    async def _crash(self, member_id: str) -> None:
        """A handler that kills its member: wait here until the kill cancels us."""
        self.log(f"{member_id} killed by its own handler")
        killer = asyncio.get_running_loop().create_task(self.kill(member_id))
        self.crashes.add(killer)
        killer.add_done_callback(self.crashes.discard)
        await asyncio.Event().wait()

    async def _block(self, member_id: str, seconds: float) -> None:
        """A handler that blocks the event loop: the whole member freezes for `seconds`."""
        label = f"blocked:{member_id}"
        self.faults.add(label)
        self.log(f"{member_id} blocked by a handler for {seconds}s")
        self.pause(member_id)
        try:
            await self.clock.sleep_until(self.clock.now() + timedelta(seconds=seconds))
        finally:
            self.resume(member_id)
            self.faults.discard(label)

    # lifecycle

    def new_member_id(self) -> str:
        member_id = f"m{self._next_id}"
        self._next_id += 1
        return member_id

    async def start(self, converge: float = 30) -> None:
        """Build and start the initial members, then wait until every one sees all the others
        alive (at most `converge` seconds)."""
        built = [
            await self._build(mid, self._node_for(mid, i)) for i, mid in enumerate(self._initial)
        ]

        async def start_all() -> None:
            await asyncio.gather(*(sm.node.start() for sm in built))

        await self.run(start_all())
        await self.wait_until(self.converged, converge, "the members never converged")

    async def add(self, member_id: str | None = None, *, node: str | None = None) -> SimMember:
        """Start a new member (a new pod) and wait until it is ready and everyone sees it."""
        member_id = member_id or self.new_member_id()
        if node is None:
            node = self._node_for(member_id, self._created)
        sm = await self._build(member_id, node)
        await self.run(sm.node.start())
        self.log(f"{member_id} started (incarnation {sm.incarnation})")
        await self.wait_until(
            lambda: all(member_id in o.alive_peers() for o in self.live() if o is not sm),
            30,
            f"{member_id} never became alive everywhere",
        )
        return sm

    async def kill(self, *member_ids: str) -> None:
        """Crash these members at the same instant: memory lost, nothing said to anyone."""
        self._account_destroyed(member_ids, "killed")
        for mid in member_ids:
            self.log(f"{mid} killed")
            await self._teardown(self.members[mid])

    async def _teardown(self, sm: SimMember) -> None:
        sm.alive = False
        node = sm.node
        self.network.kill(sm.member_id)
        node.stopped = True
        sm.clock.kill()  # every timer of the process is gone, even if it was paused
        await cancel_tasks(node.tasks)
        await node.engine.shutdown(self.clock.now())
        if node.persistence is not None:
            await node.persistence.stop()
        await node.replication.stop()
        await node.membership.stop()

    async def restart(self, *member_ids: str) -> list[SimMember]:
        """Crash these members, then start a new incarnation of each at the same address (a
        container restart). Returns the new incarnations."""
        self._account_destroyed(member_ids, "restarted")
        old: list[SimMember] = []
        for mid in member_ids:
            self.log(f"{mid} restarting")
            sm = self.members[mid]
            old.append(sm)
            await self._teardown(sm)
        await self.advance(0.5)
        fresh = [await self._build(sm.member_id, sm.node_name) for sm in old]

        async def start_all() -> None:
            await asyncio.gather(*(sm.node.start() for sm in fresh))

        await self.run(start_all())
        return fresh

    def pause(self, member_id: str) -> None:
        """Freeze the process: its timers and handlers stop, its messages are held."""
        sm = self.members[member_id]
        self.network.pause(member_id)
        sm.clock.pause()

    def resume(self, member_id: str) -> None:
        """Unfreeze: messages that arrived meanwhile are handled before its timers fire."""
        sm = self.members[member_id]
        self.network.resume(member_id)
        sm.clock.resume()

    async def stop(self, *member_ids: str, grace: float | timedelta | None = None) -> None:
        """Graceful shutdown of these members at once (SIGTERM): discovery marks them leaving,
        node.stop() runs, then they leave discovery."""
        sms = [self.members[mid] for mid in member_ids]
        owned = {
            mid: {j.id for j in self.members[mid].node.engine.owned() if not is_final(j.state)}
            for mid in member_ids
        }
        holders = self._holders()
        for mid in member_ids:
            self.log(f"{mid} stopping gracefully")
            self.directory.set_leaving(mid)
        budget = None if grace is None else _seconds(grace)

        async def stop_all() -> None:
            await asyncio.gather(*(sm.node.stop(budget) for sm in sms))

        await self.run(stop_all(), limit=600)
        for sm in sms:
            sm.alive = False
            sm.stopped_gracefully = True
            self.network.kill(sm.member_id)
            self.directory.remove(sm.member_id)
            sm.clock.kill()
        # Hand-offs, and copies a shutdown left behind nowhere.
        for mid, jobs in owned.items():
            for job_id in jobs:
                new = self.owners_of(job_id)
                if new and mid not in new:
                    self.recorder.handoffs[job_id] += 1
        for job_id, before in holders.items():
            if before and not self.holders_of(job_id) and not self.recorder.is_final(job_id):
                self.recorder.dropped_in_shutdown[job_id] = (
                    f"every copy ({', '.join(sorted(before))}) left in a graceful shutdown "
                    f"of {', '.join(member_ids)}"
                )

    async def rolling_deploy(self, order: Iterable[str] | None = None) -> list[str]:
        """Replace every current member, one at a time, like a Kubernetes RollingUpdate with
        maxSurge 1 / maxUnavailable 0: start a new member, wait until it's ready, then stop
        one old member gracefully. Returns the new member ids."""
        old = list(order) if order is not None else sorted(m.member_id for m in self.live())
        if order is None:
            self.rng.shuffle(old)
        fresh: list[str] = []
        self.revision = f"r{int(self.revision[1:]) + 1}"
        self.log(f"rolling deploy: replacing {', '.join(old)}")
        for mid in old:
            sm = await self.add()
            fresh.append(sm.member_id)
            await self.stop(mid)
            await self.settle()
        return fresh

    async def scale_down(self, to: int, grace: float | timedelta | None = None) -> list[str]:
        """Stop all but `to` members at once (gracefully). Returns the stopped ids."""
        ids = sorted(m.member_id for m in self.live())
        self.rng.shuffle(ids)
        victims = sorted(ids[to:])
        self.log(f"scale down to {to}: stopping {', '.join(victims)}")
        await self.stop(*victims, grace=grace)
        return victims

    async def close(self) -> None:
        for sm in self.live():
            await self._teardown(sm)
        await self.network.close()

    # workload

    async def schedule(
        self,
        member: str,
        handler: str = "h",
        payload: Mapping[str, Any] | None = None,
        delay: float | timedelta = 60,
        durability: Durability | str | None = None,
    ) -> UUID | None:
        """Schedule one job on `member`. Returns its id once committed, or None when
        `schedule()` refused it (never committed)."""
        ids = await self.schedule_many(member, 1, handler, payload, delay, durability)
        return ids[0] if ids else None

    async def schedule_many(
        self,
        member: str,
        count: int,
        handler: str = "h",
        payload: Mapping[str, Any] | Callable[[int], Mapping[str, Any]] | None = None,
        delay: float | timedelta | Callable[[int], float] = 60,
        durability: Durability | str | None = None,
    ) -> list[UUID]:
        """Schedule `count` jobs on `member` concurrently. Returns the committed ids."""
        sm = self.members[member]
        engine = sm.node.engine
        opts = next(o for o in self.handler_options if o.name == handler)
        policy = opts.durability if durability is None else Durability.parse(durability)
        now = self.clock.now()
        delays = [_seconds(delay(i) if callable(delay) else delay) for i in range(count)]
        payloads = [
            dict(payload(i) if callable(payload) else (payload or {})) for i in range(count)
        ]

        async def one(i: int) -> UUID | None:
            try:
                return await engine.schedule(
                    handler, payloads[i], delay=delays[i], durability=durability
                )
            except (DurabilityNotSatisfied, SchedulerShuttingDown):
                return None

        async def all_of() -> list[UUID | None]:
            return list(await asyncio.gather(*(one(i) for i in range(count))))

        results = await self.run(all_of())
        committed: list[UUID] = []
        for i, job_id in enumerate(results):
            if job_id is None:
                self.recorder.refused += 1
                continue
            due = now + max(delays[i], timedelta())
            self.recorder.committed[job_id] = Committed(
                job_id=job_id,
                member=member,
                handler=handler,
                durability=policy,
                due_at=due,
                expires_at=None if opts.expires_after is None else due + opts.expires_after,
                max_attempts=opts.max_attempts,
                committed_at=self.clock.now(),
            )
            committed.append(job_id)
        return committed

    # driving time

    async def advance(self, seconds: float | timedelta) -> None:
        await self.clock.advance(_seconds(seconds))

    async def run[T](self, coro: Coroutine[Any, Any, T], limit: float = 300) -> T:
        """Run `coro` to completion, moving fake time from one wake-up to the next."""
        task = asyncio.get_running_loop().create_task(coro)
        await self.clock.settle()
        end = self.clock.now() + _seconds(limit)
        while not task.done():
            nxt = self.clock.next_wakeup()
            if nxt is None or nxt > end:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                raise AssertionError(
                    f"still running after {limit}s of fake time (seed {self.seed})"
                )
            await self.clock.advance_to(nxt)
        return task.result()

    async def wait_until(
        self, condition: Callable[[], bool], limit: float, what: str, step: float = 0.5
    ) -> float:
        """Advance in `step`s until `condition()`. Returns the seconds it took."""
        waited = 0.0
        while not condition():
            if waited >= limit:
                raise AssertionError(f"{what} within {limit}s (seed {self.seed})")
            await self.advance(step)
            waited += step
        return waited

    async def settle(self, limit: float = 120) -> float:
        """Advance until replication is quiet: no state change waiting for a backup, no job
        waiting for a new backup, and every copy count right. Returns the seconds it took
        (`limit` if it never got quiet)."""
        waited = 0.0
        await self.clock.settle()
        while not self.quiet():
            if waited >= limit:
                return waited
            await self.advance(1)
            waited += 1
        return waited

    def quiet(self) -> bool:
        for sm in self.live():
            rep = sm.node.replication
            if rep.pending_pushes() or rep.under_replicated:
                return False
            if sm.node.persistence is not None and sm.node.persistence.pending_writes():
                return False
        return not copy_problems(self)

    # inspection

    def log(self, what: str) -> None:
        self.recorder.events.append((self.clock.now(), what))

    def live(self) -> list[SimMember]:
        return [sm for sm in self.members.values() if sm.alive]

    def member(self, member_id: str) -> SimMember:
        return self.members[member_id]

    def converged(self) -> bool:
        """Every live member sees every other live member alive, and nobody else."""
        live = {sm.member_id for sm in self.live()}
        return all(sm.alive_peers() == live - {sm.member_id} for sm in self.live())

    def owners_of(self, job_id: UUID) -> list[str]:
        out: list[str] = []
        for sm in self.live():
            job = sm.node.engine.get(job_id)
            if job is not None and not is_final(job.state):
                out.append(sm.member_id)
        return out

    def backups_of(self, job_id: UUID) -> list[str]:
        return [sm.member_id for sm in self.live() if job_id in sm.node.replication.backups]

    @property
    def store(self) -> Any:
        """The store the members share (the `store=` setting), or None."""
        return self.settings_overrides.get("store")

    def in_store(self, job_id: UUID) -> bool:
        """The store holds this job and it isn't finished (memory stores only)."""
        job = None if self.store is None else self.store.jobs.get(job_id)
        return job is not None and not is_final(job.state)

    def holders_of(self, job_id: UUID) -> set[str]:
        return set(self.owners_of(job_id)) | set(self.backups_of(job_id))

    def pending(self) -> dict[UUID, list[str]]:
        """Every non-final job some live member owns, with its owners."""
        out: dict[UUID, list[str]] = {}
        for sm in self.live():
            for job in sm.node.engine.owned():
                if not is_final(job.state):
                    out.setdefault(job.id, []).append(sm.member_id)
        return out

    def _holders(self) -> dict[UUID, set[str]]:
        """Live members holding a copy (owned or backup) of every committed, unfinished job."""
        out: dict[UUID, set[str]] = {}
        for sm in self.live():
            for job in sm.node.engine.owned():
                if not is_final(job.state):
                    out.setdefault(job.id, set()).add(sm.member_id)
            for copy in sm.node.replication.backups.all():
                out.setdefault(copy.job.id, set()).add(sm.member_id)
        for job_id in self.recorder.committed:
            if not self.recorder.is_final(job_id):
                out.setdefault(job_id, set())
        return out

    def _account_destroyed(self, victims: Sequence[str], how: str) -> None:
        """Record the jobs whose last copies are on `victims`: a legitimate loss."""
        gone = set(victims)
        for job_id, holders in self._holders().items():
            if not holders or not holders <= gone or self.recorder.is_final(job_id):
                continue
            if self.in_store(job_id):
                continue  # the store has it: not lost, only unowned until someone claims it
            if job_id in self.recorder.destroyed:
                continue
            info = self.recorder.committed.get(job_id)
            policy = "unknown" if info is None else policy_name(info.durability)
            self.recorder.destroyed[job_id] = (
                f"{policy} job: every copy ({', '.join(sorted(holders))}) {how} together"
            )

    def metric(self, name: str, labels: Mapping[str, str] | None = None) -> float:
        """A counter summed over every incarnation that ever ran."""
        return sum(sm.metrics.counter(name, dict(labels or {})) for sm in self.history)

    def takeovers(self) -> Counter[str]:
        """Jobs taken over (not handed off), by reason, over every incarnation."""
        return Counter(
            {
                reason: n
                for reason in TAKEOVER_REASONS
                if (n := int(self.metric(TAKEOVERS, {"reason": reason})))
            }
        )
