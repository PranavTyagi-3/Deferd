"""Who is in the cluster, and whether they are alive.

There is no consensus: each pod keeps its own view, and views can differ for a moment.

How it works:

- Discovery says which peers might exist. Each new one is DISCOVERED; we send it a join
  request (JOINING while that is in flight). Every membership message carries the sender's full
  Member info, so any message from a peer tells us who it is.
- Every second we send a heartbeat to every peer, then re-check each peer's state:
  heard from in the last 3 s: ALIVE; silent for 3 s: SUSPECT; silent for 15 s: DEAD.
  A failed send, or Kubernetes reporting the peer's node as not ready, makes it SUSPECT
  until its next heartbeat.
- Before blaming a silent peer, we check our own event loop: if this process was frozen for
  longer than the suspect timeout, the silence was our fault, so the timers start over.
- A message from a known member_id with a new incarnation means the pod restarted: the old
  incarnation is retired (late messages from it are ignored) and RESTARTED is published.
- announce_leaving() tells every peer we are shutting down; later heartbeats say so too, in
  case that message was lost. A peer with deletionTimestamp set (from discovery) is also
  leaving. Leaving members are never picked as backups.
- A peer that disappears from discovery becomes LEFT if it was leaving, otherwise DEAD, and is
  dropped. A leaving peer that stays silent until the dead timeout is LEFT too.

"Joined" (wait_joined): the first discovery list arrived and we tried to join every peer in it,
whatever the outcome, or join_timeout passed since start().
"""

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID

from deferd.clock import Clock
from deferd.cluster.discovery.base import Discovery, Peer
from deferd.cluster.member import UNKNOWN_INCARNATION, UNKNOWN_STARTED_AT, Member
from deferd.cluster.network.base import Sender, Transport, TransportError
from deferd.cluster.network.wire import Message, message

log = logging.getLogger("deferd.cluster.membership")


class MemberState(StrEnum):
    DISCOVERED = "discovered"
    JOINING = "joining"
    ALIVE = "alive"
    SUSPECT = "suspect"
    DEAD = "dead"
    LEAVING = "leaving"
    LEFT = "left"


class EventKind(StrEnum):
    JOINED = "joined"  # became alive: first contact, or heard from again after suspect/dead
    SUSPECTED = "suspected"
    FAILED = "failed"
    RESTARTED = "restarted"  # same member_id, new incarnation
    LEAVING = "leaving"
    LEFT = "left"


EVENT_FOR_STATE = {
    MemberState.ALIVE: EventKind.JOINED,
    MemberState.SUSPECT: EventKind.SUSPECTED,
    MemberState.DEAD: EventKind.FAILED,
    MemberState.LEAVING: EventKind.LEAVING,
    MemberState.LEFT: EventKind.LEFT,
}


@dataclass(frozen=True, slots=True)
class MembershipEvent:
    kind: EventKind
    member: Member
    previous: Member | None = None  # the old incarnation, for RESTARTED


@dataclass(frozen=True, slots=True)
class View:
    """A snapshot of membership. `members` doesn't include `me`.

    Peers never heard from have a placeholder Member with UNKNOWN_INCARNATION.
    """

    me: Member
    members: dict[str, tuple[Member, MemberState]]

    def state_of(self, member_id: str) -> MemberState | None:
        entry = self.members.get(member_id)
        return None if entry is None else entry[1]

    def alive(self) -> list[Member]:
        """ALIVE members, sorted by member_id."""
        return [
            member
            for _, (member, state) in sorted(self.members.items())
            if state is MemberState.ALIVE
        ]


# Messages: every one carries the sender's Member info.


@dataclass(slots=True)
class MemberInfo(Message):
    member: dict[str, Any]  # Member.to_dict()
    leaving: bool = False


@message("cluster.heartbeat")
@dataclass(slots=True)
class Heartbeat(MemberInfo):
    pass


@message("cluster.join")
@dataclass(slots=True)
class JoinRequest(MemberInfo):
    pass


@message("cluster.join_reply")
@dataclass(slots=True)
class JoinReply(MemberInfo):
    pass


@message("cluster.leaving")
@dataclass(slots=True)
class Leaving(MemberInfo):
    pass


class Record:
    """What we know about one peer."""

    def __init__(self, member: Member, state: MemberState, peer: Peer | None = None) -> None:
        self.member = member  # a placeholder until we hear from it
        self.state = state
        self.peer = peer  # the latest discovery entry; None if discovery doesn't list it
        self.known = False  # heard from this incarnation directly
        self.joining = False
        self.said_leaving = False  # it told us it is shutting down
        self.last_heard = 0.0  # clock.monotonic()
        self.suspected = False  # a hint (failed send, node not ready) until the next heartbeat

    @property
    def leaving(self) -> bool:
        return self.said_leaving or (self.peer is not None and self.peer.leaving)


class Membership:
    def __init__(
        self,
        me: Member,
        discovery: Discovery,
        transport: Transport,
        clock: Clock,
        self_lag: Callable[[], timedelta] = lambda: timedelta(),
        heartbeat_interval: timedelta = timedelta(seconds=1),
        suspect_after: timedelta = timedelta(seconds=3),
        dead_after: timedelta = timedelta(seconds=15),
        join_timeout: timedelta = timedelta(seconds=10),
    ) -> None:
        if not timedelta() < suspect_after <= dead_after:
            raise ValueError("need 0 < suspect_after <= dead_after")
        self.me = me
        self.discovery = discovery
        self.transport = transport
        self.clock = clock
        self.self_lag = self_lag  # how long our own event loop was blocked recently
        self.interval = heartbeat_interval
        self.suspect_after = suspect_after.total_seconds()
        self.dead_after = dead_after.total_seconds()
        self.join_timeout = join_timeout

        self.records: dict[str, Record] = {}
        self.retired: set[tuple[str, UUID]] = set()  # (member_id, incarnation) gone for good
        self.listeners: list[Callable[[MembershipEvent], None]] = []
        self.leaving = False
        self.running = False
        self.subscribed = False
        self.tasks: set[asyncio.Task] = set()
        self.joined_event = asyncio.Event()
        self.got_first_list = False
        self.first_joins: set[str] = set()  # peers from the first list we haven't tried yet
        self.forgiven_at = float("-inf")  # when we last forgave our own pause
        self.peers_sent: dict[str, str] | None = None

    # Public

    @property
    def joined(self) -> bool:
        return self.joined_event.is_set()

    def view(self) -> View:
        return View(self.me, {mid: (r.member, r.state) for mid, r in self.records.items()})

    def subscribe(self, listener: Callable[[MembershipEvent], None]) -> None:
        """Listeners are called synchronously, in order. Their exceptions are logged."""
        self.listeners.append(listener)

    async def start(self) -> None:
        if self.running:
            return
        self.running = True
        if not self.subscribed:
            for message_type in (Heartbeat, JoinRequest, JoinReply, Leaving):
                self.transport.subscribe(message_type, self.on_message)
            self.subscribed = True
        self._spawn(self._watch_discovery())
        self._spawn(self._heartbeat_loop())
        self._spawn(self._join_deadline())

    async def stop(self) -> None:
        self.running = False
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.tasks.clear()

    async def wait_joined(self) -> None:
        await self.joined_event.wait()

    async def announce_leaving(self) -> None:
        """Tell every peer we are shutting down. Nobody picks us as a backup after this."""
        if self.leaving:
            return
        self.leaving = True
        msg = Leaving(self.me.to_dict(), leaving=True)
        await asyncio.gather(*(self._send(mid, msg) for mid in sorted(self.records)))

    def suspect(self, member_id: str) -> None:
        """A hint that a peer may be down (a failed send, its node not ready)."""
        rec = self.records.get(member_id)
        if rec is None or not rec.known:
            return
        rec.suspected = True
        self._evaluate(rec)

    # Background tasks

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.error("membership task failed", exc_info=task.exception())

    async def _watch_discovery(self) -> None:
        async for peers in self.discovery.watch():
            self._on_peer_list(peers)

    async def _heartbeat_loop(self) -> None:
        next_at = self.clock.now()
        while True:
            await self.clock.sleep_until(next_at)
            msg = Heartbeat(self.me.to_dict(), leaving=self.leaving)
            for mid in sorted(self.records):
                await self._send(mid, msg)
            for rec in list(self.records.values()):
                self._evaluate(rec)
            next_at += self.interval
            now = self.clock.now()
            if next_at <= now:  # we fell behind; don't send a burst to catch up
                next_at = now + self.interval

    async def _join_deadline(self) -> None:
        await self.clock.sleep_until(self.clock.now() + self.join_timeout)
        if not self.joined:
            waiting = ", ".join(sorted(self.first_joins)) or "a discovery list"
            log.info("join timeout: proceeding without %s", waiting)
            self.joined_event.set()

    async def _join(self, member_id: str) -> None:
        rec = self.records.get(member_id)
        if rec is not None:
            rec.joining = True
            self._evaluate(rec)
        try:
            msg = JoinRequest(self.me.to_dict(), leaving=self.leaving)
            reply = await self.transport.request(member_id, msg, self.join_timeout)
            if isinstance(reply, MemberInfo):
                self._on_info(reply)
        except TransportError as e:
            log.debug("join %s failed: %s", member_id, e)
            self.suspect(member_id)
        finally:
            rec = self.records.get(member_id)
            if rec is not None:
                rec.joining = False
                self._evaluate(rec)
            self.first_joins.discard(member_id)
            self._check_joined()

    def _check_joined(self) -> None:
        if self.got_first_list and not self.first_joins and not self.joined:
            self.joined_event.set()

    # Discovery

    def _on_peer_list(self, peer_list: list[Peer]) -> None:
        peers = {p.member_id: p for p in peer_list if p.member_id != self.me.member_id}
        new = []
        for mid, peer in peers.items():
            rec = self.records.get(mid)
            if rec is None:
                rec = Record(placeholder(peer), MemberState.DISCOVERED, peer)
                self.records[mid] = rec
                new.append(mid)
            else:
                rec.peer = peer
                rec.member = (
                    fill_from_discovery(rec.member, peer) if rec.known else placeholder(peer)
                )
            self._evaluate(rec)
        for mid, rec in list(self.records.items()):
            if rec.peer is not None and mid not in peers:
                self._remove(rec)
        self._update_transport()
        if not self.got_first_list:
            self.got_first_list = True
            self.first_joins = set(new)
        for mid in new:
            self._spawn(self._join(mid))
        self._check_joined()

    def _remove(self, rec: Record) -> None:
        if rec.known:
            if rec.leaving:
                self._set_state(rec, MemberState.LEFT)
            elif rec.state is not MemberState.LEFT:
                self._set_state(rec, MemberState.DEAD)
            self.retired.add((rec.member.member_id, rec.member.incarnation))
        del self.records[rec.member.member_id]

    def _update_transport(self) -> None:
        peers = {mid: rec.member.address for mid, rec in self.records.items()}
        if peers != self.peers_sent:
            self.transport.set_peers(peers)
            self.peers_sent = peers

    # Messages

    async def on_message(self, sender: Sender, msg: Message) -> Message | None:
        if not self.running or not isinstance(msg, MemberInfo):
            return None
        self._on_info(msg)
        if isinstance(msg, JoinRequest):
            return JoinReply(self.me.to_dict(), leaving=self.leaving)
        return None

    def _on_info(self, info: MemberInfo) -> None:
        member = Member.from_dict(info.member)
        mid = member.member_id
        if mid == self.me.member_id or (mid, member.incarnation) in self.retired:
            return
        rec = self.records.get(mid)
        if rec is None:  # heard from it before discovery listed it
            rec = Record(member, MemberState.DISCOVERED)
            self.records[mid] = rec
        if rec.known and rec.member.incarnation != member.incarnation:
            if member.started_at < rec.member.started_at:
                return  # a late message from an older incarnation
            self._restarted(rec, member, info.leaving)
        else:
            rec.known = True
            rec.member = fill_from_discovery(member, rec.peer)
            rec.said_leaving = rec.said_leaving or info.leaving
            self._heard(rec)
            self._evaluate(rec)
        self._update_transport()

    def _restarted(self, rec: Record, member: Member, leaving: bool) -> None:
        previous = rec.member
        self.retired.add((previous.member_id, previous.incarnation))
        rec.member = fill_from_discovery(member, rec.peer)
        rec.said_leaving = leaving
        self._heard(rec)
        rec.state = MemberState.DISCOVERED  # a new process: even LEFT starts over
        rec.state = self._target_state(rec) or rec.state
        log.info(
            "%s restarted: incarnation %s -> %s",
            previous.member_id,
            previous.incarnation,
            member.incarnation,
        )
        self._publish(MembershipEvent(EventKind.RESTARTED, rec.member, previous))

    async def _send(self, member_id: str, msg: Message) -> None:
        try:
            await self.transport.send(member_id, msg)
        except TransportError as e:
            log.debug("send %s to %s failed: %s", msg.type, member_id, e)
            self.suspect(member_id)

    # States

    def _heard(self, rec: Record) -> None:
        rec.last_heard = self.clock.monotonic()
        rec.suspected = False

    def _silence_state(self, rec: Record) -> MemberState:
        silence = self.clock.monotonic() - rec.last_heard
        if silence >= self.dead_after:
            return MemberState.DEAD
        if silence >= self.suspect_after:
            return MemberState.SUSPECT
        return MemberState.ALIVE

    def _forgive_own_pause(self) -> bool:
        """If our own event loop was frozen longer than the suspect timeout, restart every
        peer's silence timer instead of blaming them. Each pause is forgiven once."""
        lag = self.self_lag().total_seconds()
        if lag <= self.suspect_after:
            return False
        now = self.clock.monotonic()
        if now - lag < self.forgiven_at:
            return False  # already forgave this pause
        log.warning(
            "this process was frozen for %.1fs; restarting failure timers instead of "
            "blaming %d peer(s)",
            lag,
            len(self.records),
        )
        for rec in self.records.values():
            if rec.known:
                rec.last_heard = max(rec.last_heard, now)
        self.forgiven_at = now
        return True

    def _health(self, rec: Record) -> MemberState:
        """ALIVE, SUSPECT or DEAD, from silence and hints."""
        health = self._silence_state(rec)
        if health is not MemberState.ALIVE and self._forgive_own_pause():
            health = self._silence_state(rec)
        if health is MemberState.ALIVE and rec.suspected:
            return MemberState.SUSPECT
        return health

    def _target_state(self, rec: Record) -> MemberState | None:
        """The state the record should be in now; None to leave it as is."""
        if rec.state is MemberState.LEFT:
            return None
        if not rec.known:
            return MemberState.JOINING if rec.joining else MemberState.DISCOVERED
        health = self._health(rec)
        if rec.leaving:
            return MemberState.LEFT if health is MemberState.DEAD else MemberState.LEAVING
        return health

    def _evaluate(self, rec: Record) -> None:
        target = self._target_state(rec)
        if target is not None:
            self._set_state(rec, target)

    def _set_state(self, rec: Record, state: MemberState) -> None:
        if rec.state is state:
            return
        log.info("%s: %s -> %s", rec.member.member_id, rec.state, state)
        rec.state = state
        if state is MemberState.DEAD:
            # A long silence may be a stuck connection (a partition can leave TCP connections
            # open but stalled), so start a fresh one. Not on SUSPECT: a peer that is only slow
            # still has requests in flight on that connection.
            self.transport.reset(rec.member.member_id)
        kind = EVENT_FOR_STATE.get(state)
        if kind is not None:
            self._publish(MembershipEvent(kind, rec.member))

    def _publish(self, event: MembershipEvent) -> None:
        for listener in list(self.listeners):
            try:
                listener(event)
            except Exception:
                log.exception("membership listener %r failed on %s", listener, event.kind)


def placeholder(peer: Peer) -> Member:
    """A Member for a peer we only know from discovery."""
    return Member(
        member_id=peer.member_id,
        incarnation=UNKNOWN_INCARNATION,
        address=peer.address,
        node=peer.node,
        zone=peer.zone,
        started_at=UNKNOWN_STARTED_AT,
        protocol_version=0,
        revision=peer.revision,
    )


def fill_from_discovery(member: Member, peer: Peer | None) -> Member:
    """Fill in what the member didn't tell us itself (e.g. a zone only Kubernetes knows)."""
    if peer is None:
        return member
    return Member(
        member_id=member.member_id,
        incarnation=member.incarnation,
        address=member.address,
        node=member.node if member.node is not None else peer.node,
        zone=member.zone if member.zone is not None else peer.zone,
        started_at=member.started_at,
        protocol_version=member.protocol_version,
        labels=member.labels,
        revision=member.revision if member.revision is not None else peer.revision,
    )
