"""In-memory helpers for membership tests: a loopback Transport, a freezable clock, a
discovery fed by the test, and a small cluster harness. Everything is driven by FakeClock.
"""

import asyncio
import random
from collections.abc import AsyncIterator, Coroutine, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from deferd.clock import Clock
from deferd.cluster.discovery.base import Discovery, Peer
from deferd.cluster.member import Member
from deferd.cluster.membership import Membership, MembershipEvent, MemberState
from deferd.cluster.network.base import Handler, Sender, Transport, TransportError
from deferd.cluster.network.wire import Message
from deferd.testing import FakeClock

LATENCY = timedelta(milliseconds=5)

_DROPPED = object()


class LoopbackNetwork:
    """Delivers messages between LoopbackTransports after `latency`.

    - `down`: the process is gone; messages to it vanish (requests time out).
    - `frozen`: the process is paused; messages to or from it vanish.
    - `refusing`: sends to it raise TransportError at once, like a refused connection.
    """

    def __init__(self, clock: FakeClock, latency: timedelta = LATENCY) -> None:
        self.clock = clock
        self.latency = latency
        self.endpoints: dict[str, LoopbackTransport] = {}
        self.down: set[str] = set()
        self.frozen: set[str] = set()
        self.refusing: set[str] = set()
        self._tasks: set[asyncio.Task[Any]] = set()

    def endpoint(self, member_id: str, incarnation: UUID) -> "LoopbackTransport":
        transport = LoopbackTransport(self, Sender(member_id, incarnation))
        self.endpoints[member_id] = transport
        return transport

    def spawn[T](self, coro: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def close(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def deliver(self, sender: Sender, to: str, message: Message) -> object:
        """The handler's reply, or `_DROPPED` if the message vanished."""
        await self.clock.sleep_until(self.clock.now() + self.latency)
        target = self.endpoints.get(to)
        if (
            target is None
            or to in self.down
            or to in self.frozen
            or sender.member_id in self.frozen
            or sender.member_id in self.down
        ):
            return _DROPPED
        handlers = target.handlers.get(message.type, [])
        reply: Message | None = None
        for handler in handlers:
            result = await handler(sender, message)
            if result is not None:
                reply = result
        return reply


class LoopbackTransport(Transport):
    def __init__(self, network: LoopbackNetwork, me: Sender) -> None:
        self._network = network
        self.me = me
        self.peers: dict[str, str] = {}
        self.handlers: dict[str, list[Handler]] = {}
        self.resets: list[str] = []

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    def set_peers(self, peers: dict[str, str]) -> None:
        self.peers = dict(peers)

    def reset(self, peer: str) -> None:
        self.resets.append(peer)

    def _check(self, to: str) -> None:
        if to not in self.peers:
            raise TransportError(f"unknown peer {to}")
        if to in self._network.refusing:
            raise TransportError(f"{to}: connection refused")

    async def send(self, to: str, message: Message) -> None:
        self._check(to)
        self._network.spawn(self._network.deliver(self.me, to, message))

    async def request(self, to: str, message: Message, timeout: timedelta) -> Message:
        self._check(to)
        clock = self._network.clock
        delivery = self._network.spawn(self._network.deliver(self.me, to, message))
        timer = self._network.spawn(clock.sleep_until(clock.now() + timeout))
        done, _ = await asyncio.wait({delivery, timer}, return_when=asyncio.FIRST_COMPLETED)
        if delivery in done:
            reply = delivery.result()
            if isinstance(reply, Message):
                timer.cancel()
                return reply
            if reply is not _DROPPED:
                timer.cancel()
                raise TransportError(f"{to} sent no reply to {message.type}")
            await timer  # dropped: the caller only finds out at the timeout
        delivery.cancel()
        raise TransportError(f"{to}: request {message.type} timed out")

    def subscribe(self, message_type: type[Message], handler: Handler) -> None:
        self.handlers.setdefault(message_type.type, []).append(handler)


class FreezableClock(Clock):
    """A view of a shared FakeClock for one member; while frozen, its sleepers don't wake."""

    def __init__(self, inner: FakeClock) -> None:
        self._inner = inner
        self._running = asyncio.Event()
        self._running.set()

    def now(self) -> datetime:
        return self._inner.now()

    def monotonic(self) -> float:
        return self._inner.monotonic()

    async def sleep_until(self, t: datetime) -> None:
        await self._inner.sleep_until(t)
        await self._running.wait()

    def freeze(self) -> None:
        self._running.clear()

    def unfreeze(self) -> None:
        self._running.set()


class QueueDiscovery(Discovery):
    """Discovery whose snapshots the test publishes."""

    def __init__(self, me: Peer, snapshot: list[Peer]) -> None:
        self._me = me
        self._snapshot = snapshot
        self._queues: list[asyncio.Queue[list[Peer]]] = []

    async def self_info(self) -> Peer:
        return self._me

    async def watch(self) -> AsyncIterator[list[Peer]]:
        queue: asyncio.Queue[list[Peer]] = asyncio.Queue()
        self._queues.append(queue)
        try:
            yield self._snapshot
            while True:
                yield await queue.get()
        finally:
            self._queues.remove(queue)

    def publish(self, snapshot: list[Peer]) -> None:
        self._snapshot = snapshot
        for queue in self._queues:
            queue.put_nowait(snapshot)


class Lag:
    def __init__(self) -> None:
        self.value = timedelta()

    def __call__(self) -> timedelta:
        return self.value


@dataclass
class Node:
    member: Member
    membership: Membership
    transport: LoopbackTransport
    discovery: QueueDiscovery
    clock: FreezableClock
    lag: Lag
    events: list[MembershipEvent] = field(default_factory=list[MembershipEvent])

    @property
    def id(self) -> str:
        return self.member.member_id

    def state_of(self, member_id: str) -> MemberState | None:
        return self.membership.view().state_of(member_id)

    def kinds(self, about: str) -> list[str]:
        return [str(e.kind) for e in self.events if e.member.member_id == about]


class Cluster:
    def __init__(self, clock: FakeClock, ids: Iterable[str], seed: int = 1) -> None:
        self.clock = clock
        self.network = LoopbackNetwork(clock)
        self.rng = random.Random(seed)
        self.ids = list(ids)
        self.peers = {
            mid: Peer(mid, f"10.0.0.{i + 1}:7946", node=f"host-{i + 1}")
            for i, mid in enumerate(self.ids)
        }
        self.nodes: dict[str, Node] = {}

    def snapshot(self) -> list[Peer]:
        return list(self.peers.values())

    def build(self, member_id: str) -> Node:
        peer = self.peers[member_id]
        member = Member(
            member_id=member_id,
            incarnation=UUID(int=self.rng.getrandbits(128), version=4),
            address=peer.address,
            node=peer.node,
            zone=None,
            started_at=self.clock.now(),
            protocol_version=1,
        )
        clock = FreezableClock(self.clock)
        lag = Lag()
        transport = self.network.endpoint(member_id, member.incarnation)
        discovery = QueueDiscovery(peer, self.snapshot())
        membership = Membership(member, discovery, transport, clock, self_lag=lag)
        node = Node(member, membership, transport, discovery, clock, lag)
        membership.subscribe(node.events.append)
        self.nodes[member_id] = node
        return node

    async def start(self, *member_ids: str) -> None:
        for mid in member_ids or self.ids:
            self.network.down.discard(mid)
            node = self.build(mid)
            await node.membership.start()
        await self.clock.settle()

    def live(self) -> list[Node]:
        return [n for mid, n in self.nodes.items() if mid not in self.network.down]

    async def kill(self, member_id: str) -> Node:
        node = self.nodes[member_id]
        self.network.down.add(member_id)
        await node.membership.stop()
        return node

    def freeze(self, member_id: str) -> None:
        self.network.frozen.add(member_id)
        self.nodes[member_id].clock.freeze()

    def unfreeze(self, member_id: str) -> None:
        self.network.frozen.discard(member_id)
        self.nodes[member_id].clock.unfreeze()

    def publish_peers(self) -> None:
        snapshot = self.snapshot()
        for node in self.live():
            node.discovery.publish(snapshot)

    async def close(self) -> None:
        for node in self.nodes.values():
            await node.membership.stop()
        await self.network.close()
