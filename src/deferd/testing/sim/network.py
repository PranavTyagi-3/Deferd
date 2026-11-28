"""A simulated network for tests: many members in one process, on one FakeClock.

SimTransport implements the Transport interface, so cluster code can't tell it from TCP. All
randomness comes from a seeded generator and all time from the FakeClock, so a run replays
exactly from its seed. Nothing arrives until the test moves the clock.

Messages travel as objects, deep-copied so sender and receiver never share state. A request and
its reply cross the network separately, so faults can hit either one.

Faults: drop_rate, duplicate_rate, reorder_jitter, partition(), block(), kill(), pause().
"""

import asyncio
import copy
import itertools
import random
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, NamedTuple
from uuid import UUID

from deferd.clock import Clock
from deferd.cluster.network.base import Handler, Sender, Transport, TransportError
from deferd.cluster.network.wire import Message
from deferd.testing.fake_clock import FakeClock


class NetworkRecord(NamedTuple):
    """One entry of `SimNetwork.log`. `type_name` is "error" for a failed-request reply."""

    time: float  # seconds since the clock's start (clock.monotonic())
    kind: str  # "delivered", "dropped" or "duplicated"
    sender: str
    receiver: str
    type_name: str


_Deliver = Callable[["SimTransport"], None]
_Reply = Message | TransportError


@dataclass(slots=True)
class _Packet:
    src: "SimTransport"
    dst: "SimTransport | str"  # an endpoint (replies) or an address resolved on arrival
    dst_label: str
    type_name: str
    deliver: _Deliver


class SimNetwork:
    def __init__(
        self,
        clock: FakeClock,
        rng: random.Random,
        latency: timedelta = timedelta(milliseconds=1),
    ) -> None:
        self.clock = clock
        self.rng = rng
        self.latency = latency
        self.drop_rate = 0.0
        self.duplicate_rate = 0.0
        self.reorder_jitter = timedelta()
        self.log: list[NetworkRecord] = []
        self._by_address: dict[str, SimTransport] = {}
        self._partition: list[frozenset[str]] = []
        self._blocked: set[frozenset[str]] = set()
        self._paused: set[str] = set()
        self._held_in: dict[str, list[_Packet]] = {}
        self._held_out: dict[str, list[_Packet]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

    # Endpoints

    def endpoint(
        self,
        member_id: str,
        incarnation: UUID,
        address: str,
        clock: Clock | None = None,
    ) -> "SimTransport":
        """A new endpoint at `address`. Reusing an address models a restart there.

        `clock` times this endpoint's request timeouts: the member's own clock, so a frozen
        member's requests don't time out (and its code doesn't resume) while it is paused.
        Default: the network's clock.
        """
        ep = SimTransport(self, member_id, incarnation, address, clock)
        self._by_address[address] = ep
        return ep

    # Faults

    def partition(self, *groups: set[str]) -> None:
        """Block delivery between different groups. Unlisted members form one implicit group."""
        self._partition = [frozenset(g) for g in groups]

    def heal(self) -> None:
        """Remove the partition and every per-link block."""
        self._partition = []
        self._blocked.clear()

    def block(self, a: str, b: str) -> None:
        """Block the link between `a` and `b` in both directions."""
        self._blocked.add(frozenset((a, b)))

    def unblock(self, a: str, b: str) -> None:
        self._blocked.discard(frozenset((a, b)))

    def kill(self, member_id: str) -> None:
        """Crash every endpoint of `member_id`: all traffic dropped, pending requests fail."""
        self._paused.discard(member_id)
        self._held_in.pop(member_id, None)
        self._held_out.pop(member_id, None)
        for ep in list(self._by_address.values()):
            if ep.member_id == member_id:
                ep._die("killed")

    def pause(self, member_id: str) -> None:
        """Freeze the member: hold messages to and from it until `resume`."""
        self._paused.add(member_id)

    def resume(self, member_id: str) -> None:
        """Unfreeze: held incoming messages are delivered now, held outgoing ones are sent."""
        self._paused.discard(member_id)
        for packet in self._held_in.pop(member_id, []):
            self._arrive(packet)
        for packet in self._held_out.pop(member_id, []):
            self._route(packet)

    async def close(self) -> None:
        """Cancel everything in flight. Call at the end of a test."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    # Internals

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _record(self, kind: str, sender: str, receiver: str, type_name: str) -> None:
        self.log.append(NetworkRecord(self.clock.monotonic(), kind, sender, receiver, type_name))

    def _group(self, member_id: str) -> int:
        for i, g in enumerate(self._partition):
            if member_id in g:
                return i
        return -1

    def _cut(self, a: str, b: str) -> bool:
        if frozenset((a, b)) in self._blocked:
            return True
        return bool(self._partition) and self._group(a) != self._group(b)

    def _route(self, packet: _Packet) -> None:
        """Take a packet from the sender: apply drop/duplicate/jitter, schedule arrival."""
        src = packet.src
        if src.killed:
            self._record("dropped", src.member_id, packet.dst_label, packet.type_name)
            return
        if src.member_id in self._paused:
            self._held_out.setdefault(src.member_id, []).append(packet)
            return
        if self.drop_rate > 0 and self.rng.random() < self.drop_rate:
            self._record("dropped", src.member_id, packet.dst_label, packet.type_name)
            return
        copies = 1
        if self.duplicate_rate > 0 and self.rng.random() < self.duplicate_rate:
            copies = 2
            self._record("duplicated", src.member_id, packet.dst_label, packet.type_name)
        for _ in range(copies):
            delay = self.latency
            if self.reorder_jitter > timedelta():
                delay += self.reorder_jitter * self.rng.random()
            self._spawn(self._travel(packet, self.clock.now() + delay))

    async def _travel(self, packet: _Packet, arrival: datetime) -> None:
        await self.clock.sleep_until(arrival)
        self._arrive(packet)

    def _arrive(self, packet: _Packet) -> None:
        src, dst = packet.src, packet.dst
        if isinstance(dst, str):
            dst = self._by_address.get(dst)
        label = dst.member_id if dst is not None else packet.dst_label
        if (
            dst is None
            or src.killed
            or dst.killed
            or not dst.started
            or self._cut(src.member_id, dst.member_id)
        ):
            self._record("dropped", src.member_id, label, packet.type_name)
            return
        if dst.member_id in self._paused:
            self._held_in.setdefault(dst.member_id, []).append(
                _Packet(src, dst, label, packet.type_name, packet.deliver)
            )
            return
        self._record("delivered", src.member_id, label, packet.type_name)
        packet.deliver(dst)


class SimTransport(Transport):
    """One member's endpoint on the simulated network."""

    def __init__(
        self,
        network: SimNetwork,
        member_id: str,
        incarnation: UUID,
        address: str,
        clock: Clock | None = None,
    ) -> None:
        self._network = network
        self._clock: Clock = clock if clock is not None else network.clock
        self.member_id = member_id
        self.incarnation = incarnation
        self.address = address
        self.started = False
        self.killed = False
        self._peers: dict[str, str] = {}
        self._handlers: dict[str, Handler] = {}
        self._pending: dict[int, asyncio.Future[_Reply]] = {}
        self._handler_tasks: set[asyncio.Task[None]] = set()
        self._corr = itertools.count(1)

    async def start(self) -> None:
        if self.killed:
            raise TransportError("endpoint was killed")
        self.started = True

    async def stop(self) -> None:
        self._die("stopped")

    def set_peers(self, peers: dict[str, str]) -> None:
        self._peers = dict(peers)

    def reset(self, peer: str) -> None:
        pass  # simulated links don't stall: partitions drop messages instead

    def subscribe(self, message_type: type[Message], handler: Handler) -> None:
        self._handlers[message_type.type] = handler

    async def send(self, to: str, message: Message) -> None:
        self._route_to(to, message, self._deliver_to_handler(message, None))

    async def request(self, to: str, message: Message, timeout: timedelta) -> Message:
        corr = next(self._corr)
        fut: asyncio.Future[_Reply] = asyncio.get_running_loop().create_future()
        self._pending[corr] = fut
        try:
            self._route_to(to, message, self._deliver_to_handler(message, corr))
        except TransportError:
            self._pending.pop(corr, None)
            raise
        clock = self._clock
        timer = asyncio.get_running_loop().create_task(clock.sleep_until(clock.now() + timeout))
        try:
            await asyncio.wait({fut, timer}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            timer.cancel()
            self._pending.pop(corr, None)
        if not fut.done():
            raise TransportError(f"request to {to} timed out")
        reply = fut.result()
        if isinstance(reply, TransportError):
            raise reply
        return reply

    # Internals

    def _route_to(self, to: str, message: Message, deliver: _Deliver) -> None:
        if not self.started or self.killed:
            raise TransportError("transport is not running")
        address = self._peers.get(to)
        if address is None:
            raise TransportError(f"unknown peer {to!r}")
        packet = _Packet(self, address, to, message.type, deliver)
        self._network._route(packet)

    def _deliver_to_handler(self, message: Message, corr: int | None) -> _Deliver:
        payload = copy.deepcopy(message)
        sender = Sender(self.member_id, self.incarnation)
        requester = self if corr is not None else None

        def deliver(dst: SimTransport) -> None:
            dst._run_handler(sender, copy.deepcopy(payload), requester, corr)

        return deliver

    def _run_handler(
        self, sender: Sender, message: Message, requester: "SimTransport | None", corr: int | None
    ) -> None:
        handler = self._handlers.get(message.type)

        async def run() -> None:
            reply: _Reply | None = None
            if handler is None:
                reply = TransportError(f"unsupported message type {message.type!r}")
            else:
                try:
                    result = await handler(sender, message)
                    reply = copy.deepcopy(result) if result is not None else None
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    reply = TransportError(f"handler failed: {exc!r}")
                if reply is None and requester is not None:
                    reply = TransportError("handler returned no reply")
            if requester is None or corr is None or reply is None:
                return
            self._send_reply(requester, corr, reply)

        task = self._network._spawn(run())
        self._handler_tasks.add(task)
        task.add_done_callback(self._handler_tasks.discard)

    def _send_reply(self, requester: "SimTransport", corr: int, reply: _Reply) -> None:
        name = "error" if isinstance(reply, TransportError) else reply.type

        def deliver(dst: SimTransport) -> None:
            fut = dst._pending.get(corr)
            if fut is not None and not fut.done():
                fut.set_result(reply)

        packet = _Packet(self, requester, requester.member_id, name, deliver)
        self._network._route(packet)

    def _die(self, why: str) -> None:
        """Stop delivering, cancel handlers, and fail pending requests."""
        self.started = False
        if why == "killed":
            self.killed = True
        for task in list(self._handler_tasks):
            task.cancel()
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_result(TransportError(f"endpoint {self.member_id!r} {why}"))
        self._pending.clear()
