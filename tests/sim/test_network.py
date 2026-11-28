"""SimNetwork: delivery, request-reply, and fault injection."""

import asyncio
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import timedelta
from typing import ClassVar
from uuid import uuid4

import pytest

from deferd.cluster.network.base import Sender, TransportError
from deferd.cluster.network.wire import Message
from deferd.testing import FakeClock
from deferd.testing.sim import NetworkRecord, SimNetwork, SimTransport

MS = timedelta(milliseconds=1)


@dataclass
class Ping(Message):
    type: ClassVar[str] = "test.ping"
    items: list[int] = field(default_factory=lambda: [])


@dataclass
class Pong(Message):
    type: ClassVar[str] = "test.pong"
    items: list[int] = field(default_factory=lambda: [])


@dataclass
class Unhandled(Message):
    type: ClassVar[str] = "test.unhandled"


class Net:
    def __init__(self, seed: int = 1) -> None:
        self.clock = FakeClock()
        self.net = SimNetwork(self.clock, random.Random(seed))
        self.eps: dict[str, SimTransport] = {}
        self.received: dict[str, list[tuple[Sender, Ping]]] = {}

    async def add(self, member_id: str, members: tuple[str, ...] = ("a", "b", "c")) -> SimTransport:
        ep = self.net.endpoint(member_id, uuid4(), f"host-{member_id}:1")
        ep.set_peers({m: f"host-{m}:1" for m in members if m != member_id})
        self.received[member_id] = []

        async def on_ping(sender: Sender, message: Message) -> Message | None:
            assert isinstance(message, Ping)
            self.received[member_id].append((sender, message))
            return Pong(list(message.items))

        ep.subscribe(Ping, on_ping)
        await ep.start()
        self.eps[member_id] = ep
        return ep


@pytest.fixture
async def n() -> AsyncIterator[Net]:
    net = Net()
    for m in ("a", "b", "c"):
        await net.add(m)
    yield net
    await net.net.close()


def kinds(net: Net, kind: str) -> list[NetworkRecord]:
    return [r for r in net.net.log if r.kind == kind]


async def test_delivery_only_after_advancing_time(n: Net) -> None:
    await n.eps["a"].send("b", Ping([1]))
    await n.clock.settle()
    assert n.received["b"] == []
    await n.clock.advance(MS)
    assert len(n.received["b"]) == 1
    sender, msg = n.received["b"][0]
    assert sender.member_id == "a"
    assert sender.incarnation == n.eps["a"].incarnation
    assert msg.items == [1]
    assert kinds(n, "delivered") == [NetworkRecord(0.001, "delivered", "a", "b", "test.ping")]


async def test_unknown_peer_raises(n: Net) -> None:
    with pytest.raises(TransportError):
        await n.eps["a"].send("zzz", Ping())
    with pytest.raises(TransportError):
        await n.eps["a"].request("zzz", Ping(), timedelta(seconds=1))


async def test_request_reply(n: Net) -> None:
    task = asyncio.create_task(n.eps["a"].request("b", Ping([7]), timedelta(seconds=1)))
    await n.clock.advance(MS)
    assert not task.done()  # reply still in flight
    await n.clock.advance(MS)
    reply = await task
    assert isinstance(reply, Pong)
    assert reply.items == [7]


async def test_request_timeout(n: Net) -> None:
    n.net.block("a", "b")
    task = asyncio.create_task(n.eps["a"].request("b", Ping(), timedelta(seconds=1)))
    await n.clock.advance(timedelta(milliseconds=999))
    assert not task.done()
    await n.clock.advance(MS)
    with pytest.raises(TransportError, match="timed out"):
        await task


async def test_unsupported_type_is_an_error(n: Net) -> None:
    task = asyncio.create_task(n.eps["a"].request("b", Unhandled(), timedelta(seconds=1)))
    await n.clock.advance(timedelta(milliseconds=10))
    with pytest.raises(TransportError, match="unsupported"):
        await task


async def test_handler_exception_is_an_error(n: Net) -> None:
    async def boom(sender: Sender, message: Message) -> Message | None:
        raise ValueError("nope")

    n.eps["b"].subscribe(Unhandled, boom)
    task = asyncio.create_task(n.eps["a"].request("b", Unhandled(), timedelta(seconds=1)))
    await n.clock.advance(timedelta(milliseconds=10))
    with pytest.raises(TransportError, match="handler failed"):
        await task


async def test_not_started_and_stopped_endpoints(n: Net) -> None:
    late = n.net.endpoint("d", uuid4(), "host-d:1")
    late.set_peers({"a": "host-a:1"})
    n.eps["a"].set_peers({"d": "host-d:1"})
    got: list[Message] = []

    async def h(sender: Sender, message: Message) -> Message | None:
        got.append(message)

    late.subscribe(Ping, h)
    await n.eps["a"].send("d", Ping())
    await n.clock.advance(MS)
    assert got == []  # not started
    await late.start()
    await n.eps["a"].send("d", Ping())
    await n.clock.advance(MS)
    assert len(got) == 1
    await late.stop()
    await n.eps["a"].send("d", Ping())
    await n.clock.advance(MS)
    assert len(got) == 1
    with pytest.raises(TransportError):
        await late.send("a", Ping())


async def test_deepcopy_isolation(n: Net) -> None:
    msg = Ping([1, 2])
    await n.eps["a"].send("b", msg)
    msg.items.append(3)  # mutate after send: receiver must not see it
    await n.clock.advance(MS)
    received = n.received["b"][0][1]
    assert received.items == [1, 2]
    assert received is not msg
    received.items.append(99)
    assert msg.items == [1, 2, 3]


async def test_reply_is_isolated_from_handler_state(n: Net) -> None:
    shared = Pong([1])

    async def h(sender: Sender, message: Message) -> Message | None:
        return shared

    n.eps["b"].subscribe(Unhandled, h)
    task = asyncio.create_task(n.eps["a"].request("b", Unhandled(), timedelta(seconds=1)))
    await n.clock.advance(timedelta(milliseconds=5))
    reply = await task
    assert isinstance(reply, Pong)
    assert reply is not shared


async def run_lossy(seed: int) -> list[NetworkRecord]:
    net = Net(seed)
    for m in ("a", "b", "c"):
        await net.add(m)
    net.net.drop_rate = 0.3
    net.net.duplicate_rate = 0.3
    net.net.reorder_jitter = timedelta(milliseconds=20)
    for i in range(50):
        await net.eps["a"].send("b", Ping([i]))
        await net.eps["b"].send("c", Ping([i]))
    await net.clock.advance(timedelta(seconds=1))
    await net.net.close()
    return net.net.log


async def test_faults_are_deterministic_per_seed() -> None:
    first = await run_lossy(42)
    second = await run_lossy(42)
    assert first == second
    other = await run_lossy(43)
    assert other != first
    kind_set = {r.kind for r in first}
    assert kind_set == {"delivered", "dropped", "duplicated"}


async def test_drop_rate_extremes(n: Net) -> None:
    n.net.drop_rate = 1.0
    for _ in range(10):
        await n.eps["a"].send("b", Ping())
    await n.clock.advance(timedelta(seconds=1))
    assert n.received["b"] == []
    assert len(kinds(n, "dropped")) == 10


async def test_duplicate_rate_one_delivers_twice(n: Net) -> None:
    n.net.duplicate_rate = 1.0
    await n.eps["a"].send("b", Ping([5]))
    await n.clock.advance(MS)
    assert len(n.received["b"]) == 2
    assert n.received["b"][0][1] is not n.received["b"][1][1]
    assert len(kinds(n, "duplicated")) == 1


async def test_reorder_jitter_lets_messages_overtake() -> None:
    reordered = False
    for seed in range(20):
        net = Net(seed)
        for m in ("a", "b"):
            await net.add(m, ("a", "b"))
        net.net.reorder_jitter = timedelta(milliseconds=50)
        for i in range(10):
            await net.eps["a"].send("b", Ping([i]))
        await net.clock.advance(timedelta(seconds=1))
        order = [m.items[0] for _, m in net.received["b"]]
        assert sorted(order) == list(range(10))
        reordered = reordered or order != sorted(order)
        await net.net.close()
    assert reordered


async def test_without_jitter_order_is_preserved(n: Net) -> None:
    for i in range(10):
        await n.eps["a"].send("b", Ping([i]))
    await n.clock.advance(MS)
    assert [m.items[0] for _, m in n.received["b"]] == list(range(10))


async def test_partition_and_heal(n: Net) -> None:
    n.net.partition({"a", "b"}, {"c"})
    await n.eps["a"].send("b", Ping([1]))
    await n.eps["a"].send("c", Ping([2]))
    await n.eps["c"].send("a", Ping([3]))
    await n.clock.advance(MS)
    assert len(n.received["b"]) == 1
    assert n.received["c"] == []
    assert n.received["a"] == []
    n.net.heal()
    await n.eps["a"].send("c", Ping([4]))
    await n.clock.advance(MS)
    assert [m.items for _, m in n.received["c"]] == [[4]]


async def test_per_link_block_is_symmetric_until_unblocked(n: Net) -> None:
    n.net.block("a", "b")
    await n.eps["a"].send("b", Ping())
    await n.eps["b"].send("a", Ping())
    await n.eps["a"].send("c", Ping())
    await n.clock.advance(MS)
    assert n.received["b"] == [] and n.received["a"] == []
    assert len(n.received["c"]) == 1
    n.net.unblock("a", "b")
    await n.eps["a"].send("b", Ping())
    await n.clock.advance(MS)
    assert len(n.received["b"]) == 1


async def test_kill_fails_pending_requests_and_drops_traffic(n: Net) -> None:
    task = asyncio.create_task(n.eps["a"].request("b", Ping(), timedelta(seconds=10)))
    await n.clock.settle()
    n.net.kill("a")
    await n.clock.settle()
    with pytest.raises(TransportError):
        await task
    await n.eps["b"].send("a", Ping())
    await n.clock.advance(MS)
    assert n.received["a"] == []
    with pytest.raises(TransportError):
        await n.eps["a"].send("b", Ping())


async def test_kill_target_drops_in_flight_and_restart_receives(n: Net) -> None:
    await n.eps["a"].send("b", Ping([1]))
    n.net.kill("b")
    await n.clock.advance(MS)
    assert n.received["b"] == []
    # Restart at the same address with a new incarnation.
    n.received["b"] = []
    reborn = await n.add("b")
    assert reborn.incarnation != n.eps["a"].incarnation
    await n.eps["a"].send("b", Ping([2]))
    await n.clock.advance(MS)
    assert [m.items for _, m in n.received["b"]] == [[2]]


async def test_pause_holds_then_resume_delivers(n: Net) -> None:
    n.net.pause("b")
    await n.eps["a"].send("b", Ping([1]))
    await n.eps["b"].send("c", Ping([2]))
    await n.clock.advance(timedelta(seconds=5))
    assert n.received["b"] == [] and n.received["c"] == []
    n.net.resume("b")
    await n.clock.advance(MS)
    assert [m.items for _, m in n.received["b"]] == [[1]]
    assert [m.items for _, m in n.received["c"]] == [[2]]


async def test_paused_member_request_times_out_then_reply_is_late(n: Net) -> None:
    n.net.pause("b")
    task = asyncio.create_task(n.eps["a"].request("b", Ping(), timedelta(seconds=1)))
    await n.clock.advance(timedelta(seconds=1))
    with pytest.raises(TransportError):
        await task
    n.net.resume("b")
    await n.clock.advance(timedelta(seconds=1))  # late reply is ignored without error
    assert len(n.received["b"]) == 1
