"""TcpTransport over real localhost TCP: the shared conformance suite, the send queue, and
recovering from stalled connections.

The reset tests come from a real kind cluster: after a network partition healed, one direction
of a link stayed silent for 15 s (a half-open TCP connection resumes only when the kernel's
retransmission backoff fires), so a TAKEOVER reached the old owner after the job had run on
both sides. Membership now resets the connection to a dead peer, and an inbound connection
wakes an outbound link that is backing off.
"""

import asyncio
import random
import socket
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta
from typing import ClassVar
from uuid import UUID

import pytest

from deferd.clock import Clock
from deferd.cluster.network import tcp
from deferd.cluster.network.base import Sender, Transport, TransportError
from deferd.cluster.network.tcp import PeerQueue, TcpTransport
from deferd.cluster.network.wire import Message, message
from deferd.testing.conformance.transport import (
    SECRET,
    ConfPing,
    TransportConformance,
    TransportFactory,
    _ping,
)

clock = Clock()
rng = random.Random(11)


@pytest.fixture(autouse=True)
def fast_reconnects(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tcp, "RECONNECT_MIN", 0.02)
    monkeypatch.setattr(tcp, "RECONNECT_MAX", 0.2)
    monkeypatch.setattr(tcp, "CONNECT_TIMEOUT", 1.0)
    monkeypatch.setattr(tcp, "HANDSHAKE_TIMEOUT", 1.0)


async def wait(seconds: float) -> None:
    await clock.sleep_until(clock.now() + timedelta(seconds=seconds))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def transport(member_id: str, port: int = 0, secret: bytes | None = SECRET) -> TcpTransport:
    t = TcpTransport(
        member_id,
        UUID(int=rng.getrandbits(128), version=4),
        "127.0.0.1",
        port,
        clock,
        random.Random(rng.random()),
        secret,
    )
    await t.start()
    return t


# The conformance suite


class TcpFactory:
    def __init__(self) -> None:
        self.transports: list[TcpTransport] = []
        self.servers: list[asyncio.Server] = []

    async def create(
        self, member_id: str, *, secret: bytes | None = SECRET, port: int | None = None
    ) -> Transport:
        t = await transport(member_id, port or 0, secret)
        self.transports.append(t)
        return t

    def address(self, transport: Transport) -> str:
        assert isinstance(transport, TcpTransport)
        return transport.address

    async def unresponsive_address(self) -> str:
        async def silent(reader, writer) -> None:
            await asyncio.Event().wait()

        server = await asyncio.start_server(silent, "127.0.0.1", 0)
        self.servers.append(server)
        return f"127.0.0.1:{server.sockets[0].getsockname()[1]}"

    async def close(self) -> None:
        for t in self.transports:
            await t.stop()
        for server in self.servers:
            server.close()


class TestTcpConformance(TransportConformance):
    @pytest.fixture
    async def transport_factory(self) -> AsyncIterator[TransportFactory]:  # type: ignore[override]
        factory = TcpFactory()
        try:
            yield factory
        finally:
            await factory.close()


# The send queue


async def test_queue_batches_what_is_waiting() -> None:
    q = PeerQueue()
    for i in range(3):
        await q.put(bytes([i]))
    assert await q.next_batch() == [b"\x00", b"\x01", b"\x02"]


async def test_queue_waits_for_room(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tcp, "QUEUE_SIZE", 1)
    monkeypatch.setattr(tcp, "LINGER", 0)  # one frame per batch, so "2" comes in the next one
    q = PeerQueue()
    await q.put(b"1")
    blocked = asyncio.ensure_future(q.put(b"2"))
    await clock.sleep_until(clock.now())
    assert not blocked.done()
    assert await q.next_batch() == [b"1"]
    await asyncio.wait_for(blocked, 1.0)
    assert await q.next_batch() == [b"2"]


async def test_queue_lingers_for_a_late_frame(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tcp, "LINGER", 0.2)
    q = PeerQueue()
    await q.put(b"1")

    async def later() -> None:
        await wait(0.02)
        await q.put(b"2")

    task = asyncio.ensure_future(later())
    assert await q.next_batch() == [b"1", b"2"]
    await task


async def test_a_writer_cancelled_while_lingering_keeps_its_frames(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The connection closes while the writer waits for more frames: nothing taken is lost.
    monkeypatch.setattr(tcp, "LINGER", 0.5)
    q = PeerQueue()
    await q.put(b"1")
    await q.put(b"2")
    writer = asyncio.ensure_future(q.next_batch())
    await wait(0.05)  # took both, now lingering
    writer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await writer
    assert len(q) == 2
    await q.put(b"3")
    assert await asyncio.wait_for(q.next_batch(), 1.0) == [b"1", b"2"]
    assert await asyncio.wait_for(q.next_batch(), 1.0) == [b"3"]


async def test_requeued_frames_go_out_first_in_order() -> None:
    q = PeerQueue()
    await q.put(b"new")
    q.requeue([b"a", b"b"])
    assert len(q) == 3
    assert await q.next_batch() == [b"a", b"b"]
    assert await q.next_batch() == [b"new"]


# TcpTransport


@message("test.note")
@dataclass(slots=True)
class Note(Message):
    text: str


@dataclass(slots=True)
class NotRegistered(Message):
    type: ClassVar[str] = "test.not_registered"
    text: str


async def test_port_zero_reports_the_real_port() -> None:
    t = await transport("a")
    try:
        host, port = t.address.rsplit(":", 1)
        assert host == "127.0.0.1" and int(port) > 0
    finally:
        await t.stop()


async def test_a_type_the_receiver_does_not_know_fails_the_request() -> None:
    a, b = await transport("a"), await transport("b")
    try:
        a.set_peers({"b": b.address})
        with pytest.raises(TransportError, match="unsupported"):
            await a.request("b", NotRegistered("x"), timedelta(seconds=2))
    finally:
        await a.stop()
        await b.stop()


async def test_stop_fails_waiting_requests() -> None:
    a, b = await transport("a"), await transport("b")
    never = asyncio.Event()

    async def hang(sender: Sender, msg: Message) -> None:
        await never.wait()

    b.subscribe(Note, hang)
    a.set_peers({"b": b.address})
    task = asyncio.ensure_future(a.request("b", Note("x"), timedelta(seconds=30)))
    await wait(0.2)
    await a.stop()
    with pytest.raises(TransportError, match="stopped"):
        await asyncio.wait_for(task, 2.0)
    await b.stop()


async def test_send_after_stop_raises() -> None:
    a = await transport("a")
    await a.stop()
    with pytest.raises(TransportError):
        await a.send("b", Note("x"))


async def test_a_garbage_connection_is_dropped() -> None:
    b = await transport("b")
    try:
        host, port = b.address.rsplit(":", 1)
        reader, writer = await asyncio.open_connection(host, int(port))
        writer.write(b"\xff\xff\xff\xff")
        await writer.drain()
        await asyncio.wait_for(reader.read(), 2.0)  # the server hangs up
        writer.close()
    finally:
        await b.stop()


# Stalled connections


class Inbox:
    def __init__(self) -> None:
        self.queue: asyncio.Queue[str] = asyncio.Queue()

    async def handler(self, sender: Sender, msg: Message) -> None:
        assert isinstance(msg, ConfPing)
        await self.queue.put(msg.text)

    async def next(self, timeout: float = 2.0) -> str:
        return await asyncio.wait_for(self.queue.get(), timeout)


async def test_connections_beyond_the_handshake_limit_are_closed_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tcp, "MAX_HANDSHAKES", 1)
    b = await transport("b")
    host, _, port = b.address.rpartition(":")
    try:
        _, first = await asyncio.open_connection(host, int(port))  # stays in the handshake
        await wait(0.1)
        second_reader, second = await asyncio.open_connection(host, int(port))
        hello_or_eof = await asyncio.wait_for(second_reader.read(), 2.0)
        assert hello_or_eof == b""  # closed without even a HELLO
        first.close()
        second.close()
    finally:
        await b.stop()


async def test_reset_reconnects_and_keeps_queued_messages() -> None:
    a, b = await transport("a"), await transport("b")
    inbox = Inbox()
    b.subscribe(ConfPing, inbox.handler)
    try:
        a.set_peers({"b": b.address})
        await a.send("b", _ping("before", 1))
        assert await inbox.next() == "before"
        a.reset("b")
        await a.send("b", _ping("after", 2))
        assert await inbox.next() == "after"
        a.reset("unknown")  # a peer with no link: nothing happens
    finally:
        await a.stop()
        await b.stop()


async def test_an_inbound_connection_cuts_a_reconnect_backoff_short(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # a waits 10-20 s between failed connects: only the wake-up explains a prompt delivery.
    monkeypatch.setattr(tcp, "RECONNECT_MIN", 20.0)
    monkeypatch.setattr(tcp, "RECONNECT_MAX", 20.0)
    port = free_port()
    a = await transport("a")
    inbox = Inbox()
    b = None
    try:
        a.set_peers({"b": f"127.0.0.1:{port}"})
        await a.send("b", _ping("queued while b was down", 1))
        await wait(0.5)  # the first connect failed; the link is backing off
        b = await transport("b", port)
        b.subscribe(ConfPing, inbox.handler)
        b.set_peers({"a": a.address})
        await b.send("a", _ping("hello from b", 2))  # b connects in to a
        assert await inbox.next(timeout=3.0) == "queued while b was down"
    finally:
        await a.stop()
        if b is not None:
            await b.stop()


async def test_connected_peers_do_not_keep_reconnecting_to_each_other() -> None:
    a, b = await transport("a"), await transport("b")
    a.set_peers({"b": b.address})
    b.set_peers({"a": a.address})
    try:
        await a.send("b", _ping("x", 1))
        await b.send("a", _ping("y", 2))
        await wait(1.0)
        assert len(a.inbound) == 1  # one inbound connection each way, still the same ones
        assert len(b.inbound) == 1
    finally:
        await a.stop()
        await b.stop()
