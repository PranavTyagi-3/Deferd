"""Transport conformance.

Subclass TransportConformance and override the `transport_factory` fixture. The factory builds
real, started transports that clean up after the test:

    class TestMyTransport(TransportConformance):
        @pytest.fixture
        async def transport_factory(self) -> AsyncIterator[TransportFactory]:
            ...
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID

import pytest

from deferd.clock import Clock
from deferd.cluster.network.base import Sender, Transport, TransportError
from deferd.cluster.network.wire import Message, message

SECRET = b"conformance-secret"
_clock = Clock()


@message("conformance.ping")
@dataclass(slots=True)
class ConfPing(Message):
    text: str
    data: bytes
    n: int
    ident: UUID
    at: datetime


@message("conformance.pong")
@dataclass(slots=True)
class ConfPong(Message):
    text: str


CONFORMANCE_MESSAGE_TYPES = (ConfPing, ConfPong)


class TransportFactory(Protocol):
    async def create(
        self, member_id: str, *, secret: bytes | None = SECRET, port: int | None = None
    ) -> Transport:
        """A started transport (`port` pins the listen port, to restart a member in place)."""
        ...

    def address(self, transport: Transport) -> str:
        """The `host:port` other members should use for this transport."""
        ...

    async def unresponsive_address(self) -> str:
        """An address that accepts connections (or not) but never completes a handshake."""
        ...


async def _sleep(seconds: float) -> None:
    await _clock.sleep_until(_clock.now() + timedelta(seconds=seconds))


def _port(address: str) -> int:
    return int(address.rsplit(":", 1)[1])


class _Inbox:
    def __init__(self) -> None:
        self.messages: list[tuple[Sender, Message]] = []
        self._queue: asyncio.Queue[tuple[Sender, Message]] = asyncio.Queue()

    async def handler(self, sender: Sender, message: Message) -> Message | None:
        self.messages.append((sender, message))
        self._queue.put_nowait((sender, message))
        if isinstance(message, ConfPing):
            return ConfPong(f"re:{message.text}")
        return None

    async def next(self, timeout: float = 2.0) -> tuple[Sender, Message]:
        return await asyncio.wait_for(self._queue.get(), timeout)


def _ping(text: str = "hello", n: int = 1) -> ConfPing:
    return ConfPing(
        text=text,
        data=bytes(range(256)) * 4,
        n=n,
        ident=UUID(int=n + 12345),
        at=datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC),
    )


class TransportConformance:
    """Not collected directly (the name doesn't start with `Test`)."""

    @pytest.fixture
    def transport_factory(self) -> TransportFactory:
        raise NotImplementedError("override the transport_factory fixture")

    async def _pair(
        self,
        factory: TransportFactory,
        *,
        secret_a: bytes | None = SECRET,
        secret_b: bytes | None = SECRET,
    ) -> tuple[Transport, Transport, _Inbox, _Inbox]:
        a = await factory.create("a", secret=secret_a)
        b = await factory.create("b", secret=secret_b)
        inbox_a, inbox_b = _Inbox(), _Inbox()
        for t, inbox in ((a, inbox_a), (b, inbox_b)):
            for mt in CONFORMANCE_MESSAGE_TYPES:
                t.subscribe(mt, inbox.handler)
        a.set_peers({"b": factory.address(b)})
        b.set_peers({"a": factory.address(a)})
        return a, b, inbox_a, inbox_b

    async def test_messages_arrive_intact(self, transport_factory: TransportFactory) -> None:
        a, b, _, inbox_b = await self._pair(transport_factory)
        sent = [_ping(f"m{i}", i) for i in range(20)]
        for m in sent:
            await a.send("b", m)
        for m in sent:
            sender, got = await inbox_b.next()
            assert got == m
            assert sender.member_id == "a"
        _ = b

    async def test_both_directions(self, transport_factory: TransportFactory) -> None:
        a, b, inbox_a, inbox_b = await self._pair(transport_factory)
        await a.send("b", ConfPong("to-b"))
        await b.send("a", ConfPong("to-a"))
        assert (await inbox_b.next())[1] == ConfPong("to-b")
        assert (await inbox_a.next())[1] == ConfPong("to-a")

    async def test_request_reply_matches(self, transport_factory: TransportFactory) -> None:
        a, _, _, _ = await self._pair(transport_factory)
        replies = await asyncio.gather(
            *(a.request("b", _ping(f"q{i}", i), timedelta(seconds=2)) for i in range(10))
        )
        assert replies == [ConfPong(f"re:q{i}") for i in range(10)]

    async def test_request_timeout_raises(self, transport_factory: TransportFactory) -> None:
        a, b, _, _ = await self._pair(transport_factory)
        never = asyncio.Event()

        async def hang(sender: Sender, message: Message) -> Message | None:
            await never.wait()
            return None

        b.subscribe(ConfPing, hang)
        with pytest.raises(TransportError):
            await a.request("b", _ping(), timedelta(milliseconds=200))

    async def test_handler_failure_fails_only_that_request(
        self, transport_factory: TransportFactory
    ) -> None:
        a, b, _, _ = await self._pair(transport_factory)

        async def boom(sender: Sender, message: Message) -> Message | None:
            if isinstance(message, ConfPing) and message.text == "boom":
                raise RuntimeError("boom")
            return ConfPong("ok")

        b.subscribe(ConfPing, boom)
        with pytest.raises(TransportError):
            await a.request("b", _ping("boom"), timedelta(seconds=2))
        # The connection survives and still serves requests.
        reply = await a.request("b", _ping("fine"), timedelta(seconds=2))
        assert isinstance(reply, ConfPong)

    async def test_unknown_peer_raises(self, transport_factory: TransportFactory) -> None:
        a, _, _, _ = await self._pair(transport_factory)
        with pytest.raises(TransportError):
            await a.send("nobody", ConfPong("x"))
        with pytest.raises(TransportError):
            await a.request("nobody", ConfPong("x"), timedelta(seconds=1))

    async def test_dead_peer_does_not_delay_others(
        self, transport_factory: TransportFactory
    ) -> None:
        a, b, _, _ = await self._pair(transport_factory)
        a.set_peers(
            {
                "b": transport_factory.address(b),
                "dead": await transport_factory.unresponsive_address(),
                "gone": "127.0.0.1:1",
            }
        )
        started = _clock.monotonic()
        for i in range(50):
            await a.send("dead", _ping(n=i))
            await a.send("gone", _ping(n=i))
        reply = await a.request("b", _ping("alive"), timedelta(seconds=2))
        assert reply == ConfPong("re:alive")
        assert _clock.monotonic() - started < 1.0

    async def test_reconnects_after_peer_restarts(
        self, transport_factory: TransportFactory
    ) -> None:
        a, b, _, _ = await self._pair(transport_factory)
        assert await a.request("b", _ping("one"), timedelta(seconds=2)) == ConfPong("re:one")
        port = _port(transport_factory.address(b))
        await b.stop()

        b2 = await transport_factory.create("b", port=port)
        inbox = _Inbox()
        b2.subscribe(ConfPing, inbox.handler)
        deadline = _clock.monotonic() + 5.0
        while True:
            try:
                reply = await a.request("b", _ping("two"), timedelta(seconds=0.5))
                break
            except TransportError:
                if _clock.monotonic() > deadline:
                    raise
                await _sleep(0.05)
        assert reply == ConfPong("re:two")
        sender, _ = await inbox.next()
        assert sender.member_id == "a"

    async def test_wrong_secret_is_rejected(self, transport_factory: TransportFactory) -> None:
        await self._assert_rejected(transport_factory, b"secret-one", b"secret-two")

    async def test_missing_secret_is_rejected(self, transport_factory: TransportFactory) -> None:
        await self._assert_rejected(transport_factory, None, SECRET)
        await self._assert_rejected(transport_factory, SECRET, None)

    async def _assert_rejected(
        self,
        factory: TransportFactory,
        secret_a: bytes | None,
        secret_b: bytes | None,
    ) -> None:
        a, b, inbox_a, inbox_b = await self._pair(factory, secret_a=secret_a, secret_b=secret_b)
        with pytest.raises(TransportError):
            await a.request("b", _ping(), timedelta(milliseconds=500))
        await a.send("b", _ping())
        await b.send("a", _ping())
        await _sleep(0.3)
        assert inbox_a.messages == []
        assert inbox_b.messages == []
