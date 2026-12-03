"""Messages, envelopes, frames and the handshake."""

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import msgpack
import pytest

from deferd.cluster.network import wire
from deferd.cluster.network.wire import (
    AuthProof,
    Envelope,
    HandshakeError,
    Hello,
    Message,
    WireError,
    message,
)
from deferd.jobs.job import JobState
from tests.helpers import make_job


@message("test.everything")
@dataclass(slots=True)
class Everything(Message):
    s: str
    i: int
    f: float
    b: bool
    n: None
    raw: bytes
    uid: UUID
    at: datetime
    delta: timedelta
    opt: str | None
    items: list[int]
    mapping: dict[str, bytes]
    jobs: list
    default: int = 5


def everything() -> Everything:
    return Everything(
        s="héllo",
        i=-(2**40),
        f=1.5,
        b=True,
        n=None,
        raw=b"\x00\xff\x01",
        uid=UUID(int=99),
        at=datetime(2026, 5, 6, 7, 8, 9, 123456, tzinfo=UTC),
        delta=timedelta(days=1, microseconds=7),
        opt=None,
        items=[1, 2, 3],
        mapping={"k": b"v"},
        jobs=[make_job(JobState.RUNNING, version=3, payload={"a": [1, None]})],
    )


REPLY_TO = UUID(int=11)


def envelope(msg: Message, reply_to: UUID | None = REPLY_TO) -> Envelope:
    return Envelope(msg.type, UUID(int=10), reply_to, "a", UUID(int=12), wire.to_body(msg))


def round_trip(env: Envelope) -> Envelope:
    frame = wire.encode(env)
    assert int.from_bytes(frame[:4]) == len(frame) - 4
    return wire.decode(frame[4:])


def test_every_field_type_round_trips() -> None:
    msg = everything()
    got = round_trip(envelope(msg))
    assert got.reply_to == UUID(int=11)
    assert wire.from_body(got.type, got.body) == msg


def test_reply_to_can_be_none() -> None:
    assert round_trip(envelope(everything(), reply_to=None)).reply_to is None


def test_times_keep_microseconds_before_and_after_the_epoch() -> None:
    for at in (
        datetime(1969, 12, 31, 23, 59, 59, 1, tzinfo=UTC),
        datetime(2200, 1, 1, 0, 0, 0, 1, tzinfo=UTC),
    ):
        msg = replace(everything(), at=at)
        assert round_trip(envelope(msg)).body["at"] == at


def test_unknown_fields_are_ignored_and_defaults_fill_in() -> None:
    msg = everything()
    body = wire.to_body(msg)
    body["added_in_v2"] = 1
    del body["default"]
    assert wire.from_body("test.everything", body) == msg


def test_a_missing_field_is_an_error() -> None:
    body = wire.to_body(everything())
    del body["s"]
    with pytest.raises(WireError, match=r"test.everything"):
        wire.from_body("test.everything", body)


def test_an_unknown_type_is_an_error() -> None:
    with pytest.raises(WireError, match="unknown message type"):
        wire.from_body("nope", {})


def test_registering_a_name_twice_fails() -> None:
    with pytest.raises(ValueError, match="twice"):

        @message("test.everything")
        @dataclass
        class Again(Message):
            pass


def test_naive_datetimes_and_odd_objects_cannot_be_sent() -> None:
    with pytest.raises(WireError):
        wire.encode(envelope(replace(everything(), at=datetime(2026, 1, 1))))
    env = envelope(everything())
    env.body["x"] = object()
    with pytest.raises(WireError):
        wire.encode(env)


@pytest.mark.parametrize("data", [b"", b"\xc1", b"\x91\x01", b"\x80", b"garbage", b"\x82\xa1a\x01"])
def test_malformed_bytes_are_rejected(data: bytes) -> None:
    with pytest.raises(WireError):
        wire.decode(data)


def test_trailing_bytes_are_rejected() -> None:
    frame = wire.encode(envelope(everything()))
    with pytest.raises(WireError):
        wire.decode(frame[4:] + b"\x00")


def test_unknown_extension_types_are_rejected() -> None:
    data = bytes(msgpack.packb({"x": msgpack.ExtType(99, b"")}) or b"")
    with pytest.raises(WireError):
        wire.decode(data)


async def test_read_frame_refuses_huge_frames() -> None:
    reader = asyncio.StreamReader()
    reader.feed_data((wire.MAX_FRAME_BYTES + 1).to_bytes(4))
    with pytest.raises(WireError, match="frame"):
        await wire.read_frame(reader)


async def test_read_frame_reads_one_frame() -> None:
    reader = asyncio.StreamReader()
    reader.feed_data(b"\x00\x00\x00\x03abc\x00\x00")
    assert await wire.read_frame(reader) == b"abc"
    reader.feed_eof()
    with pytest.raises(asyncio.IncompleteReadError):
        await wire.read_frame(reader)


# Handshake


class Pipe:
    """Two ends that pass messages to each other, for running both sides of a handshake."""

    def __init__(self) -> None:
        self.to_a: asyncio.Queue = asyncio.Queue()
        self.to_b: asyncio.Queue = asyncio.Queue()

    def side(self, name: str):
        inbox, outbox = (self.to_a, self.to_b) if name == "a" else (self.to_b, self.to_a)

        async def send(msg: Message) -> None:
            # Through the real encoding, as on a socket.
            body = wire.decode(wire.encode(envelope(msg))[4:])
            await outbox.put(wire.from_body(body.type, body.body))

        async def recv() -> Message:
            return await asyncio.wait_for(inbox.get(), 1)

        return send, recv


def hello(member_id: str, versions: list[int] | None = None) -> Hello:
    return Hello(member_id, UUID(int=1), versions or [wire.PROTOCOL_VERSION])


async def shake(secret_a: bytes | None, secret_b: bytes | None, versions_b=None):
    pipe = Pipe()
    a = wire.handshake(*pipe.side("a"), hello("a"), secret_a, initiator=True)
    b = wire.handshake(*pipe.side("b"), hello("b", versions_b), secret_b, initiator=False)
    return await asyncio.gather(a, b, return_exceptions=True)


async def test_same_secret_succeeds() -> None:
    peer_of_a, peer_of_b = await shake(b"s", b"s")
    assert isinstance(peer_of_a, Hello) and peer_of_a.member_id == "b"
    assert isinstance(peer_of_b, Hello) and peer_of_b.member_id == "a"


async def test_no_secret_on_either_side_succeeds() -> None:
    results = await shake(None, None)
    assert all(isinstance(r, Hello) for r in results)


async def test_wrong_secret_fails() -> None:
    results = await shake(b"one", b"two")
    assert all(isinstance(r, HandshakeError) for r in results)


async def test_a_missing_secret_fails() -> None:
    results = await shake(None, b"s")
    assert any(isinstance(r, HandshakeError) for r in results)
    assert not all(isinstance(r, Hello) for r in results)


async def test_no_common_version_fails() -> None:
    results = await shake(b"s", b"s", versions_b=[99])
    assert all(isinstance(r, HandshakeError) for r in results)


async def test_a_reflected_challenge_is_refused() -> None:
    sent: list[Message] = []
    theirs: asyncio.Queue = asyncio.Queue()

    async def send(msg: Message) -> None:
        sent.append(msg)
        if isinstance(msg, Hello):
            await theirs.put(replace(msg, member_id="evil"))  # echo our own challenge back

    async def recv() -> Message:
        return await theirs.get()

    with pytest.raises(HandshakeError, match="reflected"):
        await wire.handshake(send, recv, hello("a"), b"s", initiator=False)
    assert not any(isinstance(m, AuthProof) for m in sent)


def test_proofs_depend_on_secret_role_and_both_challenges() -> None:
    c, d = b"c" * 32, b"d" * 32
    proof = wire.prove(b"secret", wire.INITIATOR, c, d)
    assert proof == wire.prove(b"secret", wire.INITIATOR, c, d)
    assert proof != wire.prove(b"other", wire.INITIATOR, c, d)
    assert proof != wire.prove(b"secret", wire.ACCEPTOR, c, d)  # the other direction
    assert proof != wire.prove(b"secret", wire.INITIATOR, d, c)
    assert proof != wire.prove(b"secret", wire.INITIATOR, c, c)


async def test_a_proof_relayed_from_another_connection_is_refused() -> None:
    # Without the secret: open two connections to a node, give it its own challenge from
    # connection 1 on connection 2, and replay the proof it sends there on connection 1.
    to_node1: asyncio.Queue = asyncio.Queue()
    to_node2: asyncio.Queue = asyncio.Queue()
    from_node1: asyncio.Queue = asyncio.Queue()
    from_node2: asyncio.Queue = asyncio.Queue()

    def side(inbox: asyncio.Queue, outbox: asyncio.Queue):
        async def send(msg: Message) -> None:
            await outbox.put(msg)

        async def recv() -> Message:
            return await asyncio.wait_for(inbox.get(), 1)

        return send, recv

    node = hello("node")
    conn1 = asyncio.ensure_future(
        wire.handshake(*side(to_node1, from_node1), node, b"secret", initiator=False)
    )
    conn2 = asyncio.ensure_future(
        wire.handshake(*side(to_node2, from_node2), node, b"secret", initiator=False)
    )
    challenge1 = (await from_node1.get()).challenge
    challenge2 = (await from_node2.get()).challenge
    await to_node2.put(replace(hello("b"), challenge=challenge1))
    await to_node1.put(replace(hello("b"), challenge=challenge2))
    relayed = await from_node2.get()  # the node's proof on connection 2
    await from_node1.get()  # its proof on connection 1, not useful to the attacker
    await to_node1.put(relayed)
    with pytest.raises(HandshakeError, match="authentication failed"):
        await conn1
    conn2.cancel()


async def test_a_handshake_frame_over_64_kb_is_refused() -> None:
    reader = asyncio.StreamReader()
    reader.feed_data((wire.HANDSHAKE_FRAME_BYTES + 1).to_bytes(4, "big"))
    with pytest.raises(wire.WireError, match="announced a frame"):
        await wire.read_frame(reader, wire.HANDSHAKE_FRAME_BYTES)
