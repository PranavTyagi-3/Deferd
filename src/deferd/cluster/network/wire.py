"""What goes over the wire between pods: messages, envelopes, frames and the handshake.

A message is a small dataclass registered under a name with `@message("...")`. Its fields hold
plain values (str, int, bool, bytes, lists, dicts) or UUID, datetime, timedelta and Job, which
msgpack carries as extension types.

On the wire, each message is wrapped in an envelope (who sent it, which request it answers),
packed with msgpack and prefixed with a 4-byte length.

A new connection starts with the handshake: both sides send HELLO with a random challenge, then
prove they know the shared secret by sending an HMAC over their role (the side that opened the
connection, or the side that accepted it) and both challenges. The secret itself never crosses
the wire. Because the role and both challenges are in the HMAC, a proof taken from one
connection is useless on another, and a pod never signs something the other side could replay
as its own proof.
"""

import asyncio
import dataclasses
import hashlib
import hmac
import secrets
import struct
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar
from uuid import UUID

import msgpack  # pyright: ignore[reportMissingTypeStubs]

from deferd.jobs.job import Job, job_from_dict, job_to_dict

PROTOCOL_VERSION = 2  # 2: the handshake proof covers the role and both challenges
MAX_FRAME_BYTES = 16 * 1024 * 1024
HANDSHAKE_FRAME_BYTES = 64 * 1024  # before authentication, a peer gets no more than this


class WireError(ValueError):
    """Bytes that can't be read as a message, or a message that can't be written."""


class HandshakeError(Exception):
    """The peer failed authentication or speaks no protocol version we know."""


# Messages


class Message:
    type: ClassVar[str]


MESSAGES: dict[str, type[Message]] = {}


def message(name: str):
    """Register a message dataclass under `name`, e.g. "cluster.heartbeat"."""

    def register(cls):
        if name in MESSAGES:
            raise ValueError(f"message {name!r} is registered twice")
        cls.type = name
        MESSAGES[name] = cls
        return cls

    return register


def to_body(msg: Message) -> dict[str, Any]:
    return {f.name: getattr(msg, f.name) for f in dataclasses.fields(msg)}  # type: ignore[arg-type]


def from_body(name: str, body: dict[str, Any]) -> Message:
    """Build a message from its body. Unknown fields are ignored, so newer senders can add some."""
    cls = MESSAGES.get(name)
    if cls is None:
        raise WireError(f"unknown message type {name!r}")
    names = {f.name for f in dataclasses.fields(cls)}  # type: ignore[arg-type]
    try:
        return cls(**{key: value for key, value in body.items() if key in names})
    except TypeError as e:
        raise WireError(f"bad {name}: {e}") from e


# Envelopes


@dataclass(slots=True)
class Envelope:
    type: str
    message_id: UUID
    reply_to: UUID | None  # set on replies: the request's message_id
    sender_id: str
    sender_incarnation: UUID
    body: dict[str, Any]
    protocol_version: int = PROTOCOL_VERSION


EXT_UUID = 1
EXT_DATETIME = 2
EXT_TIMEDELTA = 3
EXT_JOB = 4
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)


def _pack_value(value: Any) -> Any:
    if isinstance(value, UUID):
        return msgpack.ExtType(EXT_UUID, value.bytes)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise WireError("naive datetime cannot be sent")
        return msgpack.ExtType(EXT_DATETIME, struct.pack(">q", (value - EPOCH) // MICROSECOND))
    if isinstance(value, timedelta):
        return msgpack.ExtType(EXT_TIMEDELTA, struct.pack(">q", value // MICROSECOND))
    if isinstance(value, Job):
        return msgpack.ExtType(EXT_JOB, msgpack.packb(job_to_dict(value), use_bin_type=True))
    raise WireError(f"cannot send a {type(value).__name__}")


def _unpack_value(code: int, data: bytes) -> Any:
    if code == EXT_UUID:
        return UUID(bytes=data)
    if code == EXT_DATETIME:
        return EPOCH + struct.unpack(">q", data)[0] * MICROSECOND
    if code == EXT_TIMEDELTA:
        return struct.unpack(">q", data)[0] * MICROSECOND
    if code == EXT_JOB:
        return job_from_dict(msgpack.unpackb(data, raw=False))
    raise WireError(f"unknown extension type {code}")


def encode(envelope: Envelope) -> bytes:
    """Envelope -> one length-prefixed frame."""
    # Not dataclasses.asdict: that would also turn the Jobs inside the body into dicts.
    doc = {f.name: getattr(envelope, f.name) for f in dataclasses.fields(envelope)}
    try:
        data = bytes(msgpack.packb(doc, default=_pack_value, use_bin_type=True))  # type: ignore[arg-type]
    except WireError:
        raise
    except Exception as e:
        raise WireError(f"cannot encode {envelope.type}: {e}") from e
    if len(data) > MAX_FRAME_BYTES:
        raise WireError(f"{envelope.type} is {len(data)} bytes, over the {MAX_FRAME_BYTES} limit")
    return struct.pack(">I", len(data)) + data


def decode(data: bytes) -> Envelope:
    try:
        doc = msgpack.unpackb(data, ext_hook=_unpack_value, raw=False)
        return Envelope(**doc)
    except WireError:
        raise
    except Exception as e:
        raise WireError(f"malformed message: {e}") from e


async def read_frame(reader: asyncio.StreamReader, max_bytes: int = MAX_FRAME_BYTES) -> bytes:
    """Read one frame. Raises asyncio.IncompleteReadError when the stream ends."""
    header = await reader.readexactly(4)
    (length,) = struct.unpack(">I", header)
    if length > max_bytes:
        raise WireError(f"peer announced a frame of {length} bytes (max {max_bytes})")
    return await reader.readexactly(length)


# Handshake


@message("cluster.hello")
@dataclass(slots=True)
class Hello(Message):
    member_id: str
    incarnation: UUID
    protocol_versions: list[int]
    challenge: bytes = b""  # random; empty when running without a secret


@message("cluster.hello_proof")
@dataclass(slots=True)
class AuthProof(Message):
    proof: bytes


@message("cluster.error")
@dataclass(slots=True)
class ErrorReply(Message):
    """Sent back instead of a reply when a request couldn't be handled."""

    code: str  # "unsupported" | "bad_request" | "no_handler" | "handler_error"
    detail: str


AUTH_CONTEXT = b"deferd-cluster-auth-v2"
INITIATOR = b"initiator"  # the side that opened the connection
ACCEPTOR = b"acceptor"


def prove(secret: bytes, role: bytes, verifier_challenge: bytes, prover_challenge: bytes) -> bytes:
    """The proof that the side in `role` knows the secret, for this connection only."""
    data = AUTH_CONTEXT + role + verifier_challenge + prover_challenge
    return hmac.new(secret, data, hashlib.sha256).digest()


async def handshake(send, recv, hello: Hello, secret: bytes | None, initiator: bool) -> Hello:
    """Run our side of the handshake and return the peer's HELLO.

    `send(message)` and `recv()` move one message over the new connection. `initiator`: we
    opened it.
    """
    challenge = secrets.token_bytes(32) if secret is not None else b""
    ours = dataclasses.replace(hello, challenge=challenge)
    await send(ours)
    theirs = await recv()
    if not isinstance(theirs, Hello):
        raise HandshakeError(f"expected hello, got {theirs.type}")
    if not set(ours.protocol_versions) & set(theirs.protocol_versions):
        raise HandshakeError(
            f"no common protocol version (ours {ours.protocol_versions}, "
            f"theirs {theirs.protocol_versions})"
        )

    if secret is None:
        if theirs.challenge:
            raise HandshakeError("peer requires authentication but no secret is configured")
        return theirs
    if len(theirs.challenge) != 32:
        raise HandshakeError("peer did not offer an authentication challenge")
    if theirs.challenge == ours.challenge:
        raise HandshakeError("peer reflected our challenge")

    our_role, their_role = (INITIATOR, ACCEPTOR) if initiator else (ACCEPTOR, INITIATOR)
    await send(AuthProof(prove(secret, our_role, theirs.challenge, challenge)))
    reply = await recv()
    if not isinstance(reply, AuthProof) or not hmac.compare_digest(
        prove(secret, their_role, challenge, theirs.challenge), reply.proof
    ):
        raise HandshakeError("authentication failed")
    return theirs
