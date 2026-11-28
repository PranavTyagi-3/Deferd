"""What goes over the wire between pods: messages, envelopes, frames and the handshake.

A message is a small dataclass registered under a name with `@message("...")`. Its fields hold
plain values (str, int, bool, bytes, lists, dicts) or UUID, datetime, timedelta and Job, which
msgpack carries as extension types.

On the wire, each message is wrapped in an envelope (who sent it, which request it answers),
packed with msgpack and prefixed with a 4-byte length.

A new connection starts with the handshake: both sides send HELLO with a random challenge, then
prove they know the shared secret by sending an HMAC of the other side's challenge. The secret
itself never crosses the wire.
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

PROTOCOL_VERSION = 1
MAX_FRAME_BYTES = 16 * 1024 * 1024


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


async def read_frame(reader: asyncio.StreamReader) -> bytes:
    """Read one frame. Raises asyncio.IncompleteReadError when the stream ends."""
    header = await reader.readexactly(4)
    (length,) = struct.unpack(">I", header)
    if length > MAX_FRAME_BYTES:
        raise WireError(f"peer announced a frame of {length} bytes (max {MAX_FRAME_BYTES})")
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


AUTH_CONTEXT = b"deferd-cluster-auth-v1"


def prove(secret: bytes, challenge: bytes) -> bytes:
    return hmac.new(secret, AUTH_CONTEXT + challenge, hashlib.sha256).digest()


async def handshake(send, recv, hello: Hello, secret: bytes | None) -> Hello:
    """Run our side of the handshake and return the peer's HELLO.

    `send(message)` and `recv()` move one message over the new connection.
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

    await send(AuthProof(prove(secret, theirs.challenge)))
    reply = await recv()
    if not isinstance(reply, AuthProof) or not hmac.compare_digest(
        prove(secret, challenge), reply.proof
    ):
        raise HandshakeError("authentication failed")
    return theirs
