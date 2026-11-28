"""The local socket between web workers and the scheduler process (`deferd run`).

In dedicated mode one scheduler process per pod is the cluster member. Web workers (gunicorn,
uvicorn workers, Flask, Django) don't join the cluster; they send schedule requests to that
process over a Unix socket (loopback TCP on Windows) with LocalClient or SyncLocalClient.

Same frames and envelopes as the cluster (see cluster/network/wire.py). The payload travels as
a JSON string so msgpack never changes it (tuples, int keys, big ints).

schedule() returns once the scheduler process reached the commit point, and fails at once if
the process isn't there: requests are never queued in the worker's memory. A dropped
connection isn't retried within a call (the request may already have been accepted); the next
call reconnects.
"""

import asyncio
import contextlib
import json
import logging
import os
import socket
import stat
import struct
import sys
import threading
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from deferd import errors
from deferd.cluster.network import wire
from deferd.cluster.network.wire import Envelope, Message, message
from deferd.config import is_loopback
from deferd.errors import (
    ConfigurationError,
    DeferdError,
    PayloadNotSerializable,
    SchedulerUnavailable,
)

log = logging.getLogger("deferd.local")

DEFAULT_TIMEOUT = 30.0
WINDOWS_DEFAULT_PORT = 7947
NO_INCARNATION = UUID(int=0)


@message("client.schedule")
@dataclass(slots=True)
class ScheduleRequest(Message):
    handler: str
    payload_json: str
    delay: timedelta | None = None
    at: datetime | None = None
    durability: str | None = None


@message("client.scheduled")
@dataclass(slots=True)
class ScheduleReply(Message):
    job_id: UUID


@message("client.error")
@dataclass(slots=True)
class ScheduleError(Message):
    error_type: str  # a class name from deferd.errors
    message: str


def encode(msg: Message, sender: str, reply_to: UUID | None = None) -> tuple[UUID, bytes]:
    message_id = uuid4()
    envelope = Envelope(msg.type, message_id, reply_to, sender, NO_INCARNATION, wire.to_body(msg))
    return message_id, wire.encode(envelope)


def decode(data: bytes) -> tuple[Envelope, Message]:
    envelope = wire.decode(data)
    return envelope, wire.from_body(envelope.type, envelope.body)


# Endpoints: "unix:/path/to.sock" or "tcp:127.0.0.1:PORT"


def default_endpoint(app_name: str) -> str:
    """A Unix socket under /tmp, or loopback TCP on Windows (asyncio has no Unix sockets there)."""
    if not app_name or not all(c.isalnum() or c in "._-" for c in app_name):
        raise ConfigurationError(f"invalid app_name for a socket name: {app_name!r}")
    if sys.platform == "win32":
        return f"tcp:127.0.0.1:{WINDOWS_DEFAULT_PORT}"
    return f"unix:/tmp/deferd-{app_name}.sock"


def parse_endpoint(endpoint: str) -> tuple[str, str, int]:
    """("unix", path, 0) or ("tcp", host, port). TCP must be loopback: the local socket is
    never exposed on the network."""
    scheme, _, rest = endpoint.partition(":")
    if scheme == "unix":
        if not rest:
            raise ConfigurationError(f"endpoint {endpoint!r} has no socket path")
        if sys.platform == "win32":
            raise ConfigurationError("Unix sockets are not supported on Windows; use tcp:")
        return "unix", rest, 0
    if scheme == "tcp":
        host, sep, port = rest.rpartition(":")
        if not sep or not host or not port.isdecimal() or int(port) > 65535:
            raise ConfigurationError(f"endpoint {endpoint!r} must look like tcp:127.0.0.1:PORT")
        host = host.removeprefix("[").removesuffix("]")
        if not is_loopback(host):
            raise ConfigurationError(f"tcp endpoint must be a loopback address, got {host!r}")
        return "tcp", host, int(port)
    raise ConfigurationError(f"endpoint {endpoint!r} must start with 'unix:' or 'tcp:'")


def tcp_endpoint(host: str, port: int) -> str:
    return f"tcp:[{host}]:{port}" if ":" in host else f"tcp:{host}:{port}"


# The server, inside the scheduler process

ScheduleFn = Callable[
    ..., Awaitable[UUID]
]  # engine.schedule(handler, payload, delay=, at=, durability=)


class LocalServer:
    def __init__(self, endpoint: str, schedule: ScheduleFn) -> None:
        self.endpoint = endpoint
        self.schedule = schedule
        self.address = endpoint  # the real address once started (port 0 resolved)
        self.server: asyncio.Server | None = None
        self.unix_path: str | None = None
        self.writers: set[asyncio.StreamWriter] = set()
        self.tasks: set[asyncio.Task] = set()

    async def start(self) -> None:
        if self.server is not None:
            raise RuntimeError("server already started")
        kind, host, port = parse_endpoint(self.endpoint)
        if kind == "unix":
            remove_stale_socket(host)
            self.server = await asyncio.start_unix_server(self._on_connect, path=host)  # type: ignore[attr-defined]
            os.chmod(host, 0o600)
            self.unix_path = host
            self.address = f"unix:{host}"
        else:
            self.server = await asyncio.start_server(self._on_connect, host, port)
            bound = self.server.sockets[0].getsockname()
            self.address = tcp_endpoint(str(bound[0]), int(bound[1]))

    async def stop(self) -> None:
        server, self.server = self.server, None
        if server is None:
            return
        server.close()
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        for writer in list(self.writers):
            writer.close()
        await asyncio.gather(*tasks, return_exceptions=True)
        await server.wait_closed()
        if self.unix_path is not None:
            with contextlib.suppress(OSError):
                os.unlink(self.unix_path)
            self.unix_path = None

    async def _on_connect(self, reader, writer) -> None:
        # Each request runs in its own task, so one connection carries many at once; replies
        # are matched by reply_to.
        self.writers.add(writer)
        lock = asyncio.Lock()
        requests: set[asyncio.Task] = set()
        try:
            while True:
                envelope, msg = decode(await wire.read_frame(reader))
                if not isinstance(msg, ScheduleRequest):
                    await self._reply(
                        writer, lock, envelope, ScheduleError("DeferdError", "unexpected message")
                    )
                    continue
                task = asyncio.create_task(self._serve(writer, lock, envelope, msg))
                requests.add(task)
                self.tasks.add(task)
                task.add_done_callback(requests.discard)
                task.add_done_callback(self.tasks.discard)
        except (asyncio.IncompleteReadError, OSError, wire.WireError) as e:
            log.debug("closing local client connection: %r", e)
        finally:
            for task in requests:
                task.cancel()
            self.writers.discard(writer)
            writer.close()
            with contextlib.suppress(OSError, asyncio.CancelledError):
                await writer.wait_closed()

    async def _serve(self, writer, lock, envelope: Envelope, request: ScheduleRequest) -> None:
        try:
            try:
                payload = json.loads(request.payload_json)
            except ValueError as e:
                raise PayloadNotSerializable(f"payload is not valid JSON: {e}") from e
            if not isinstance(payload, dict):
                raise PayloadNotSerializable("payload must be a JSON object")
            job_id = await self.schedule(
                request.handler,
                payload,
                delay=request.delay,
                at=request.at,
                durability=request.durability,
            )
            reply: Message = ScheduleReply(job_id)
        except DeferdError as e:
            reply = ScheduleError(type(e).__name__, str(e))
        except Exception:
            log.exception("local schedule request failed")
            reply = ScheduleError("DeferdError", "internal error in the scheduler process")
        await self._reply(writer, lock, envelope, reply)

    async def _reply(self, writer, lock, envelope: Envelope, reply: Message) -> None:
        try:
            _, frame = encode(reply, "scheduler", reply_to=envelope.message_id)
            async with lock:
                writer.write(frame)
                await writer.drain()
        except (OSError, wire.WireError):
            writer.close()  # the client is gone


def remove_stale_socket(path: str) -> None:
    try:
        mode = os.lstat(path).st_mode
    except FileNotFoundError:
        return
    if not stat.S_ISSOCK(mode):
        raise ConfigurationError(f"{path} exists and is not a socket")
    os.unlink(path)


# The clients, in web workers


def build_request(handler: str, payload, delay, at, durability) -> tuple[UUID, bytes]:
    if at is not None and at.tzinfo is None:
        raise ConfigurationError("at must be a timezone-aware datetime")
    if not isinstance(payload, dict):
        raise PayloadNotSerializable("payload must be a dict")
    try:
        payload_json = json.dumps(payload, allow_nan=False)
    except (TypeError, ValueError, RecursionError) as e:
        raise PayloadNotSerializable(f"payload is not JSON-serializable: {e}") from e
    try:
        return encode(ScheduleRequest(handler, payload_json, delay, at, durability), "client")
    except wire.WireError as e:
        raise PayloadNotSerializable(f"request cannot be encoded: {e}") from e


def job_id_from(reply: Message) -> UUID:
    if isinstance(reply, ScheduleReply):
        return reply.job_id
    if isinstance(reply, ScheduleError):
        error = getattr(errors, reply.error_type, None)
        if not (isinstance(error, type) and issubclass(error, DeferdError)):
            error = DeferdError
        raise error(reply.message)
    raise DeferdError(f"unexpected reply {reply.type!r} from the scheduler process")


def unavailable(endpoint: str, why) -> SchedulerUnavailable:
    return SchedulerUnavailable(f"scheduler process at {endpoint} is unavailable: {why}")


class LocalClient:
    """For async web workers. One connection, shared by concurrent schedule() calls."""

    def __init__(self, endpoint: str, timeout: float = DEFAULT_TIMEOUT) -> None:
        self.endpoint = endpoint
        self.target = parse_endpoint(endpoint)
        self.timeout = timeout
        self.writer: asyncio.StreamWriter | None = None
        self.reader_task: asyncio.Task | None = None
        self.waiting: dict[UUID, asyncio.Future] = {}
        self.connect_lock = asyncio.Lock()
        self.write_lock = asyncio.Lock()

    async def __aenter__(self) -> "LocalClient":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def schedule(
        self, handler: str, payload: dict, *, delay=None, at=None, durability=None
    ) -> UUID:
        message_id, frame = build_request(handler, payload, delay, at, durability)
        try:
            async with asyncio.timeout(self.timeout):
                writer = await self._connect()
                reply = asyncio.get_running_loop().create_future()
                self.waiting[message_id] = reply
                try:
                    async with self.write_lock:
                        writer.write(frame)
                        await writer.drain()
                    answer = await reply
                finally:
                    self.waiting.pop(message_id, None)
        except TimeoutError:
            raise unavailable(self.endpoint, f"no reply within {self.timeout}s") from None
        except OSError as e:
            await self.close()
            raise unavailable(self.endpoint, e) from e
        return job_id_from(answer)

    async def close(self) -> None:
        task, self.reader_task = self.reader_task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._lost()

    async def _connect(self) -> asyncio.StreamWriter:
        async with self.connect_lock:
            if self.writer is not None:
                return self.writer
            kind, host, port = self.target
            try:
                if kind == "unix":
                    reader, writer = await asyncio.open_unix_connection(host)  # type: ignore[attr-defined]
                else:
                    reader, writer = await asyncio.open_connection(host, port)
            except OSError as e:
                raise unavailable(self.endpoint, e) from e
            self.writer = writer
            self.reader_task = asyncio.create_task(self._read_loop(reader))
            return writer

    async def _read_loop(self, reader) -> None:
        try:
            while True:
                envelope, msg = decode(await wire.read_frame(reader))
                reply = self.waiting.pop(envelope.reply_to, None) if envelope.reply_to else None
                if reply is not None and not reply.done():
                    reply.set_result(msg)
        except (asyncio.IncompleteReadError, OSError, wire.WireError):
            pass
        finally:
            self._lost()

    def _lost(self) -> None:
        """The connection is gone: fail every waiting call; the next one reconnects."""
        writer, self.writer = self.writer, None
        if writer is not None:
            writer.close()
        waiting, self.waiting = self.waiting, {}
        for reply in waiting.values():
            if not reply.done():
                reply.set_exception(SchedulerUnavailable("connection to scheduler was lost"))


class SyncLocalClient:
    """For Flask and classic Django workers: a blocking socket, no event loop. Thread-safe."""

    def __init__(self, endpoint: str, timeout: float = DEFAULT_TIMEOUT) -> None:
        self.endpoint = endpoint
        self.target = parse_endpoint(endpoint)
        self.timeout = timeout
        self.lock = threading.Lock()
        self.sock: socket.socket | None = None

    def __enter__(self) -> "SyncLocalClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def schedule(
        self, handler: str, payload: dict, *, delay=None, at=None, durability=None
    ) -> UUID:
        message_id, frame = build_request(handler, payload, delay, at, durability)
        with self.lock:
            try:
                sock = self._connect()
                sock.sendall(frame)
                while True:
                    envelope, reply = decode(self._read_frame(sock))
                    if envelope.reply_to == message_id:
                        break
            except (OSError, wire.WireError) as e:
                self._close_socket()
                if isinstance(e, TimeoutError):
                    raise unavailable(self.endpoint, f"no reply within {self.timeout}s") from e
                raise unavailable(self.endpoint, e) from e
        return job_id_from(reply)

    def close(self) -> None:
        with self.lock:
            self._close_socket()

    def _close_socket(self) -> None:
        sock, self.sock = self.sock, None
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()

    def _connect(self) -> socket.socket:
        if self.sock is not None:
            return self.sock
        kind, host, port = self.target
        if kind == "unix":
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)  # type: ignore[attr-defined]
            address: Any = host
        else:
            sock = socket.socket(
                socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM
            )
            address = (host, port)
        sock.settimeout(self.timeout)
        try:
            sock.connect(address)
        except OSError:
            sock.close()
            raise
        self.sock = sock
        return sock

    def _read_frame(self, sock: socket.socket) -> bytes:
        (length,) = struct.unpack(">I", self._read_exactly(sock, 4))
        if length > wire.MAX_FRAME_BYTES:
            raise wire.WireError(f"peer announced a frame of {length} bytes")
        return self._read_exactly(sock, length)

    def _read_exactly(self, sock: socket.socket, count: int) -> bytes:
        chunks = []
        while count:
            chunk = sock.recv(min(count, 65536))
            if not chunk:
                raise ConnectionError("connection closed by the scheduler process")
            chunks.append(chunk)
            count -= len(chunk)
        return b"".join(chunks)
