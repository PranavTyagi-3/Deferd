"""Talking to other pods over TCP.

Each pod opens one outgoing connection per peer, on the first message to it, and accepts
incoming connections separately; two pods may hold a connection each way. A reply goes back on
the connection its request came in on. Every connection starts with the handshake from wire.py
and carries nothing else until it succeeds.

Outgoing messages for a peer go into that peer's queue, and one writer task per connection
writes them out in small batches. If the connection drops, the link reconnects with backoff and
the queue is kept, so nothing queued is lost by a reconnect.

Incoming messages: replies wake the waiting request at once. Everything else is handled one
message at a time, in arrival order, per connection. Handlers must therefore be quick: a slow
one holds up every later message from that peer.

The envelope has no "expects a reply" flag. A handler that returns a message has it sent back
as the reply. Failures always send back an ErrorReply, which the other side simply ignores when
nothing is waiting for it.
"""

import asyncio
import contextlib
import logging
import random
from datetime import timedelta
from uuid import UUID

from deferd.clock import Clock, sleep_or_wake
from deferd.cluster.network import wire
from deferd.cluster.network.base import Handler, Sender, Transport, TransportError
from deferd.cluster.network.wire import Envelope, ErrorReply, HandshakeError, Hello, Message

log = logging.getLogger("deferd.cluster.tcp")

WIRE_ERRORS = (OSError, asyncio.IncompleteReadError, wire.WireError)
QUEUE_SIZE = 10_000  # messages waiting for one peer; senders wait when it's full
MAX_BATCH = 256  # messages written in one go
LINGER = 0.001  # seconds a writer waits for more messages to batch
DISPATCH_QUEUE_SIZE = 1000
RECONNECT_MIN = 0.05
RECONNECT_MAX = 5.0
CONNECT_TIMEOUT = 5.0
HANDSHAKE_TIMEOUT = 5.0
MAX_HANDSHAKES = 64  # inbound connections not yet authenticated; more are closed at once


class PeerQueue:
    """Frames waiting to be written to one peer."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=QUEUE_SIZE)
        self.held: list[bytes] = []  # handed back by a writer whose connection died

    def __len__(self) -> int:
        return len(self.held) + self.queue.qsize()

    async def put(self, frame: bytes) -> None:
        await self.queue.put(frame)

    def requeue(self, frames: list[bytes]) -> None:
        """Put back frames a writer took but never wrote, at the front, in order."""
        self.held[:0] = frames

    async def next_batch(self) -> list[bytes]:
        """Wait for one frame, then take whatever else arrives within LINGER."""
        if self.held:
            batch, self.held = self.held[:MAX_BATCH], self.held[MAX_BATCH:]
            return batch
        batch = [await self.queue.get()]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + LINGER
        try:
            while len(batch) < MAX_BATCH:
                if not self.queue.empty():
                    batch.append(self.queue.get_nowait())
                    continue
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.queue.get(), remaining))
                except TimeoutError:
                    break
        except asyncio.CancelledError:
            # the connection closed while we waited for more: keep the frames for the next one
            self.requeue(batch)
            raise
        return batch


class Connection:
    """A connection that passed the handshake."""

    def __init__(self, reader, writer, peer: Hello, queue: PeerQueue) -> None:
        self.reader: asyncio.StreamReader = reader
        self.writer: asyncio.StreamWriter = writer
        self.peer = peer
        self.queue = queue  # where replies on this connection are written
        self.sender = Sender(peer.member_id, peer.incarnation)
        self.incoming: asyncio.Queue[tuple[Envelope, Message]] = asyncio.Queue(DISPATCH_QUEUE_SIZE)
        self.aborted = False

    def abort(self) -> None:
        self.aborted = True
        with contextlib.suppress(Exception):
            self.writer.close()


class Link:
    """Our outgoing connection to one peer, and the queue feeding it."""

    def __init__(self, peer_id: str, address: str) -> None:
        self.peer_id = peer_id
        self.address = address
        self.queue = PeerQueue()
        self.task: asyncio.Task | None = None
        self.conn: Connection | None = None
        self.wake = asyncio.Event()  # cuts a reconnect backoff short


class TcpTransport(Transport):
    def __init__(
        self,
        member_id: str,
        incarnation: UUID,
        host: str,
        port: int,
        clock: Clock,
        rng: random.Random,
        secret: bytes | None,
    ) -> None:
        self.member_id = member_id
        self.incarnation = incarnation
        self.host = host
        self.port = port
        self.clock = clock
        self.rng = rng
        self.secret = secret
        self.hello = Hello(member_id, incarnation, [wire.PROTOCOL_VERSION])

        self.handlers: dict[str, Handler] = {}
        self.peers: dict[str, str] = {}
        self.links: dict[str, Link] = {}
        self.pending: dict[UUID, tuple[asyncio.Future, str]] = {}  # message_id -> (reply, peer)
        self.inbound: set[Connection] = set()
        self.inbound_tasks: set[asyncio.Task] = set()
        self.handshaking = 0  # inbound connections in the handshake right now
        self.server: asyncio.Server | None = None
        self.started = False
        self.stopped = False

    @property
    def address(self) -> str:
        """The host:port actually bound (port 0 is resolved once started)."""
        return f"{self.host}:{self.port}"

    async def start(self) -> None:
        if self.started:
            return
        self.server = await asyncio.start_server(self._on_inbound, self.host, self.port)
        self.port = int(self.server.sockets[0].getsockname()[1])
        self.started = True

    async def stop(self) -> None:
        if self.stopped:
            return
        self.stopped = True
        if self.server is not None:
            self.server.close()
        tasks = list(self.inbound_tasks)
        for link in self.links.values():
            if link.task is not None:
                tasks.append(link.task)
            if link.conn is not None:
                link.conn.abort()
        for conn in list(self.inbound):
            conn.abort()
        for task in tasks:
            task.cancel()
        self.links.clear()
        self._fail_pending(None, "transport stopped")
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.server is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.server.wait_closed(), 2.0)

    def set_peers(self, peers: dict[str, str]) -> None:
        for peer_id, link in list(self.links.items()):
            if peers.get(peer_id) != link.address:
                self._drop_link(peer_id, "peer removed or moved")
        self.peers = dict(peers)

    def reset(self, peer: str) -> None:
        link = self.links.get(peer)
        if link is None:
            return
        if link.conn is not None:
            link.conn.abort()  # the link reconnects at once and keeps its queue
        link.wake.set()

    def subscribe(self, message_type: type[Message], handler: Handler) -> None:
        self.handlers[message_type.type] = handler

    async def send(self, to: str, message: Message) -> None:
        link = self._link(to)
        _, frame = self._frame(message)
        await link.queue.put(frame)

    async def request(self, to: str, message: Message, timeout: timedelta) -> Message:
        link = self._link(to)
        message_id, frame = self._frame(message)
        reply = asyncio.get_running_loop().create_future()
        self.pending[message_id] = (reply, to)
        try:
            async with asyncio.timeout(timeout.total_seconds()):
                await link.queue.put(frame)
                return await reply
        except TimeoutError:
            raise TransportError(f"request to {to} timed out after {timeout}") from None
        finally:
            self.pending.pop(message_id, None)

    # Building frames

    def _frame(self, message: Message, reply_to: UUID | None = None) -> tuple[UUID, bytes]:
        message_id = UUID(int=self.rng.getrandbits(128), version=4)
        envelope = Envelope(
            type=message.type,
            message_id=message_id,
            reply_to=reply_to,
            sender_id=self.member_id,
            sender_incarnation=self.incarnation,
            body=wire.to_body(message),
        )
        try:
            return message_id, wire.encode(envelope)
        except wire.WireError as e:
            raise TransportError(str(e)) from e

    def _error_frame(self, request_id: UUID, code: str, detail: str) -> bytes:
        return self._frame(ErrorReply(code, detail[:500]), request_id)[1]

    # Outgoing links

    def _link(self, to: str) -> Link:
        if self.stopped or not self.started:
            raise TransportError("transport is not running")
        address = self.peers.get(to)
        if address is None:
            raise TransportError(f"unknown peer {to!r}")
        link = self.links.get(to)
        if link is None:
            link = Link(to, address)
            self.links[to] = link
        if link.task is None or link.task.done():
            link.task = asyncio.create_task(self._run_link(link), name=f"deferd-link-{to}")
        return link

    def _drop_link(self, peer_id: str, reason: str) -> None:
        link = self.links.pop(peer_id, None)
        if link is None:
            return
        if link.task is not None:
            link.task.cancel()
        if link.conn is not None:
            link.conn.abort()
        self._fail_pending(peer_id, reason)

    def _fail_pending(self, peer_id: str | None, reason: str) -> None:
        """Fail the requests waiting on `peer_id` (all of them for None)."""
        for message_id, (reply, peer) in list(self.pending.items()):
            if peer_id is None or peer == peer_id:
                del self.pending[message_id]
                if not reply.done():
                    reply.set_exception(TransportError(reason))

    def _backoff(self, attempt: int) -> timedelta:
        delay = min(RECONNECT_MAX, RECONNECT_MIN * 2**attempt)
        return timedelta(seconds=delay * self.rng.uniform(0.5, 1.0))

    async def _run_link(self, link: Link) -> None:
        """Keep a connection to the peer open, reconnecting with backoff."""
        attempt = 0
        while True:
            try:
                conn = await self._connect(link)
            except (*WIRE_ERRORS, HandshakeError, TimeoutError, ValueError) as e:
                log.debug("connect to %s (%s) failed: %r", link.peer_id, link.address, e)
                self._fail_pending(link.peer_id, f"cannot reach {link.peer_id}: {e!r}")
                delay = self._backoff(attempt)
                attempt += 1
            else:
                attempt = 0
                link.conn = conn
                try:
                    await self._run_connection(conn)
                finally:
                    link.conn = None
                    conn.abort()
                self._fail_pending(link.peer_id, f"connection to {link.peer_id} lost")
                delay = self._backoff(0)

            # Back off, unless reset() or an incoming connection from the peer wakes us first.
            if not link.wake.is_set():
                await sleep_or_wake(self.clock, self.clock.now() + delay, link.wake)
            link.wake.clear()

    async def _connect(self, link: Link) -> Connection:
        host, _, port = link.address.rpartition(":")
        if not host or not port.isdigit():
            raise ValueError(f"bad peer address {link.address!r}")
        async with asyncio.timeout(CONNECT_TIMEOUT):
            reader, writer = await asyncio.open_connection(host.strip("[]"), int(port))
        try:
            peer = await self._handshake(reader, writer, initiator=True)
            if peer.member_id != link.peer_id:
                raise HandshakeError(f"expected {link.peer_id!r}, peer is {peer.member_id!r}")
        except BaseException:
            writer.close()
            raise
        return Connection(reader, writer, peer, link.queue)

    # Handshake and incoming connections

    async def _handshake(self, reader, writer, initiator: bool) -> Hello:
        async def send(message: Message) -> None:
            writer.write(self._frame(message)[1])
            await writer.drain()

        async def recv() -> Message:
            try:
                frame = await wire.read_frame(reader, wire.HANDSHAKE_FRAME_BYTES)
                envelope = wire.decode(frame)
                if envelope.type not in ("cluster.hello", "cluster.hello_proof"):
                    raise HandshakeError(f"unexpected {envelope.type} during handshake")
                return wire.from_body(envelope.type, envelope.body)
            except WIRE_ERRORS as e:
                raise HandshakeError(f"handshake failed: {e!r}") from e

        async with asyncio.timeout(HANDSHAKE_TIMEOUT):
            return await wire.handshake(send, recv, self.hello, self.secret, initiator)

    async def _on_inbound(self, reader, writer) -> None:
        task = asyncio.current_task()
        if task is not None:
            self.inbound_tasks.add(task)
        conn = None
        try:
            if self.stopped:
                return
            if self.handshaking >= MAX_HANDSHAKES:
                log.warning(
                    "refusing an inbound connection: %d handshakes already open", MAX_HANDSHAKES
                )
                return
            self.handshaking += 1
            try:
                peer = await self._handshake(reader, writer, initiator=False)
            except (*WIRE_ERRORS, HandshakeError, TimeoutError) as e:
                log.warning("rejected inbound connection: %r", e)
                return
            finally:
                self.handshaking -= 1
            conn = Connection(reader, writer, peer, PeerQueue())
            self.inbound.add(conn)
            # The peer just reached us, so it's reachable. If our own link to it is backing
            # off after failed connects, retry now. A live link is left alone: aborting it would
            # make the two sides keep reconnecting to each other.
            link = self.links.get(peer.member_id)
            if link is not None and link.conn is None:
                link.wake.set()
            await self._run_connection(conn)
        finally:
            if conn is not None:
                self.inbound.discard(conn)
            writer.close()
            if task is not None:
                self.inbound_tasks.discard(task)

    # One connection: a writer, a reader and a dispatcher

    async def _run_connection(self, conn: Connection) -> None:
        tasks = [
            asyncio.create_task(self._write_loop(conn)),
            asyncio.create_task(self._read_loop(conn)),
            asyncio.create_task(self._dispatch_loop(conn)),
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            conn.abort()

    async def _write_loop(self, conn: Connection) -> None:
        try:
            while True:
                batch = await conn.queue.next_batch()
                if conn.aborted:
                    # Reset while we were taking this batch: keep it for the next connection.
                    conn.queue.requeue(batch)
                    return
                conn.writer.write(b"".join(batch))
                await conn.writer.drain()
        except WIRE_ERRORS as e:
            log.debug("write to %s failed: %r", conn.peer.member_id, e)

    async def _read_loop(self, conn: Connection) -> None:
        try:
            while True:
                envelope = wire.decode(await wire.read_frame(conn.reader))
                if envelope.reply_to is not None:
                    self._on_reply(conn, envelope)
                    continue
                if envelope.type not in wire.MESSAGES:
                    detail = f"unsupported type {envelope.type!r}"
                    await conn.queue.put(
                        self._error_frame(envelope.message_id, "unsupported", detail)
                    )
                    continue
                try:
                    message = wire.from_body(envelope.type, envelope.body)
                except wire.WireError as e:
                    await conn.queue.put(
                        self._error_frame(envelope.message_id, "bad_request", str(e))
                    )
                    continue
                await conn.incoming.put((envelope, message))
        except asyncio.IncompleteReadError:
            pass  # the peer closed the connection
        except WIRE_ERRORS as e:
            log.warning("dropping connection to %s: %r", conn.peer.member_id, e)

    def _on_reply(self, conn: Connection, envelope: Envelope) -> None:
        entry = self.pending.get(envelope.reply_to)  # type: ignore[arg-type]
        if entry is None or entry[1] != conn.peer.member_id:
            return  # late, duplicate, or not from the peer we asked
        reply = entry[0]
        del self.pending[envelope.reply_to]  # type: ignore[arg-type]
        if reply.done():
            return
        try:
            message = wire.from_body(envelope.type, envelope.body)
        except wire.WireError as e:
            reply.set_exception(TransportError(f"unreadable reply: {e}"))
            return
        if isinstance(message, ErrorReply):
            reply.set_exception(TransportError(f"{message.code}: {message.detail}"))
        else:
            reply.set_result(message)

    async def _dispatch_loop(self, conn: Connection) -> None:
        while True:
            envelope, message = await conn.incoming.get()
            handler = self.handlers.get(envelope.type)
            if handler is None:
                detail = f"no handler for {envelope.type!r}"
                await conn.queue.put(self._error_frame(envelope.message_id, "no_handler", detail))
                continue
            try:
                result = await handler(conn.sender, message)
            except Exception as e:
                log.exception("handler for %s failed", envelope.type)
                detail = f"{type(e).__name__}: {e}"
                await conn.queue.put(
                    self._error_frame(envelope.message_id, "handler_error", detail)
                )
                continue
            if result is None:
                continue
            try:
                frame = self._frame(result, envelope.message_id)[1]
            except TransportError as e:
                frame = self._error_frame(envelope.message_id, "handler_error", str(e))
            await conn.queue.put(frame)
