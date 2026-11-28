"""The admin HTTP server (default port 9090): /healthz, /readyz, /metrics, /debug/*.

It runs on its own thread with its own event loop, so it still answers when the scheduler's
loop is busy (CPU-heavy handlers, a burst of jobs):

- /healthz (liveness) is answered right on the admin thread by `health()`, which must be cheap
  and thread-safe. It fails only when the scheduler's loop is stuck, not when it is slow.
  When the probe was served by a busy loop it timed out, Kubernetes restarted the container,
  and every running job ran again.
- Every other route calls its function on the scheduler's loop, with a timeout. A starved loop
  fails /readyz with "busy", which sheds traffic without a restart.

/healthz must never depend on other pods, or an outage elsewhere restarts healthy pods.
"""

import asyncio
import json
import logging
import threading
from collections.abc import Callable

log = logging.getLogger("deferd.admin")

REASONS = {
    200: "OK",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    500: "Internal Server Error",
    503: "Service Unavailable",
}
READ_TIMEOUT = 5.0
BUSY = "busy: the scheduler's event loop is slow to respond"


def text(status: int, body: str) -> tuple[int, str, bytes]:
    return status, "text/plain; charset=utf-8", (body + "\n").encode()


def as_json(status: int, obj) -> tuple[int, str, bytes]:
    return status, "application/json", json.dumps(obj, default=str).encode()


class AdminServer:
    def __init__(
        self,
        host: str,
        port: int,
        health: Callable[[], bool],
        ready: Callable[[], tuple[bool, str]],
        metrics: Callable[[], bytes],
        members: Callable[[], object],
        jobs: Callable[[str | None], object],
        timeout: float = 3.0,
    ) -> None:
        """`health` runs on the admin thread; the others on the scheduler's loop."""
        self.host = host
        self.requested_port = port
        self.health = health
        self.ready = ready
        self.metrics = metrics
        self.members = members
        self.jobs = jobs
        self.timeout = timeout
        self.main_loop: asyncio.AbstractEventLoop | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: threading.Thread | None = None
        self.server: asyncio.Server | None = None
        self.error: BaseException | None = None

    @property
    def port(self) -> int:
        """The port actually bound (when started with port 0)."""
        if self.server is not None and self.server.sockets:
            return int(self.server.sockets[0].getsockname()[1])
        return self.requested_port

    async def start(self) -> None:
        """Bind and serve on a new thread. Raises what binding raised (e.g. port in use)."""
        if self.thread is not None:
            return
        self.main_loop = asyncio.get_running_loop()
        self.error = None
        bound = threading.Event()
        self.thread = threading.Thread(
            target=self._run, args=(bound,), name="deferd-admin", daemon=True
        )
        self.thread.start()
        await asyncio.to_thread(bound.wait)
        if self.error is not None:
            self.thread.join()
            self.thread = None
            raise self.error

    async def stop(self) -> None:
        loop, thread = self.loop, self.thread
        if loop is None or thread is None:
            return
        loop.call_soon_threadsafe(loop.stop)
        await asyncio.to_thread(thread.join, 10)
        self.loop = self.thread = self.server = None

    # On the admin thread

    def _run(self, bound: threading.Event) -> None:
        loop = asyncio.new_event_loop()
        try:
            try:
                server = loop.run_until_complete(
                    asyncio.start_server(self._handle, self.host, self.requested_port)
                )
            except BaseException as e:  # start() raises it on the caller's loop
                self.error = e
                return
            self.server = server
            self.loop = loop
            bound.set()
            loop.run_forever()
            server.close()
            loop.run_until_complete(server.wait_closed())
        finally:
            bound.set()
            loop.close()

    async def _on_main(self, fn, *args):
        """Call fn(*args) on the scheduler's loop. TimeoutError if it doesn't get to it."""
        assert self.main_loop is not None

        async def call():
            return fn(*args)

        future = asyncio.run_coroutine_threadsafe(call(), self.main_loop)
        try:
            return await asyncio.wait_for(asyncio.wrap_future(future), self.timeout)
        except TimeoutError:
            future.cancel()
            raise

    async def _route(self, method: str, path: str) -> tuple[int, str, bytes]:
        if method != "GET":
            return text(405, "method not allowed")
        path = path.split("?", 1)[0]
        try:
            if path == "/healthz":
                return text(200, "ok") if self.health() else text(503, "unhealthy")
            if path == "/readyz":
                ok, reason = await self._on_main(self.ready)
                return text(200 if ok else 503, reason)
            if path == "/metrics":
                return (
                    200,
                    "text/plain; version=0.0.4; charset=utf-8",
                    await self._on_main(self.metrics),
                )
            if path == "/debug/members":
                return as_json(200, await self._on_main(self.members))
            if path in ("/debug/jobs", "/debug/jobs/"):
                return as_json(200, await self._on_main(self.jobs, None))
            if path.startswith("/debug/jobs/"):
                result = await self._on_main(self.jobs, path[len("/debug/jobs/") :])
                return text(404, "no such job") if result is None else as_json(200, result)
        except TimeoutError:
            return text(503, BUSY)
        except Exception:
            log.exception("admin endpoint %s failed", path)
            return text(500, "internal error")
        return text(404, "not found")

    async def _handle(self, reader, writer) -> None:
        try:
            try:
                raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), READ_TIMEOUT)
            except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                return
            parts = raw.split(b"\r\n", 1)[0].decode("latin-1").split(" ")
            if len(parts) == 3:
                status, content_type, body = await self._route(parts[0], parts[1])
            else:
                status, content_type, body = text(400, "bad request")
            head = (
                f"HTTP/1.1 {status} {REASONS.get(status, 'Unknown')}\r\n"
                f"Content-Type: {content_type}\r\nContent-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            )
            writer.write(head.encode() + body)
            await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
