"""E2E test app: handlers that report every run to the sink.

Run it with `deferd run e2eapp.jobs:scheduler` (the scheduler process); `web.py` is the app
container that schedules through the local socket, as web workers do in production.

Every run is reported twice: `start` before the work (the side effect a duplicate would repeat)
and `end` after it. The sink, not the logs, is what the tests count, because the logs of a
deleted pod are gone. A failing report raises, so deferd retries the job: that can only add a
duplicate, never hide a loss.
"""

import asyncio
import hashlib
import json
import os
import time
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit

from deferd import Durability, Scheduler

scheduler = Scheduler(
    app_name="e2e",
    discovery=os.environ.get("DEFERD_DISCOVERY", "static"),
)

SINK_URL = os.environ.get("DEFERD_E2E_SINK_URL", "http://deferd-e2e-sink:8080")
POD = os.environ.get("DEFERD_POD_NAME", "unknown")
CRLF = b"\r\n"


class _Sink:
    """A minimal keep-alive HTTP/1.1 client pool on asyncio streams.

    It replaced httpx here: a py-spy profile under load showed httpx's connection pool using
    about 80% of the scheduler process's CPU, so the test was mostly measuring its own reporting.
    """

    def __init__(self, url: str, size: int = 16) -> None:
        parts = urlsplit(url)
        self._host = parts.hostname or "localhost"
        self._port = parts.port or 80
        self._idle: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []
        self._slots = asyncio.Semaphore(size)

    async def post(self, path: str, doc: object) -> None:
        body = json.dumps(doc).encode()
        head = CRLF.join(
            [
                f"POST {path} HTTP/1.1".encode(),
                f"Host: {self._host}".encode(),
                b"Content-Type: application/json",
                f"Content-Length: {len(body)}".encode(),
                b"",
                b"",
            ]
        )
        async with self._slots:
            conn = self._idle.pop() if self._idle else None
            if conn is None:
                conn = await asyncio.open_connection(self._host, self._port)
            reader, writer = conn
            try:
                writer.write(head + body)
                await writer.drain()
                status = int((await reader.readline()).split()[1])
                length = 0
                while (line := await reader.readline()) not in (CRLF, b""):
                    name, _, value = line.decode("latin-1").partition(":")
                    if name.strip().lower() == "content-length":
                        length = int(value)
                await reader.readexactly(length)
            except BaseException:
                writer.close()
                raise
            self._idle.append(conn)
        if status != 200:
            raise OSError(f"sink answered {status}")


_sink: _Sink | None = None


async def _report(phase: str, ctx: Any) -> None:
    global _sink
    if _sink is None:
        _sink = _Sink(SINK_URL)
    body = {"job": str(ctx.job_id), "pod": POD, "attempt": ctx.attempt, "phase": phase}
    for attempt in range(5):  # ride out a brief sink hiccup before failing the job
        try:
            await asyncio.wait_for(_sink.post("/run", body), 10)
            return
        except (OSError, TimeoutError, ValueError, IndexError, asyncio.IncompleteReadError):
            if attempt == 4:
                raise
            await asyncio.sleep(0.2 * (attempt + 1))


def _burn(seconds: float) -> None:
    """Pure CPU work, like hashing or rendering a report."""
    end = time.perf_counter() + seconds
    digest = b"deferd"
    while time.perf_counter() < end:
        digest = hashlib.sha256(digest).digest()


@scheduler.handler(timeout=timedelta(seconds=30), max_attempts=10)
async def record_run(payload: dict[str, Any], ctx: Any) -> None:
    """Fast handler used by the scenario tests."""
    await _report("start", ctx)
    await _report("end", ctx)


async def _work(payload: dict[str, Any], ctx: Any) -> None:
    """kind: "fast", "sleep" (I/O-bound for `seconds`) or "cpu" (CPU-bound in a thread)."""
    await _report("start", ctx)
    kind = payload.get("kind", "fast")
    seconds = float(payload.get("seconds", 0))
    if kind == "sleep":
        await asyncio.sleep(seconds)
    elif kind == "cpu":
        await asyncio.to_thread(_burn, seconds)
    await _report("end", ctx)


@scheduler.handler(timeout=timedelta(minutes=3), max_attempts=5)
async def work(payload: dict[str, Any], ctx: Any) -> None:
    await _work(payload, ctx)


@scheduler.handler(
    timeout=timedelta(minutes=3),
    max_attempts=5,
    durability=Durability(replicas=2, min_replicas=1),
)
async def work_two_backups(payload: dict[str, Any], ctx: Any) -> None:
    """Same as `work`, but each job has two backups (one must acknowledge)."""
    await _work(payload, ctx)


@scheduler.handler(timeout=timedelta(minutes=3), max_attempts=5, durability=Durability.PERSISTED)
async def work_persisted(payload: dict[str, Any], ctx: Any) -> None:
    """Same as `work`, but each job is written to the store."""
    await _work(payload, ctx)


@scheduler.handler(timeout=timedelta(minutes=3), max_attempts=5, durability=Durability.DURABLE)
async def work_durable(payload: dict[str, Any], ctx: Any) -> None:
    """Same as `work`, but each job is written to the store and replicated."""
    await _work(payload, ctx)


@scheduler.handler(timeout=timedelta(seconds=5), max_attempts=5)
async def slow_first(payload: dict[str, Any], ctx: Any) -> None:
    """Attempt 1 outlives the 5 s timeout; attempt 2 succeeds."""
    await _report("start", ctx)
    if ctx.attempt == 1:
        await asyncio.sleep(10)
    await _report("end", ctx)
