import asyncio
import sys
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from deferd.cluster.network import wire
from deferd.errors import (
    CapacityExceeded,
    ConfigurationError,
    DeferdError,
    DurabilityNotSatisfied,
    PayloadNotSerializable,
    SchedulerShuttingDown,
    SchedulerUnavailable,
    UnknownHandler,
)
from deferd.local import LocalClient, LocalServer, SyncLocalClient, default_endpoint, parse_endpoint

Call = tuple[str, dict[str, Any], timedelta | None, datetime | None, str | None]


class Recorder:
    def __init__(self) -> None:
        self.calls: list[Call] = []
        self.error: Exception | None = None
        self.gate: asyncio.Event | None = None

    async def __call__(
        self,
        handler: str,
        payload: dict[str, Any],
        delay: timedelta | None,
        at: datetime | None,
        durability: str | None,
    ) -> UUID:
        self.calls.append((handler, payload, delay, at, durability))
        if self.gate is not None:
            await self.gate.wait()
        if self.error is not None:
            raise self.error
        return uuid4()


@pytest.fixture
def rec() -> Recorder:
    return Recorder()


@pytest.fixture
async def server(rec: Recorder) -> AsyncIterator[LocalServer]:
    srv = LocalServer("tcp:127.0.0.1:0", rec)
    await srv.start()
    yield srv
    await srv.stop()


def test_client_messages_are_registered() -> None:
    for name in ("client.schedule", "client.scheduled", "client.error"):
        assert name in wire.MESSAGES


async def test_async_round_trip(server: LocalServer, rec: Recorder) -> None:
    client = LocalClient(server.address)
    job_id = await client.schedule("send_email", {"to": "a", "n": [1, 2], "k": {"x": None}})
    await client.close()
    assert isinstance(job_id, UUID)
    assert rec.calls == [
        ("send_email", {"to": "a", "n": [1, 2], "k": {"x": None}}, None, None, None)
    ]


async def test_options_passed_through(server: LocalServer, rec: Recorder) -> None:
    at = datetime(2030, 1, 2, 3, 4, 5, 678, tzinfo=UTC)
    async with LocalClient(server.address) as client:
        await client.schedule(
            "h", {}, delay=timedelta(seconds=90, microseconds=5), durability="strict"
        )
        await client.schedule("h", {}, at=at)
    assert rec.calls[0][2:] == (timedelta(seconds=90, microseconds=5), None, "strict")
    assert rec.calls[1][2:] == (None, at, None)


async def test_concurrent_requests_on_one_connection(server: LocalServer, rec: Recorder) -> None:
    rec.gate = asyncio.Event()
    async with LocalClient(server.address) as client:
        tasks = [asyncio.create_task(client.schedule("h", {"i": i})) for i in range(20)]
        while len(rec.calls) < 20:
            await asyncio.wait(tasks, timeout=0.001)
        rec.gate.set()
        ids = await asyncio.gather(*tasks)
    assert len(set(ids)) == 20
    assert sorted(c[1]["i"] for c in rec.calls) == list(range(20))


async def test_many_connections(server: LocalServer) -> None:
    clients = [LocalClient(server.address) for _ in range(5)]
    ids = await asyncio.gather(*(c.schedule("h", {}) for c in clients))
    assert len(set(ids)) == 5
    for c in clients:
        await c.close()


@pytest.mark.parametrize(
    "exc",
    [
        UnknownHandler("nope"),
        PayloadNotSerializable("bad"),
        CapacityExceeded("full"),
        DurabilityNotSatisfied("no backup"),
        SchedulerShuttingDown("leaving"),
        ConfigurationError("cfg"),
    ],
)
async def test_error_mapping_async(server: LocalServer, rec: Recorder, exc: DeferdError) -> None:
    rec.error = exc
    async with LocalClient(server.address) as client:
        with pytest.raises(type(exc)) as info:
            await client.schedule("h", {})
        assert str(info.value) == str(exc)
        # the connection stays usable after an error reply
        rec.error = None
        await client.schedule("h", {})


async def test_unexpected_server_exception_is_generic(server: LocalServer, rec: Recorder) -> None:
    rec.error = RuntimeError("secret internals")
    async with LocalClient(server.address) as client:
        with pytest.raises(DeferdError) as info:
            await client.schedule("h", {})
    assert type(info.value) is DeferdError
    assert "secret" not in str(info.value)


async def test_sync_round_trip_and_errors(server: LocalServer, rec: Recorder) -> None:
    def work() -> None:
        with SyncLocalClient(server.address) as client:
            assert isinstance(client.schedule("h", {"a": 1}, delay=timedelta(seconds=1)), UUID)
            rec.error = UnknownHandler("nope")
            with pytest.raises(UnknownHandler):
                client.schedule("h", {})
            rec.error = None
            client.schedule("h", {})  # same connection still works

    await asyncio.to_thread(work)
    assert rec.calls[0] == ("h", {"a": 1}, timedelta(seconds=1), None, None)


async def test_sync_thread_safe(server: LocalServer) -> None:
    client = SyncLocalClient(server.address)
    results = await asyncio.gather(
        *(asyncio.to_thread(client.schedule, "h", {"i": i}) for i in range(8))
    )
    await asyncio.to_thread(client.close)
    assert len(set(results)) == 8


def _free_endpoint() -> str:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"tcp:127.0.0.1:{s.getsockname()[1]}"


async def test_server_down_raises_immediately() -> None:
    endpoint = _free_endpoint()
    with pytest.raises(SchedulerUnavailable):
        await LocalClient(endpoint).schedule("h", {})
    with pytest.raises(SchedulerUnavailable):
        await asyncio.to_thread(SyncLocalClient(endpoint).schedule, "h", {})


async def test_server_restart_reconnects(rec: Recorder) -> None:
    srv = LocalServer("tcp:127.0.0.1:0", rec)
    await srv.start()
    endpoint = srv.address
    client = LocalClient(endpoint)
    sync = SyncLocalClient(endpoint)
    await client.schedule("h", {})
    await asyncio.to_thread(sync.schedule, "h", {})
    await srv.stop()
    with pytest.raises(SchedulerUnavailable):
        await client.schedule("h", {})
    with pytest.raises(SchedulerUnavailable):
        await asyncio.to_thread(sync.schedule, "h", {})

    srv2 = LocalServer(endpoint, rec)
    await srv2.start()
    try:
        await client.schedule("h", {})
        await asyncio.to_thread(sync.schedule, "h", {})
    finally:
        await client.close()
        await asyncio.to_thread(sync.close)
        await srv2.stop()


async def test_connection_drop_before_reply(rec: Recorder) -> None:
    rec.gate = asyncio.Event()  # never set: the request hangs until the server stops
    srv = LocalServer("tcp:127.0.0.1:0", rec)
    await srv.start()
    client = LocalClient(srv.address)
    task = asyncio.create_task(client.schedule("h", {}))
    while not rec.calls:
        await asyncio.wait([task], timeout=0.001)
    await srv.stop()
    with pytest.raises(SchedulerUnavailable):
        await task
    await client.close()


async def test_request_timeout(server: LocalServer, rec: Recorder) -> None:
    rec.gate = asyncio.Event()
    async with LocalClient(server.address, timeout=0.05) as client:
        with pytest.raises(SchedulerUnavailable):
            await client.schedule("h", {})
    sync = SyncLocalClient(server.address, timeout=0.05)
    with pytest.raises(SchedulerUnavailable):
        await asyncio.to_thread(sync.schedule, "h", {})
    rec.gate.set()


@pytest.mark.parametrize("host", ["0.0.0.0", "192.168.1.5", "example.com", "::"])
def test_non_loopback_rejected(host: str) -> None:
    endpoint = f"tcp:{host}:7947"
    with pytest.raises(ConfigurationError):
        parse_endpoint(endpoint)
    with pytest.raises(ConfigurationError):
        LocalClient(endpoint)
    with pytest.raises(ConfigurationError):
        SyncLocalClient(endpoint)


async def test_server_rejects_non_loopback(rec: Recorder) -> None:
    with pytest.raises(ConfigurationError):
        await LocalServer("tcp:0.0.0.0:0", rec).start()


@pytest.mark.parametrize("bad", ["", "http:x", "tcp:127.0.0.1", "tcp:127.0.0.1:x", "unix:"])
def test_malformed_endpoints(bad: str) -> None:
    with pytest.raises(ConfigurationError):
        parse_endpoint(bad)


async def test_payload_validated_client_side(server: LocalServer, rec: Recorder) -> None:
    async with LocalClient(server.address) as client:
        with pytest.raises(PayloadNotSerializable):
            await client.schedule("h", {"x": object()})
        with pytest.raises(PayloadNotSerializable):
            await client.schedule("h", {"x": float("nan")})
        with pytest.raises(PayloadNotSerializable):
            await client.schedule("h", [1])  # type: ignore[arg-type]
        with pytest.raises(ConfigurationError):
            await client.schedule("h", {}, at=datetime(2030, 1, 1))
    with pytest.raises(PayloadNotSerializable):
        SyncLocalClient(server.address).schedule("h", {"x": {1, 2}})
    assert rec.calls == []


def test_default_endpoint() -> None:
    endpoint = default_endpoint("prod")
    if sys.platform == "win32":
        assert endpoint == "tcp:127.0.0.1:7947"
    else:
        assert endpoint == "unix:/tmp/deferd-prod.sock"
    parse_endpoint(endpoint)
    with pytest.raises(ConfigurationError):
        default_endpoint("../etc")


@pytest.mark.skipif(sys.platform == "win32", reason="Unix sockets")
async def test_unix_socket(tmp_path: Path, rec: Recorder) -> None:
    import os
    import stat

    path = tmp_path / "d.sock"
    path.write_bytes(b"")  # not a socket: refused
    with pytest.raises(ConfigurationError):
        await LocalServer(f"unix:{path}", rec).start()
    path.unlink()

    stale = LocalServer(f"unix:{path}", rec)
    await stale.start()
    # simulate a crash: the socket file stays behind
    assert stale.server is not None
    stale.server.close()

    srv = LocalServer(f"unix:{path}", rec)
    await srv.start()
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert srv.address == f"unix:{path}"
    try:
        async with LocalClient(srv.address) as client:
            await client.schedule("h", {})
        await asyncio.to_thread(SyncLocalClient(srv.address).schedule, "h", {})
    finally:
        await srv.stop()
    assert not path.exists()
