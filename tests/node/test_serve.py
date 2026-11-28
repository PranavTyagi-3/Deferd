"""Embedded and dedicated modes on a real clock and loopback sockets: the admin endpoints, the
local client server, signals, and configuration errors at startup."""

import asyncio
import json
import random
import signal
import socket
import sys
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from deferd import ConfigurationError, JobContext, Scheduler, SchedulerShuttingDown
from deferd.clock import Clock
from deferd.config import Settings
from deferd.engine.handlers import Handlers
from deferd.local import LocalClient, SyncLocalClient
from deferd.node import Node, on_shutdown_signal

pytestmark = pytest.mark.timeout(30)

type Payload = dict[str, Any]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def http_get(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            return int(response.status), response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


async def wait_for(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    clock = Clock()

    async def poll() -> None:
        while not condition():
            await clock.sleep_until(clock.now() + timedelta(milliseconds=20))

    await asyncio.wait_for(poll(), timeout)


async def test_admin_endpoints_over_http(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEFERD_SECRET", raising=False)
    port = free_port()
    sched = Scheduler(
        app_name="adm", default_durability="memory", admin_host="127.0.0.1", admin_port=port
    )

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None: ...

    base = f"http://127.0.0.1:{port}"
    async with sched.run():
        job_id = await sched.schedule("h", {}, delay=timedelta(hours=1))
        assert await asyncio.to_thread(http_get, base + "/healthz") == (200, "ok\n")
        assert await asyncio.to_thread(http_get, base + "/readyz") == (200, "ready\n")
        status, body = await asyncio.to_thread(http_get, base + "/debug/members")
        assert status == 200 and json.loads(body)["me"]["member_id"] == "adm-local"
        status, body = await asyncio.to_thread(http_get, base + "/debug/jobs")
        assert status == 200 and json.loads(body)["by_state"] == {"pending": 1}
        status, body = await asyncio.to_thread(http_get, f"{base}/debug/jobs/{job_id}")
        assert status == 200 and json.loads(body)["job"]["id"] == str(job_id)
        status, _ = await asyncio.to_thread(http_get, f"{base}/debug/jobs/{job_id}0")
        assert status == 404
        status, _ = await asyncio.to_thread(http_get, base + "/metrics")
        assert status == 200
        node = sched.node
        assert node is not None
        node.stopping = True  # readiness is the first thing to go on shutdown
        assert (await asyncio.to_thread(http_get, base + "/readyz"))[0] == 503
        node.stopping = False


async def test_dedicated_mode_serves_local_clients(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEFERD_SECRET", raising=False)
    endpoint = f"tcp:127.0.0.1:{free_port()}"
    sched = Scheduler(app_name="ded", default_durability="memory", admin_port=0, socket=endpoint)
    seen: list[Payload] = []

    @sched.handler()
    async def h(payload: Payload, ctx: JobContext) -> None:
        seen.append(payload)

    stop = asyncio.Event()
    serving = asyncio.create_task(sched.serve(stop, signals=False))
    await wait_for(lambda: sched.node is not None and sched.node.ready()[0])

    client = sched.client()
    assert isinstance(client, LocalClient)
    async with client:
        await client.schedule("h", {"via": "async"})
    sync_client = sched.client(sync=True)
    assert isinstance(sync_client, SyncLocalClient)
    with sync_client:
        await asyncio.to_thread(sync_client.schedule, "h", {"via": "sync"})
    await wait_for(lambda: len(seen) == 2)
    assert sorted(p["via"] for p in seen) == ["async", "sync"]

    node = sched.node
    assert node is not None
    node.engine.stop_accepting()  # as during shutdown: clients get a clear error
    async with LocalClient(endpoint) as late:
        with pytest.raises(SchedulerShuttingDown):
            await late.schedule("h", {})

    stop.set()
    await asyncio.wait_for(serving, 10)
    assert node.stopped


async def test_kubernetes_discovery_outside_a_cluster_fails_at_startup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for var in ("DEFERD_POD_NAME", "DEFERD_POD_NAMESPACE", "DEFERD_POD_IP", "DEFERD_NODE_NAME"):
        monkeypatch.delenv(var, raising=False)
    settings = Settings(app_name="k", discovery="kubernetes", secret=b"s", admin_port=0)
    with pytest.raises(ConfigurationError, match="not running in Kubernetes"):
        await Node.build(settings, Handlers(), clock=Clock(), rng=random.Random())


async def test_signal_starts_a_graceful_shutdown() -> None:
    fired = asyncio.Event()
    previous = signal.getsignal(signal.SIGINT)
    uninstall = on_shutdown_signal(fired.set)
    try:
        if sys.platform == "win32":
            assert signal.getsignal(signal.SIGINT) not in (
                signal.default_int_handler,
                signal.SIG_DFL,
            )
        signal.raise_signal(signal.SIGINT)
        await asyncio.wait_for(fired.wait(), 5)
        signal.raise_signal(signal.SIGINT)  # a second signal is only logged
    finally:
        uninstall()
    if sys.platform == "win32":
        assert signal.getsignal(signal.SIGINT) == previous  # restored


async def test_scheduler_reads_env_and_code_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEFERD_DEFAULT_DURABILITY", "memory")
    monkeypatch.setenv("DEFERD_MAX_CONCURRENCY", "7")
    sched = Scheduler(app_name="env", max_concurrency=3)
    assert sched.settings.default_durability.replicas == 0
    assert sched.settings.max_concurrency == 3
