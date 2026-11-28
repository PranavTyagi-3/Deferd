import asyncio
import json
import threading
import time
import urllib.error
import urllib.request
from collections.abc import AsyncIterator

import pytest

from deferd.admin import AdminServer


async def fetch(port: int, raw: bytes) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(raw)
    await writer.drain()
    data = await reader.read()  # server closes after the response
    writer.close()
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode().split("\r\n")
    headers = dict(line.split(": ", 1) for line in lines[1:])
    return int(lines[0].split(" ")[1]), headers, body


async def get(port: int, path: str) -> tuple[int, dict[str, str], bytes]:
    return await fetch(port, f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())


class State:
    healthy = True
    ready: tuple[bool, str] = (True, "ready")
    fail = False

    def guard[T](self, v: T) -> T:
        if self.fail:
            raise RuntimeError("boom")
        return v


@pytest.fixture
async def srv() -> AsyncIterator[tuple[AdminServer, State]]:
    st = State()

    def jobs(job_id: str | None) -> object:
        st.guard(None)
        if job_id is None:
            return {"pending": 2}
        return {"id": job_id} if job_id == "j1" else None

    s = AdminServer(
        "127.0.0.1",
        0,
        health=lambda: st.healthy,
        ready=lambda: st.guard(st.ready),
        metrics=lambda: st.guard(b"deferd_x 1\n"),
        members=lambda: st.guard({"self": "m1"}),
        jobs=jobs,
    )
    await s.start()
    assert s.port != 0
    try:
        yield s, st
    finally:
        await s.stop()


async def test_healthz(srv: tuple[AdminServer, State]) -> None:
    s, st = srv
    status, _, body = await get(s.port, "/healthz")
    assert (status, body.strip()) == (200, b"ok")
    st.healthy = False
    status, _, _ = await get(s.port, "/healthz")
    assert status == 503


async def test_readyz_reasons(srv: tuple[AdminServer, State]) -> None:
    s, st = srv
    status, _, body = await get(s.port, "/readyz")
    assert (status, body.strip()) == (200, b"ready")
    st.ready = (False, "recovering")
    status, _, body = await get(s.port, "/readyz")
    assert (status, body.strip()) == (503, b"recovering")
    st.ready = (True, "degraded: store unreachable")
    status, _, body = await get(s.port, "/readyz")
    assert (status, body.strip()) == (200, b"degraded: store unreachable")


async def test_metrics(srv: tuple[AdminServer, State]) -> None:
    s, _ = srv
    status, headers, body = await get(s.port, "/metrics")
    assert status == 200
    assert headers["Content-Type"].startswith("text/plain; version=0.0.4")
    assert body == b"deferd_x 1\n"


async def test_debug_routes(srv: tuple[AdminServer, State]) -> None:
    s, _ = srv
    status, headers, body = await get(s.port, "/debug/members")
    assert status == 200 and headers["Content-Type"] == "application/json"
    assert json.loads(body) == {"self": "m1"}
    _, _, body = await get(s.port, "/debug/jobs")
    assert json.loads(body) == {"pending": 2}
    _, _, body = await get(s.port, "/debug/jobs/j1")
    assert json.loads(body) == {"id": "j1"}
    status, _, _ = await get(s.port, "/debug/jobs/nope")
    assert status == 404


async def test_404_405(srv: tuple[AdminServer, State]) -> None:
    s, _ = srv
    status, _, _ = await get(s.port, "/nope")
    assert status == 404
    status, _, _ = await fetch(s.port, b"POST /healthz HTTP/1.1\r\n\r\n")
    assert status == 405


async def test_provider_error_500_and_survives(srv: tuple[AdminServer, State]) -> None:
    s, st = srv
    st.fail = True
    for path in ("/readyz", "/metrics", "/debug/members", "/debug/jobs/j1"):
        status, _, _ = await get(s.port, path)
        assert status == 500
    st.fail = False
    status, _, _ = await get(s.port, "/healthz")
    assert status == 200


async def test_liveness_answers_while_the_scheduler_loop_is_blocked() -> None:
    """Found under load on kind: CPU-heavy handlers starved the loop, the liveness probe it
    served timed out, kubelet restarted the container, and every in-flight job ran again.
    Liveness is answered on the admin thread; readiness reports the loop as busy."""
    s = AdminServer(
        "127.0.0.1",
        0,
        health=lambda: True,
        ready=lambda: (True, "ready"),
        metrics=lambda: b"",
        members=lambda: {},
        jobs=lambda _: None,
        timeout=0.3,
    )
    await s.start()
    results: dict[str, int] = {}

    def probe() -> None:
        for path in ("/healthz", "/readyz"):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{s.port}{path}", timeout=5) as r:
                    results[path] = r.status
            except urllib.error.HTTPError as e:
                results[path] = e.code

    try:
        prober = threading.Thread(target=probe)
        prober.start()
        time.sleep(1.5)  # noqa: ASYNC251 - the scheduler's loop is stuck in a blocking handler
        prober.join()
        assert results == {"/healthz": 200, "/readyz": 503}
    finally:
        await s.stop()
