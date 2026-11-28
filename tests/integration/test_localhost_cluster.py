"""Three real processes on localhost form a cluster over TCP.

Each member is ``python -m deferd run tests.integration.app:scheduler`` with static discovery on
127.0.0.1, a shared secret, an admin port, a loopback-TCP local client endpoint (works on
Windows), and short timings. A REPLICATED job is scheduled on member a, then a is killed (or,
on POSIX, terminated gracefully) before the job is due; the job must run exactly once, on b or c.
"""

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from deferd.clock import Clock
from deferd.local import LocalClient

pytestmark = [pytest.mark.integration, pytest.mark.timeout(60)]

ROOT = Path(__file__).resolve().parents[2]
IDS = ("a", "b", "c")
CLOCK = Clock()


def free_ports(count: int) -> list[int]:
    sockets: list[socket.socket] = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            sockets.append(s)
        return [int(s.getsockname()[1]) for s in sockets]
    finally:
        for s in sockets:
            s.close()


@dataclass
class Member:
    member_id: str
    admin_port: int
    socket: str
    process: "subprocess.Popen[bytes]"
    log: Path

    def get(self, path: str) -> tuple[int, Any]:
        url = f"http://127.0.0.1:{self.admin_port}{path}"
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                body = response.read()
                status = int(response.status)
        except urllib.error.HTTPError as e:
            return e.code, None
        except (urllib.error.URLError, OSError):
            return 0, None
        try:
            return status, json.loads(body)
        except ValueError:
            return status, body.decode()


class LocalCluster:
    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.out = tmp / "runs"
        self.out.mkdir()
        ports = free_ports(9)
        self.cluster_ports = dict(zip(IDS, ports[0:3], strict=True))
        self.admin_ports = dict(zip(IDS, ports[3:6], strict=True))
        self.socket_ports = dict(zip(IDS, ports[6:9], strict=True))
        self.members: dict[str, Member] = {}

    def start(self) -> None:
        peers = ",".join(f"{m}=127.0.0.1:{self.cluster_ports[m]}" for m in IDS)
        for mid in IDS:
            env = {
                **os.environ,
                "PYTHONUNBUFFERED": "1",
                "DEFERD_IT_OUT": str(self.out),
                "DEFERD_DISCOVERY": "static",
                "DEFERD_SELF_ID": mid,
                "DEFERD_PEERS": peers,
                "DEFERD_SECRET": "integration-secret",
                "DEFERD_ADMIN_HOST": "127.0.0.1",
                "DEFERD_ADMIN_PORT": str(self.admin_ports[mid]),
                "DEFERD_SOCKET": f"tcp:127.0.0.1:{self.socket_ports[mid]}",
                "DEFERD_HEARTBEAT_INTERVAL": "0.2",
                "DEFERD_SUSPECT_AFTER": "0.6",
                "DEFERD_DEAD_AFTER": "2",
                "DEFERD_TAKEOVER_DELAY": "1",
                "DEFERD_MIN_GRACE": "0.5",
                "DEFERD_QUERY_RETRY": "0.5",
                "DEFERD_REQUEST_TIMEOUT": "1",
                "DEFERD_JOIN_TIMEOUT": "2",
                "DEFERD_SHUTDOWN_GRACE": "5",
                "DEFERD_LOG_LEVEL": "INFO",
            }
            log = self.tmp / f"{mid}.log"
            with log.open("wb") as stderr:
                process = subprocess.Popen(
                    [sys.executable, "-m", "deferd", "run", "tests.integration.app:scheduler"],
                    cwd=ROOT,
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=stderr,
                    # Windows: its own process group, so CTRL_BREAK_EVENT reaches only it.
                    creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
                )
            socket_endpoint = f"tcp:127.0.0.1:{self.socket_ports[mid]}"
            self.members[mid] = Member(mid, self.admin_ports[mid], socket_endpoint, process, log)

    def stop(self) -> None:
        for member in self.members.values():
            if member.process.poll() is None:
                member.process.kill()
        for member in self.members.values():
            try:
                member.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass

    def logs(self) -> str:
        return "\n".join(
            f"--- {m.member_id} (exit {m.process.poll()}) ---\n"
            + m.log.read_text(encoding="utf-8", errors="replace")[-4000:]
            for m in self.members.values()
        )

    def runs(self) -> dict[str, list[str]]:
        return {p.stem: p.read_text(encoding="utf-8").split() for p in self.out.glob("*.runs")}


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[LocalCluster]:
    c = LocalCluster(tmp_path)
    try:
        c.start()
        yield c
    finally:
        c.stop()


async def eventually(
    cluster: LocalCluster, condition: Callable[[], bool], timeout: float, what: str
) -> None:
    async def poll() -> None:
        while not await asyncio.to_thread(condition):
            await CLOCK.sleep_until(CLOCK.now() + timedelta(milliseconds=100))

    try:
        await asyncio.wait_for(poll(), timeout)
    except TimeoutError:
        pytest.fail(f"timed out waiting for {what}\n{cluster.logs()}")


async def ready_cluster(cluster: LocalCluster) -> None:
    for member in cluster.members.values():

        def ready(m: Member = member) -> bool:
            return m.get("/readyz")[0] == 200

        await eventually(cluster, ready, 20, f"{member.member_id} to be ready")

    def all_alive() -> bool:
        for member in cluster.members.values():
            status, body = member.get("/debug/members")
            if status != 200:
                return False
            states = {p["member_id"]: p["state"] for p in body["members"]}
            if states != dict.fromkeys(IDS, "alive"):
                return False
        return True

    await eventually(cluster, all_alive, 10, "every member alive in every view")


async def schedule_on_a(cluster: LocalCluster, delay: float) -> str:
    async with LocalClient(cluster.members["a"].socket, timeout=5) as client:
        job_id = await client.schedule("record", {}, delay=timedelta(seconds=delay))
    status, doc = cluster.members["a"].get(f"/debug/jobs/{job_id}")
    assert status == 200, doc
    assert doc["owner"] == "a" and len(doc["backups"]) == 1, doc
    assert doc["backups"][0] in ("b", "c")
    return str(job_id)


async def assert_runs_once_elsewhere(cluster: LocalCluster, job_id: str) -> None:
    await eventually(cluster, lambda: job_id in cluster.runs(), 20, "the job to run")
    # Give a duplicate the chance to show up.
    await CLOCK.sleep_until(CLOCK.now() + timedelta(seconds=2))
    runs = cluster.runs()
    assert list(runs) == [job_id], cluster.logs()
    assert len(runs[job_id]) == 1, (runs, cluster.logs())
    assert runs[job_id][0] in ("b", "c"), (runs, cluster.logs())


async def test_killed_owner_job_runs_once_on_another_member(cluster: LocalCluster) -> None:
    await ready_cluster(cluster)
    job_id = await schedule_on_a(cluster, delay=2)
    a = cluster.members["a"].process
    a.kill()  # before the job is due: a hard crash
    await asyncio.to_thread(a.wait, 10)
    await assert_runs_once_elsewhere(cluster, job_id)


def graceful_stop(process: "subprocess.Popen[bytes]") -> None:
    """SIGTERM on POSIX. On Windows ``terminate()`` is TerminateProcess (a hard kill), so the
    graceful path is reached with Ctrl+Break, which deferd handles like SIGTERM."""
    if sys.platform == "win32":
        process.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        process.send_signal(signal.SIGTERM)


async def test_gracefully_stopped_owner_hands_its_job_off(cluster: LocalCluster) -> None:
    await ready_cluster(cluster)
    job_id = await schedule_on_a(cluster, delay=3)
    a = cluster.members["a"].process
    graceful_stop(a)
    exit_code = await asyncio.to_thread(a.wait, 15)
    log = cluster.members["a"].log.read_text(encoding="utf-8")
    assert exit_code == 0, cluster.logs()
    assert "hand-off: HandoffReport(handed_off=1" in log, cluster.logs()
    await assert_runs_once_elsewhere(cluster, job_id)
