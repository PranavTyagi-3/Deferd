"""Shared helpers: statistics, the result type, and a real 3-process localhost cluster."""

import contextlib
import json
import math
import os
import socket
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from deferd.clock import Clock

ROOT = Path(__file__).resolve().parents[1]
CLOCK = Clock()
IDS = ("a", "b", "c")


@dataclass
class Result:
    benchmark: str
    case: str
    metrics: dict[str, float | int | str] = field(default_factory=dict[str, float | int | str])


def percentile(values: Sequence[float], q: float) -> float:
    """Nearest-rank percentile, ``q`` in [0, 100]. NaN for no data."""
    if not values:
        return float("nan")
    ordered = sorted(values)
    rank = math.ceil(round(q * len(ordered) / 100, 9))
    return ordered[min(max(rank, 1), len(ordered)) - 1]


def sleep(seconds: float) -> None:
    threading.Event().wait(seconds)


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
    endpoint: str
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
    """Three ``python -m deferd run benchmarks.app:scheduler`` processes on 127.0.0.1.

    Use as a context manager: leaving it kills every subprocess and removes the temp dir.
    """

    def __init__(self, timings: dict[str, str] | None = None) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="deferd-bench-")
        self.tmp = Path(self._tmpdir.name)
        self.out = self.tmp / "runs"
        self.out.mkdir()
        ports = free_ports(9)
        self.cluster_ports = dict(zip(IDS, ports[0:3], strict=True))
        self.admin_ports = dict(zip(IDS, ports[3:6], strict=True))
        self.socket_ports = dict(zip(IDS, ports[6:9], strict=True))
        self.members: dict[str, Member] = {}
        self.timings = timings or {}

    def __enter__(self) -> "LocalCluster":
        try:
            self._start()
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()
        with contextlib.suppress(OSError):
            self._tmpdir.cleanup()

    def _start(self) -> None:
        peers = ",".join(f"{m}=127.0.0.1:{self.cluster_ports[m]}" for m in IDS)
        for mid in IDS:
            env = {
                **os.environ,
                "PYTHONUNBUFFERED": "1",
                "BENCH_OUT": str(self.out),
                "DEFERD_DISCOVERY": "static",
                "DEFERD_SELF_ID": mid,
                "DEFERD_PEERS": peers,
                "DEFERD_SECRET": "benchmark-secret",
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
                "DEFERD_LOG_LEVEL": "WARNING",
                **self.timings,
            }
            log = self.tmp / f"{mid}.log"
            with log.open("wb") as stderr:
                process = subprocess.Popen(
                    [sys.executable, "-m", "deferd", "run", "benchmarks.app:scheduler"],
                    cwd=ROOT,
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=stderr,
                    creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
                )
            endpoint = f"tcp:127.0.0.1:{self.socket_ports[mid]}"
            self.members[mid] = Member(mid, self.admin_ports[mid], endpoint, process, log)

    def stop(self) -> None:
        for member in self.members.values():
            if member.process.poll() is None:
                member.process.kill()
        for member in self.members.values():
            with contextlib.suppress(subprocess.TimeoutExpired):
                member.process.wait(timeout=10)

    def logs(self) -> str:
        return "\n".join(
            f"--- {m.member_id} (exit {m.process.poll()}) ---\n"
            + m.log.read_text(encoding="utf-8", errors="replace")[-2000:]
            for m in self.members.values()
        )

    def wait_ready(self, timeout: float = 30.0) -> None:
        """Block until every member is ready and sees all three members alive."""
        deadline = CLOCK.monotonic() + timeout
        while True:
            if self._all_ready():
                return
            if CLOCK.monotonic() > deadline:
                raise RuntimeError(f"cluster not ready after {timeout}s\n{self.logs()}")
            sleep(0.1)

    def _all_ready(self) -> bool:
        for member in self.members.values():
            if member.get("/readyz")[0] != 200:
                return False
            status, body = member.get("/debug/members")
            if status != 200:
                return False
            states = {p["member_id"]: p["state"] for p in body["members"]}
            if states != dict.fromkeys(IDS, "alive"):
                return False
        return True

    def runs(self) -> dict[str, list[tuple[str, str]]]:
        """job id -> [(member id, ISO run time)] for every run recorded so far."""
        result: dict[str, list[tuple[str, str]]] = {}
        for p in self.out.glob("*.runs"):
            lines = [ln.split() for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
            result[p.stem] = [(ln[0], ln[1]) for ln in lines if len(ln) == 2]
        return result
