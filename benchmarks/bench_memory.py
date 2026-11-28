"""Benchmark 2: memory per pending job, measured with ``tracemalloc``.

Single node: an embedded MEMORY node (real clock) holds N jobs due in a day. Bytes per job is the
growth in traced memory (after ``gc.collect()``) divided by N: the job object, payload, timer entry,
bookkeeping dicts, everything allocated by the schedule path and still alive.

Replicated: two members (`Node.build`) on a FakeClock + SimNetwork. N REPLICATED jobs scheduled
on member ``a`` leave one copy on ``a`` and one on ``b``. Both members live in this process, so the
total growth is owner + backup. The same two-member cluster holding N MEMORY jobs gives the
owner-only cost; the difference is what the backup copy (and the owner's replication index) costs.
tracemalloc only sees Python allocations, not the allocator's fragmentation or the interpreter's
baseline, so process RSS will be larger.
"""

import asyncio
import gc
import logging
import random
import tracemalloc
from datetime import timedelta
from typing import Any
from uuid import UUID

from benchmarks._common import Result
from deferd import JobContext, Scheduler
from deferd.cluster.discovery.static import StaticDiscovery
from deferd.config import Settings
from deferd.engine.handlers import Handler, Handlers
from deferd.jobs import Backoff, Durability
from deferd.metrics import Metrics
from deferd.node import Node
from deferd.testing import FakeClock
from deferd.testing.sim import SimNetwork

DELAY = timedelta(days=1)
BATCH = 1000


def payload_for(i: int, extra: int) -> dict[str, Any]:
    return {"i": i, "pad": "x" * extra} if extra else {"i": i}


def traced() -> int:
    gc.collect()
    return tracemalloc.get_traced_memory()[0]


async def single_node(n: int, extra: int) -> float:
    scheduler = Scheduler(
        app_name="bench-memory",
        default_durability="memory",
        watchdog=False,
        max_pending_jobs=n + 1000,
        max_pending_bytes=1 << 40,
    )

    @scheduler.handler()
    async def noop(payload: dict[str, Any], ctx: JobContext) -> None:
        return None

    async with scheduler.run():
        for i in range(50):  # warm up caches and lazily created objects
            await scheduler.schedule("noop", payload_for(i, extra), delay=DELAY)
        before = traced()
        for lo in range(0, n, BATCH):
            await asyncio.gather(
                *(
                    scheduler.schedule("noop", payload_for(i, extra), delay=DELAY)
                    for i in range(lo, min(lo + BATCH, n))
                )
            )
        after = traced()
    return (after - before) / n


def handlers() -> Handlers:
    async def noop(payload: dict[str, Any], ctx: JobContext) -> None:
        return None

    reg = Handlers()
    reg.add(
        Handler(
            name="noop",
            func=noop,
            timeout=timedelta(seconds=10),
            max_attempts=3,
            retry=Backoff(),
            expires_after=None,
            durability=Durability.REPLICATED,
        )
    )
    return reg


class Pair:
    """Two members on one FakeClock and a SimNetwork."""

    def __init__(self) -> None:
        self.clock = FakeClock()
        self.rng = random.Random(1)
        self.network = SimNetwork(self.clock, random.Random(2))
        ids = ["a", "b"]
        self.peers = {m: f"{m}:7946" for m in ids}
        self.nodes: dict[str, Node] = {}

    async def start(self) -> None:
        for mid in self.peers:
            incarnation = UUID(int=self.rng.getrandbits(128), version=4)
            settings = Settings(
                app_name="bench",
                discovery=StaticDiscovery(mid, self.peers, {m: f"host-{m}" for m in self.peers}),
                watchdog=False,
                admin_port=0,
                max_pending_jobs=1_000_000,
                max_pending_bytes=1 << 40,
            )
            self.nodes[mid] = await Node.build(
                settings,
                handlers(),
                clock=self.clock,
                rng=random.Random(self.rng.getrandbits(32)),
                metrics=Metrics(),
                transport=self.network.endpoint(mid, incarnation, self.peers[mid]),
                member_id=mid,
                incarnation=incarnation,
            )
        await self.run(asyncio.gather(*(n.start() for n in self.nodes.values())))
        await self.clock.advance(timedelta(seconds=3))  # heartbeats: both alive in both views

    async def run(self, awaitable: Any) -> Any:
        task = asyncio.ensure_future(awaitable)
        await self.clock.settle()
        while not task.done():
            await self.clock.advance(timedelta(milliseconds=10))
        return task.result()

    async def schedule(self, n: int, extra: int, durability: str) -> None:
        a = self.nodes["a"]
        for lo in range(0, n, BATCH):
            await self.run(
                asyncio.gather(
                    *(
                        a.engine.schedule(
                            "noop", payload_for(i, extra), delay=DELAY, durability=durability
                        )
                        for i in range(lo, min(lo + BATCH, n))
                    )
                )
            )
            self.network.log.clear()  # the simulator records every packet; don't count it

    async def close(self) -> None:
        for node in self.nodes.values():
            if not node.stopped:
                await self.run(node.stop(timedelta()))
        await self.network.close()


def run(quick: bool) -> list[Result]:
    # The simulated cluster is slow (about 2 ms per replicated job under tracemalloc).
    n, n_sim = (10000, 3000) if quick else (50000, 20000)
    logging.disable(logging.CRITICAL)  # "could not be handed off" at teardown is expected
    try:
        return asyncio.run(_run(n, n_sim))
    finally:
        logging.disable(logging.NOTSET)


async def _run(n: int, n_sim: int) -> list[Result]:
    results: list[Result] = []
    tracemalloc.start()
    try:
        for extra in (0, 256):
            per_job = await single_node(n, extra)
            results.append(
                Result(
                    "memory_per_job",
                    f"MEMORY single node, payload +{extra}B",
                    {"jobs": n, "bytes_per_job": round(per_job)},
                )
            )
        for extra in (0, 256):
            totals: dict[str, float] = {}
            held = (0, 0)
            for durability in ("memory", "replicated"):
                pair = Pair()
                await pair.start()
                try:
                    await pair.schedule(50, extra, durability)  # warm up
                    before = traced()
                    await pair.schedule(n_sim, extra, durability)
                    await pair.clock.advance(timedelta(seconds=1))
                    after = traced()
                    totals[durability] = (after - before) / n_sim
                    if durability == "replicated":
                        held = (
                            pair.nodes["a"].engine.pending_count(),
                            sum(1 for _ in pair.nodes["b"].replication.backups.copies()),
                        )
                finally:
                    await pair.close()
            diff = totals["replicated"] - totals["memory"]
            results.append(
                Result(
                    "memory_per_job",
                    f"2-member sim cluster, payload +{extra}B",
                    {
                        "jobs": n_sim,
                        "owner_only_bytes_per_job": round(totals["memory"]),
                        "owner_plus_backup_bytes_per_job": round(totals["replicated"]),
                        "backup_copy_bytes_per_job": round(diff),
                        "owner_held": held[0] - 50,
                        "backup_held": held[1] - 50,
                    },
                )
            )
    finally:
        tracemalloc.stop()
    return results
