"""Benchmark 1: schedule() throughput and latency per durability policy.

MEMORY: one embedded node, real clock, no peers. REPLICATED: a real 3-process localhost cluster,
jobs scheduled through three ``LocalClient`` connections (one per member). Jobs are due in an hour,
so nothing runs during the measurement: this measures the schedule path only (validate, hold,
timer, and for REPLICATED the round trip to the backup).
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from benchmarks._common import IDS, LocalCluster, Result, percentile
from deferd import JobContext, Scheduler
from deferd.local import LocalClient

DELAY = timedelta(hours=1)


async def drive(
    schedule: Callable[[int], Awaitable[object]], total: int, concurrency: int
) -> tuple[float, list[float], int]:
    """Make ``total`` calls, ``concurrency`` at a time: (elapsed, latencies, errors)."""
    latencies: list[float] = []
    errors = 0
    counter = 0

    async def worker() -> None:
        nonlocal counter, errors
        while True:
            i = counter
            if i >= total:
                return
            counter += 1
            t0 = time.perf_counter()
            try:
                await schedule(i)
            except Exception:
                errors += 1
                continue
            latencies.append(time.perf_counter() - t0)

    start = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(concurrency)))
    return time.perf_counter() - start, latencies, errors


def summarize(
    case: str, concurrency: int, total: int, elapsed: float, lat: list[float], errors: int
) -> Result:
    ms = [x * 1000 for x in lat]
    return Result(
        "schedule_throughput",
        case,
        {
            "jobs": total,
            "concurrency": concurrency,
            "errors": errors,
            "jobs_per_s": round(len(lat) / elapsed),
            "p50_ms": round(percentile(ms, 50), 3),
            "p99_ms": round(percentile(ms, 99), 3),
            "max_ms": round(max(ms, default=float("nan")), 3),
        },
    )


async def memory_case(total: int, concurrency: int) -> Result:
    scheduler = Scheduler(
        app_name="bench-throughput",
        default_durability="memory",
        max_pending_jobs=total * 2 + 1000,
        max_pending_bytes=1 << 34,
    )

    @scheduler.handler()
    async def noop(payload: dict[str, Any], ctx: JobContext) -> None:
        return None

    async def one(i: int) -> object:
        return await scheduler.schedule("noop", {"i": i}, delay=DELAY)

    async with scheduler.run():
        await drive(one, min(500, total), concurrency)  # warm-up
        elapsed, lat, errors = await drive(one, total, concurrency)
    return summarize("MEMORY (1 node, embedded)", concurrency, total, elapsed, lat, errors)


async def replicated_case(cluster: LocalCluster, total: int, concurrency: int) -> Result:
    clients = [LocalClient(cluster.members[m].endpoint, timeout=30) for m in IDS]

    async def one(i: int) -> object:
        return await clients[i % len(clients)].schedule("noop", {"i": i}, delay=DELAY)

    try:
        await drive(one, min(300, total), concurrency)  # warm-up (connects, caches)
        elapsed, lat, errors = await drive(one, total, concurrency)
    finally:
        for c in clients:
            await c.close()
    return summarize("REPLICATED (3 processes)", concurrency, total, elapsed, lat, errors)


def run(quick: bool) -> list[Result]:
    total = 3000 if quick else 20000
    concurrency = 64
    results = [asyncio.run(memory_case(total, concurrency))]
    # Spread over all three members, so each owns a third and backs up a third of the jobs.
    timings = {"DEFERD_REQUEST_TIMEOUT": "10", "DEFERD_MAX_PENDING_JOBS": str(total * 2)}
    with LocalCluster(timings) as cluster:
        cluster.wait_ready()
        results.append(asyncio.run(replicated_case(cluster, total, concurrency)))
    return results
