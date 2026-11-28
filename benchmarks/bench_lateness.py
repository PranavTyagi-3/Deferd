"""Benchmark 3: lateness under load.

K jobs due at the same instant on one real-clock node (MEMORY, no peers) with ``max_concurrency``
C. The handler records its own start time. Lateness is handler start minus the due time.
``work_ms`` makes the handler await that long (a stand-in for I/O); 0 is a trivial handler.
"""

import asyncio
from datetime import timedelta
from typing import Any

from benchmarks._common import CLOCK, Result, percentile
from deferd import JobContext, Scheduler


async def burst_case(k: int, concurrency: int, work_ms: int) -> Result:
    scheduler = Scheduler(
        app_name="bench-lateness",
        default_durability="memory",
        max_concurrency=concurrency,
        max_pending_jobs=k + 1000,
        max_pending_bytes=1 << 34,
    )
    started: list[Any] = []
    finished: list[Any] = []
    done = asyncio.Event()
    work = timedelta(milliseconds=work_ms)

    @scheduler.handler()
    async def work_handler(payload: dict[str, Any], ctx: JobContext) -> None:
        started.append(CLOCK.now())
        if work_ms:
            await CLOCK.sleep_until(CLOCK.now() + work)
        finished.append(CLOCK.now())
        if len(finished) == k:
            done.set()

    async with scheduler.run():
        # Due far enough ahead that scheduling all K finishes first (K / ~15k per s, plus margin).
        due = CLOCK.now() + timedelta(seconds=2 + k / 5000)
        for lo in range(0, k, 500):
            await asyncio.gather(
                *(
                    scheduler.schedule("work_handler", {"i": i}, at=due)
                    for i in range(lo, min(lo + 500, k))
                )
            )
        if CLOCK.now() >= due:
            raise RuntimeError("scheduling the burst took longer than its lead time")
        await CLOCK.sleep_until(due)
        await asyncio.wait_for(done.wait(), timeout=120)
        total = (max(finished) - due).total_seconds()
    late = [(t - due).total_seconds() * 1000 for t in started]
    return Result(
        "lateness",
        f"K={k} C={concurrency} work={work_ms}ms",
        {
            "jobs": k,
            "max_concurrency": concurrency,
            "work_ms": work_ms,
            "p50_ms": round(percentile(late, 50), 1),
            "p99_ms": round(percentile(late, 99), 1),
            "max_ms": round(max(late), 1),
            "jobs_per_s": round(k / total) if total > 0 else 0,
        },
    )


def run(quick: bool) -> list[Result]:
    cases = (
        [(2000, 100, 0)]
        if quick
        else [(10000, 100, 0), (10000, 1000, 0), (10000, 100, 10), (10000, 1000, 10)]
    )
    return [asyncio.run(burst_case(*c)) for c in cases]
