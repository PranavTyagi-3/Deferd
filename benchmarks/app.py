"""The app the cluster benchmarks run with ``python -m deferd run benchmarks.app:scheduler``.

Everything else (peers, ports, secret, timings) comes from DEFERD_* variables. ``record`` appends
``<member id> <UTC run time>`` to ``$BENCH_OUT/<job id>.runs``; ``noop`` does nothing.
"""

import os
from pathlib import Path
from typing import Any

from deferd import JobContext, Scheduler
from deferd.clock import Clock

scheduler = Scheduler(app_name="bench")
_CLOCK = Clock()


@scheduler.handler()
async def noop(payload: dict[str, Any], ctx: JobContext) -> None:
    return None


@scheduler.handler()
async def record(payload: dict[str, Any], ctx: JobContext) -> None:
    out = Path(os.environ["BENCH_OUT"]) / f"{ctx.job_id}.runs"
    line = f"{os.environ.get('DEFERD_SELF_ID', '?')} {_CLOCK.now().isoformat()}\n"
    with out.open("a", encoding="utf-8") as f:
        f.write(line)
