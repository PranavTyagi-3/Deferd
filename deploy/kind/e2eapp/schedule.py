"""Schedule jobs through the local scheduler process (run in a pod with `kubectl exec`).

Prints `JOB <id>` after each `schedule()` has returned, so the caller counts only jobs the
scheduler acknowledged. Exits non-zero at the first failure; earlier lines are still valid.
"""

import argparse
import asyncio
import sys
from datetime import timedelta

from .jobs import scheduler


async def main(count: int, delay: float, batch: str, durability: str | None) -> int:
    async with scheduler.client() as client:
        for i in range(count):
            try:
                job_id = await client.schedule(
                    "record_run",
                    {"batch": batch, "i": i},
                    delay=timedelta(seconds=delay),
                    durability=durability,
                )
            except Exception as exc:
                print(f"ERR {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
                return 1
            print(f"JOB {job_id}", flush=True)
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--delay", type=float, default=10.0, help="seconds")
    parser.add_argument("--batch", default="batch")
    parser.add_argument("--durability", default=None, help="memory or replicated")
    args = parser.parse_args()
    sys.exit(asyncio.run(main(args.count, args.delay, args.batch, args.durability)))
