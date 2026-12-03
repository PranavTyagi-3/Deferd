"""Load generator: runs as a pod in the cluster and schedules jobs through the app's Service,
the way production traffic arrives (Service -> web container -> local socket -> deferd).

Every acknowledged job id is sent to the sink with its due time, so the sink can tell which
acknowledged jobs never ran. Prints one line `LOADGEN {json}` with the results at the end.

    python -m e2eapp.loadgen --tag burst --count 20000 --rate 0 --concurrency 32 --batch 50 \
        --handler work --kind fast --at-offset 90
"""

import argparse
import asyncio
import json
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

import aiohttp

APP_URL = "http://deferd-e2e:8000"
SINK_URL = "http://deferd-e2e-sink:8080"


def _pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, int(p * len(values)))], 4)


async def main(args: argparse.Namespace) -> dict[str, Any]:
    rng_state = 0x9E3779B9

    def rand() -> float:  # tiny deterministic generator, no dependencies
        nonlocal rng_state
        rng_state = (rng_state * 1103515245 + 12345) & 0x7FFFFFFF
        return rng_state / 0x7FFFFFFF

    pad = "x" * (args.payload_kb * 1024)
    if args.at is not None:
        at_fixed: datetime | None = datetime.fromtimestamp(args.at, UTC)
    elif args.at_offset is not None:
        at_fixed = datetime.now(UTC) + timedelta(seconds=args.at_offset)
    else:
        at_fixed = None
    # aiohttp, not httpx: httpx manages about 100 requests/s with 32 in flight, so the
    # benchmarks would measure the load generator instead of deferd.
    timeout = aiohttp.ClientTimeout(total=60)
    app = aiohttp.ClientSession(
        APP_URL, timeout=timeout, connector=aiohttp.TCPConnector(limit=args.concurrency)
    )
    sink = aiohttp.ClientSession(SINK_URL, timeout=timeout)
    errors: Counter[str] = Counter()
    latencies: list[float] = []
    acked = 0
    sem = asyncio.Semaphore(args.concurrency)
    start = time.perf_counter()
    batches = (args.count + args.batch - 1) // args.batch

    async def one_batch(k: int) -> None:
        nonlocal acked
        size = min(args.batch, args.count - k * args.batch)
        if args.rate > 0:
            target = start + (k * args.batch) / args.rate
            wait = target - time.perf_counter()
            if wait > 0:
                await asyncio.sleep(wait)
        async with sem:
            # Due times are taken now, just before sending: a batch built early and sent later
            # would otherwise count its own wait as lateness.
            jobs: list[dict[str, Any]] = []
            dues: list[datetime] = []
            for i in range(size):
                if at_fixed is not None:
                    due = at_fixed
                    timing: dict[str, Any] = {"at": due.isoformat()}
                else:
                    delay = args.delay_min + (args.delay_max - args.delay_min) * rand()
                    due = datetime.now(UTC) + timedelta(seconds=delay)
                    timing = {"delay": delay}
                payload: dict[str, Any] = {
                    "kind": args.kind,
                    "seconds": args.seconds,
                    "n": k * args.batch + i,
                }
                if pad:
                    payload["pad"] = pad
                jobs.append(
                    {
                        "handler": args.handler,
                        "payload": payload,
                        "durability": None if args.durability == "handler" else args.durability,
                        **timing,
                    }
                )
                dues.append(due)
            t0 = time.perf_counter()
            try:
                async with app.post("/schedule", json={"jobs": jobs}) as response:
                    response.raise_for_status()
                    results = (await response.json())["results"]
            except (aiohttp.ClientError, TimeoutError, ValueError, KeyError) as e:
                errors[f"http:{type(e).__name__}"] += size
                return
            latencies.append(time.perf_counter() - t0)
        ok = []
        for result, due in zip(results, dues, strict=True):
            if "id" in result:
                ok.append({"id": result["id"], "due": due.timestamp()})
            else:
                errors[result["error"]] += 1
        acked += len(ok)
        if ok:
            for attempt in range(5):
                try:
                    async with sink.post("/acked", json={"tag": args.tag, "jobs": ok}) as r:
                        r.raise_for_status()
                    break
                except (aiohttp.ClientError, TimeoutError):
                    await asyncio.sleep(0.5 * (attempt + 1))

    await asyncio.gather(*(one_batch(k) for k in range(batches)))
    duration = time.perf_counter() - start
    await app.close()
    await sink.close()
    return {
        "tag": args.tag,
        "requested": args.count,
        "acked": acked,
        "errors": dict(errors),
        "duration_s": round(duration, 2),
        "jobs_per_s": round(acked / duration, 1) if duration else None,
        "request_latency_s": {
            "p50": _pct(latencies, 0.5),
            "p99": _pct(latencies, 0.99),
            "max": _pct(latencies, 1.0),
        },
        "batch": args.batch,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag", required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--rate", type=float, default=0.0, help="jobs/s; 0 = as fast as possible")
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--batch", type=int, default=20)
    parser.add_argument("--handler", default="work")
    parser.add_argument("--kind", default="fast")
    parser.add_argument("--seconds", type=float, default=0.0)
    parser.add_argument("--payload-kb", type=int, default=0)
    parser.add_argument("--delay-min", type=float, default=30.0)
    parser.add_argument("--delay-max", type=float, default=60.0)
    parser.add_argument("--at-offset", type=float, default=None, help="every job due at now + this")
    parser.add_argument("--at", type=float, default=None, help="every job due at this Unix time")
    parser.add_argument(
        "--durability", default="replicated", help="or 'handler' to use the handler's own policy"
    )
    print("LOADGEN " + json.dumps(asyncio.run(main(parser.parse_args()))), flush=True)
