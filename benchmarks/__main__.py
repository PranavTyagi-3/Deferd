"""``python -m benchmarks [name ...] [--quick]``: run benchmarks, print results, write JSON."""

import argparse
import json
import platform
import sys
from collections.abc import Callable
from pathlib import Path

from benchmarks import bench_failover, bench_lateness, bench_memory, bench_throughput
from benchmarks._common import CLOCK, Result

BENCHMARKS: dict[str, Callable[[bool], list[Result]]] = {
    "throughput": bench_throughput.run,
    "memory": bench_memory.run,
    "lateness": bench_lateness.run,
    "failover": bench_failover.run,
}
RESULTS = Path(__file__).with_name("results.json")


def render(results: list[Result]) -> str:
    out: list[str] = []
    for bench in dict.fromkeys(r.benchmark for r in results):
        out.append(f"\n== {bench} ==")
        for r in (r for r in results if r.benchmark == bench):
            out.append(f"  {r.case}")
            out.append("    " + "  ".join(f"{k}={v}" for k, v in r.metrics.items()))
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks", description=__doc__)
    parser.add_argument("names", nargs="*", choices=list(BENCHMARKS), help="default: all")
    parser.add_argument("--quick", action="store_true", help="small sizes, about a minute in all")
    args = parser.parse_args(argv)
    names: list[str] = list(args.names) or list(BENCHMARKS)

    results: list[Result] = []
    for name in names:
        started = CLOCK.monotonic()
        print(f"running {name} ...", flush=True)
        results.extend(BENCHMARKS[name](args.quick))
        print(f"  done in {CLOCK.monotonic() - started:.1f}s", flush=True)
    print(render(results))

    document = {
        "quick": args.quick,
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "processor": platform.processor(),
        "results": [{"benchmark": r.benchmark, "case": r.case, **r.metrics} for r in results],
    }
    RESULTS.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    print(f"\nwrote {RESULTS}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
