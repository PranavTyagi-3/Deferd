"""Benchmarks on the kind cluster, the numbers the README publishes.

Traffic takes the production path: a load-generator pod calls the app Service, the web
container schedules through the local socket into the `deferd run` process, and every handler
run is reported to the sink. Pods are limited to 1 CPU and 768 MiB; the store is Redis.

Skipped unless DEFERD_E2E_BENCH=1 (on top of DEFERD_E2E=1), so normal e2e runs stay shorter.
Results are printed and written to benchmarks/results-kind.json.

    DEFERD_E2E=1 DEFERD_E2E_BENCH=1 uv run pytest tests/k8s/test_benchmark.py -v -s
"""

import json
import os
import platform
import time
from collections.abc import Iterator
from typing import Any

import k8s_helpers as k
import pytest

pytestmark = [
    pytest.mark.usefixtures("healthy"),
    pytest.mark.skipif(
        os.environ.get("DEFERD_E2E_BENCH") != "1", reason="set DEFERD_E2E_BENCH=1 to benchmark"
    ),
]

RESULTS = k.REPO / "benchmarks" / "results-kind.json"
results: list[dict[str, Any]] = []


@pytest.fixture(autouse=True)
def clean_slate() -> Iterator[None]:
    k.sink_reset()
    yield


@pytest.fixture(scope="module", autouse=True)
def write_results() -> Iterator[None]:
    yield
    if not results:
        return
    doc = {"environment": environment(), "results": results}
    RESULTS.write_text(json.dumps(doc, indent=2) + "\n")
    print(f"\nwrote {RESULTS}")


def environment() -> dict[str, Any]:
    """What the numbers were measured on."""
    docker = k.run(
        ["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}"], timeout=30, check=False
    )
    cpus, memory = [*docker.stdout.split(), "?", "0"][:2]
    server = k.kubectl("version", "-o", "json", check=False).stdout
    try:
        kubernetes = json.loads(server)["serverVersion"]["gitVersion"]
    except (ValueError, KeyError):
        kubernetes = "?"
    return {
        "cluster": "kind: 1 control plane + 3 workers, as Docker containers on one machine",
        "kubernetes": kubernetes,
        "docker_cpus": cpus,
        "docker_memory_gib": round(int(memory) / 2**30, 1) if memory.isdigit() else "?",
        "host": platform.platform(),
        "pods": "3 replicas, one per worker; scheduler container limited to 1 CPU and 768 MiB",
        "path": "load-generator pod -> Service -> web container -> local socket -> deferd run",
        "store": "Redis 7 with appendfsync always",
    }


def record(name: str, case: str, **values: Any) -> None:
    entry = {"benchmark": name, "case": case, **values}
    results.append(entry)
    print(f"\n=== {name}: {case}\n{json.dumps(values)}")


def settle(tag: str, timeout: float = 900) -> dict[str, Any]:
    report = k.wait_report(tag, timeout=timeout)
    assert report.get("missing") == 0, report
    return report


# ------------------------------------------------------------------ schedule()


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("policy", ["memory", "replicated", "persisted", "durable"])
def test_schedule_throughput_and_latency(policy: str) -> None:
    """One job per call, 32 calls in flight; jobs run a few minutes later."""
    count = 6000
    gen = k.run_loadgen(
        f"lg-bench-{policy}",
        ["--tag", f"bench-{policy}", "--count", str(count), "--concurrency", "32",
         "--batch", "1", "--handler", "work", "--kind", "fast", "--durability", policy,
         "--delay-min", "150", "--delay-max", "180"],
        timeout=1200,
    )  # fmt: skip
    assert gen["acked"] == count, gen["errors"]
    latency = gen["request_latency_s"]
    record(
        "schedule",
        f"{policy}, one job per call",
        jobs=count,
        jobs_per_s=gen["jobs_per_s"],
        p50_ms=round(latency["p50"] * 1000, 1),
        p99_ms=round(latency["p99"] * 1000, 1),
    )
    settle(f"bench-{policy}")


@pytest.mark.timeout(1800)
def test_schedule_throughput_in_batches() -> None:
    """50 jobs per call, the way a consumer schedules a batch of messages."""
    count = 30000
    gen = k.run_loadgen(
        "lg-bench-batch",
        ["--tag", "bench-batch", "--count", str(count), "--concurrency", "16",
         "--batch", "50", "--handler", "work", "--kind", "fast",
         "--delay-min", "150", "--delay-max", "180"],
        timeout=1200,
    )  # fmt: skip
    assert gen["acked"] == count, gen["errors"]
    record(
        "schedule",
        "replicated, 50 jobs per call",
        jobs=count,
        jobs_per_s=gen["jobs_per_s"],
        p50_ms_per_call=round(gen["request_latency_s"]["p50"] * 1000, 1),
    )
    settle("bench-batch")


# ------------------------------------------------------------------ running


@pytest.mark.timeout(1800)
def test_lateness_of_a_burst_due_at_once() -> None:
    """20,000 replicated jobs all due at the same moment, spread over the three pods."""
    count = 20000
    due = time.time() + 120
    gen = k.run_loadgen(
        "lg-bench-burst",
        ["--tag", "bench-burst", "--count", str(count), "--concurrency", "16",
         "--batch", "50", "--handler", "work", "--kind", "fast", "--at", str(due)],
        timeout=1200,
    )  # fmt: skip
    assert gen["acked"] == count, gen["errors"]
    assert time.time() < due, "scheduling took longer than the lead time"
    report = settle("bench-burst")
    lateness = report["lateness_s"]
    record(
        "lateness",
        f"{count} replicated jobs due at the same moment",
        jobs=count,
        p50_s=lateness["p50"],
        p99_s=lateness["p99"],
        max_s=lateness["max"],
        duplicates=report.get("duplicated_jobs", 0),
    )


@pytest.mark.timeout(1800)
def test_memory_per_pending_job() -> None:
    """Container memory before and after 60,000 pending replicated jobs (owner + one backup)."""
    count = 60000
    before = sum(k.pod_memory_mib(p.name)[0] for p in k.usable_pods())
    due = time.time() + 420
    gen = k.run_loadgen(
        "lg-bench-memory",
        ["--tag", "bench-memory", "--count", str(count), "--concurrency", "16",
         "--batch", "100", "--handler", "work", "--kind", "fast", "--payload-kb", "1",
         "--at", str(due)],
        timeout=1200,
    )  # fmt: skip
    assert gen["acked"] == count, gen["errors"]
    k.pause(20)  # let backup pushes finish
    assert time.time() < due - 30, "scheduling took longer than the lead time"
    after = sum(k.pod_memory_mib(p.name)[0] for p in k.usable_pods())
    per_job = (after - before) * 2**20 / count
    record(
        "memory",
        "replicated, 1 KiB payload, owner copy + one backup copy",
        jobs=count,
        cluster_mib_before=round(before),
        cluster_mib_after=round(after),
        bytes_per_job=round(per_job),
    )
    settle("bench-memory")


@pytest.mark.timeout(1800)
def test_failover_delay_when_the_owner_dies() -> None:
    """The busiest owner is force-deleted 5 s before its jobs are due; dead_after is 15 s."""
    count = 600
    due = time.time() + 75
    gen = k.run_loadgen(
        "lg-bench-failover",
        ["--tag", "bench-failover", "--count", str(count), "--concurrency", "8",
         "--batch", "20", "--handler", "work", "--kind", "fast", "--at", str(due)],
        timeout=600,
    )  # fmt: skip
    assert gen["acked"] == count, gen["errors"]
    owned = {name: doc.get("owned", 0) for name, doc in k.job_counts().items()}
    victim = max(owned, key=lambda p: owned[p])
    wait = due - 5 - time.time()
    assert wait > 0, "scheduling took longer than the lead time"
    k.pause(wait)
    killed_at = time.time()
    k.kubectl("delete", "pod", victim, "--grace-period=0", "--force", check=False)
    report = settle("bench-failover")
    lateness = report["lateness_s"]
    record(
        "failover",
        "owner force-deleted 5 s before its jobs were due (dead_after 15 s)",
        jobs=count,
        owner_held=owned[victim],
        max_lateness_s=lateness["max"],
        kill_to_last_start_s=round(lateness["max"] + (due - killed_at), 1),
        duplicates=report.get("duplicated_jobs", 0),
    )
    k.wait_for_healthy(timeout=300)
