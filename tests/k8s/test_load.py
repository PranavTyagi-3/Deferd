"""Production-like load on a real multi-node kind cluster.

Traffic arrives the way it does in production: a load-generator pod calls the app Service, the
web container (uvicorn, 2 workers) schedules through the local socket into the `deferd run`
process, and every handler run is reported to the sink. Containers have CPU and memory limits.

Each test checks, at the sink, that every job schedule() acknowledged ran, and reports
duplicates (the same attempt started twice), lateness (first start minus due time), schedule
throughput and latency, and memory where relevant.

Sizes are tuned for a laptop running kind (Docker with ~12 CPUs); `DEFERD_E2E_LOAD_SCALE`
multiplies every job count.
"""

import json
import os
import random
from collections.abc import Iterator

import k8s_helpers as k
import pytest

pytestmark = pytest.mark.usefixtures("healthy")

SCALE = float(os.environ.get("DEFERD_E2E_LOAD_SCALE", "1"))


def n(count: int) -> int:
    return max(1, int(count * SCALE))


def _show(name: str, gen: dict[str, object] | None, report: dict[str, object]) -> None:
    print(f"\n=== {name}")
    if gen is not None:
        print("schedule:", json.dumps(gen))
    trimmed = {
        k_: v for k_, v in report.items() if k_ not in ("missing_sample", "duplicate_sample")
    }
    print("outcome: ", json.dumps(trimmed))
    if report.get("missing"):
        print("missing sample:", report.get("missing_sample"))
    if report.get("duplicate_sample"):
        print("duplicate sample:", json.dumps(report.get("duplicate_sample"))[:1500])


def _clear_dead_pods(node: str) -> None:
    for pod in k.list_pods():
        if pod.node == node and pod.terminating:
            k.kubectl("delete", "pod", pod.name, "--grace-period=0", "--force", check=False)


@pytest.fixture(autouse=True)
def clean_slate() -> Iterator[None]:
    k.sink_reset()
    yield
    for node in k.worker_nodes():
        k.run(["docker", "start", node], timeout=120, check=False)
        k.run(["docker", "network", "connect", "kind", node], timeout=120, check=False)
    for node in k.worker_nodes():
        k.wait_until(lambda n_=node: k.node_ready(n_), timeout=300, what=f"node {node} Ready")
        _clear_dead_pods(node)
    k.kubectl("scale", f"deployment/{k.APP}", f"--replicas={k.REPLICAS}")
    k.wait_for_healthy(timeout=300)


# ------------------------------------------------------------------ throughput


@pytest.mark.timeout(1500)
def test_burst_of_jobs_all_due_at_the_same_moment() -> None:
    """20,000 REPLICATED jobs scheduled as fast as the cluster accepts them, all due at once."""
    count = n(20000)
    gen = k.run_loadgen(
        "lg-burst",
        ["--tag", "burst", "--count", str(count), "--rate", "0", "--concurrency", "32",
         "--batch", "50", "--handler", "work", "--kind", "fast", "--at-offset", "150"],
        timeout=900,
    )  # fmt: skip
    report = k.wait_report("burst", timeout=600)
    _show("burst: all due at once", gen, report)
    assert gen["acked"] == count, gen["errors"]
    assert report["missing"] == 0
    assert report["extra_runs"] == 0


@pytest.mark.timeout(2400)
def test_sustained_load_with_pods_and_a_node_failing() -> None:
    """A steady stream of jobs for several minutes while pods are force-killed, deleted,
    crashed, and a whole node is powered off and back on."""
    seconds = int(os.environ.get("DEFERD_E2E_SOAK_SECONDS", "300"))
    rate = 80 * SCALE
    k.start_loadgen(
        "lg-soak",
        ["--tag", "soak", "--count", str(int(rate * seconds)), "--rate", str(rate),
         "--concurrency", "16", "--batch", "10", "--handler", "work", "--kind", "sleep",
         "--seconds", "0.5", "--delay-min", "15", "--delay-max", "90"],
    )  # fmt: skip
    rng = random.Random(int(os.environ.get("DEFERD_E2E_SEED", "1")))
    actions = ["force", "graceful", "crash", "node", "force", "graceful"]
    for action in actions:
        if k.loadgen_done("lg-soak"):
            break
        k.pause(25)
        pods = k.usable_pods()
        victim = rng.choice(pods)
        print(f"\nchaos: {action} {victim.name} on {victim.node}")
        if action == "force":
            k.kubectl("delete", "pod", victim.name, "--grace-period=0", "--force", "--wait=false")
        elif action == "graceful":
            k.kubectl("delete", "pod", victim.name, "--wait=false")
        elif action == "crash":
            k.crash_process(victim)
        else:
            k.kill_node(victim.node)
            k.wait_until(
                lambda dead=victim.node: any(
                    p.node == dead and p.terminating for p in k.list_pods()
                ),
                timeout=240,
                what="pods on the dead node to be evicted",
            )
            _clear_dead_pods(victim.node)
            k.wait_for_healthy(timeout=300)
            k.start_node(victim.node)
        k.wait_for_healthy(timeout=300)
    gen = k.wait_loadgen("lg-soak", timeout=seconds + 900)
    report = k.wait_report("soak", timeout=600)
    _show("sustained load with failures", gen, report)
    assert gen["acked"] > 0
    assert report["missing"] == 0, "acknowledged REPLICATED jobs were lost"


# ------------------------------------------------------------------ heavy jobs


@pytest.mark.timeout(2400)
def test_slow_jobs_saturating_every_worker_through_a_rolling_deploy() -> None:
    """More 25-second jobs than all pods can run at once (100 concurrent per pod), so a queue
    builds; then a rolling deploy replaces every pod while that work is running."""
    count = n(1200)
    gen = k.run_loadgen(
        "lg-slow",
        ["--tag", "slow", "--count", str(count), "--concurrency", "16", "--batch", "50",
         "--handler", "work", "--kind", "sleep", "--seconds", "25",
         "--delay-min", "5", "--delay-max", "30"],
        timeout=600,
    )  # fmt: skip
    k.pause(40)  # the first wave is running, the rest are queued behind it
    print("\nrolling deploy while slow jobs run")
    k.rollout_restart_and_wait(timeout=900)
    report = k.wait_report("slow", timeout=900)
    _show("slow jobs through a rolling deploy", gen, report)
    assert gen["acked"] == count, gen["errors"]
    assert report["missing"] == 0


@pytest.mark.timeout(2400)
def test_cpu_heavy_jobs_do_not_make_healthy_pods_look_dead() -> None:
    """CPU-bound handlers (run in threads) on pods limited to one CPU: the event loop is
    starved and throttled, but heartbeats must keep members alive and no job may run twice."""
    count = n(600)
    dead_before = k.count_log_lines("-> dead")
    suspect_before = k.count_log_lines("-> suspect")
    gen = k.run_loadgen(
        "lg-cpu",
        ["--tag", "cpu", "--count", str(count), "--concurrency", "8", "--batch", "50",
         "--handler", "work", "--kind", "cpu", "--seconds", "1.0",
         "--delay-min", "5", "--delay-max", "20"],
        timeout=600,
    )  # fmt: skip
    report = k.wait_report("cpu", timeout=1200)
    dead = k.count_log_lines("-> dead") - dead_before
    suspect = k.count_log_lines("-> suspect") - suspect_before
    _show("CPU-heavy jobs", gen, report)
    print(f"membership: {suspect} suspect and {dead} dead transitions while nothing failed")
    assert report["missing"] == 0
    assert report["extra_runs"] == 0
    assert dead == 0, "a healthy, busy pod was declared dead"


@pytest.mark.timeout(1800)
def test_large_payloads_through_replication_and_a_failover() -> None:
    """Jobs carrying 64 KB payloads: copies, re-replication after a pod is killed, and
    takeover all move large messages; memory stays within the container limit."""
    count = n(3000)
    gen = k.run_loadgen(
        "lg-big",
        ["--tag", "big", "--count", str(count), "--concurrency", "8", "--batch", "20",
         "--handler", "work", "--kind", "fast", "--payload-kb", "64",
         "--delay-min", "150", "--delay-max", "200"],
        timeout=900,
    )  # fmt: skip
    for pod in k.usable_pods():
        current, peak = k.pod_memory_mib(pod.name)
        print(f"\n{pod.name}: memory {current:.0f} MiB now, {peak:.0f} MiB peak")
    victim = random.Random(3).choice(k.usable_pods())
    print(f"force-killing {victim.name}: its owned jobs fail over, its backup copies re-replicate")
    k.kubectl("delete", "pod", victim.name, "--grace-period=0", "--force", "--wait=false")
    k.wait_for_healthy(timeout=300)
    k.wait_until(k.fully_replicated, timeout=240, what="every job back to two copies")
    for pod in k.usable_pods():
        current, peak = k.pod_memory_mib(pod.name)
        print(f"{pod.name}: memory {current:.0f} MiB now, {peak:.0f} MiB peak")
    report = k.wait_report("big", timeout=600)
    _show("64 KB payloads", gen, report)
    assert gen["acked"] == count, gen["errors"]
    assert report["missing"] == 0


@pytest.mark.timeout(1500)
def test_timeouts_and_retries_under_load() -> None:
    """Every job's first attempt outlives its 5 s timeout; the retry (after backoff) succeeds."""
    count = n(2000)
    gen = k.run_loadgen(
        "lg-timeout",
        ["--tag", "timeout", "--count", str(count), "--concurrency", "16", "--batch", "50",
         "--handler", "slow_first", "--delay-min", "5", "--delay-max", "20"],
        timeout=600,
    )  # fmt: skip
    report = k.wait_report("timeout", timeout=900)
    _show("timeouts and retries", gen, report)
    assert report["missing"] == 0
    assert report["extra_runs"] == 0
    assert report["attempts"] == {"2": count}, "every job should take exactly two attempts"


@pytest.mark.timeout(2400)
def test_node_dies_holding_a_large_backlog() -> None:
    """A node holding thousands of pending jobs loses power; its pods' jobs come due while
    nobody owns them, and the backups release the overdue backlog through the catch-up limit."""
    count = n(12000)
    gen = k.run_loadgen(
        "lg-backlog",
        ["--tag", "backlog", "--count", str(count), "--rate", "0", "--concurrency", "32",
         "--batch", "50", "--handler", "work", "--kind", "fast",
         "--delay-min", "25", "--delay-max", "35"],
        timeout=900,
    )  # fmt: skip
    owned = {name: doc.get("owned", 0) for name, doc in k.job_counts().items()}
    busiest = max(owned, key=lambda p: owned[p])
    node = next(p.node for p in k.list_pods() if p.name == busiest)
    print(f"\nowned jobs per pod: {owned}; powering off {node} (owner {busiest})")
    k.kill_node(node)
    k.wait_until(
        lambda: any(p.node == node and p.terminating for p in k.list_pods()),
        timeout=240,
        what="pods on the dead node to be evicted",
    )
    _clear_dead_pods(node)
    k.wait_for_healthy(timeout=300)
    report = k.wait_report("backlog", timeout=900)
    _show("node dies holding a backlog", gen, report)
    assert gen["acked"] == count, gen["errors"]
    assert report["missing"] == 0


@pytest.mark.timeout(1800)
def test_two_pods_killed_at_once_with_two_backups() -> None:
    """Jobs with replicas=2: killing two pods on different nodes at the same instant (an owner
    and a backup together, for some jobs) must lose nothing, which one backup could not promise."""
    count = n(400)
    k.start_loadgen(
        "lg-two",
        ["--tag", "two", "--count", str(count), "--rate", "10", "--concurrency", "8",
         "--batch", "10", "--handler", "work_two_backups", "--durability", "handler",
         "--delay-min", "20", "--delay-max", "90"],
    )  # fmt: skip
    # The loadgen's keep-alive connections can send most jobs to one pod, so kill the pod that
    # actually owns the most pending jobs, together with a pod on another node (which holds a
    # backup of every job the first owns), so the owner-plus-backup case is really exercised.
    wanted = min(100, count // 4)
    state: dict[str, int] = {}

    def owner_is_loaded() -> bool:
        state.update({name: doc.get("owned", 0) for name, doc in k.job_counts().items()})
        return bool(state) and max(state.values()) >= wanted

    k.wait_until(owner_is_loaded, timeout=120, what=f"a pod to own >= {wanted} pending jobs")
    owned = dict(state)
    pods = k.usable_pods()
    first = max(pods, key=lambda p: owned.get(p.name, 0))
    second = next(p for p in pods if p.node != first.node)
    victim_owned = owned.get(first.name, 0)
    print(
        f"\nowned jobs per pod: {owned}; force-killing owner {first.name} ({first.node}, "
        f"{victim_owned} jobs) and {second.name} ({second.node}) together"
    )
    k.kubectl(
        "delete", "pod", first.name, second.name, "--grace-period=0", "--force", "--wait=false"
    )
    k.wait_for_healthy(timeout=300)
    gen = k.wait_loadgen("lg-two", timeout=600)
    report = k.wait_report("two", timeout=900)
    _show("two backups, two pods killed at once", gen, report)
    assert gen["acked"] > 0
    assert victim_owned >= wanted, "the killed owner held too few jobs to prove anything"
    assert report["missing"] == 0, "acknowledged replicas=2 jobs were lost"


@pytest.mark.timeout(1800)
def test_every_pod_killed_at_once_loses_no_persisted_job() -> None:
    """PERSISTED jobs live in the store: killing every pod at once must lose no acknowledged job
    (with REPLICATED, it would). Jobs scheduled while no pod was up are simply not acknowledged."""
    count = n(300)
    k.start_loadgen(
        "lg-persist",
        ["--tag", "persist", "--count", str(count), "--rate", "10", "--concurrency", "8",
         "--batch", "10", "--handler", "work_persisted", "--durability", "handler",
         "--delay-min", "30", "--delay-max", "120"],
    )  # fmt: skip
    k.pause(25)
    names = [p.name for p in k.list_pods()]
    print(f"\nforce-killing every pod at once: {names}")
    k.kubectl("delete", "pod", *names, "--grace-period=0", "--force", "--wait=false")
    k.wait_for_healthy(timeout=300)
    gen = k.wait_loadgen("lg-persist", timeout=600)
    report = k.wait_report("persist", timeout=900)
    _show("persisted, every pod killed at once", gen, report)
    assert gen["acked"] > 0
    assert report["missing"] == 0, "acknowledged PERSISTED jobs were lost"


@pytest.mark.timeout(1800)
def test_durable_owner_and_backup_killed_together() -> None:
    """DURABLE jobs: two pods on different nodes killed at the same instant lose nothing."""
    count = n(300)
    k.start_loadgen(
        "lg-durable",
        ["--tag", "durable", "--count", str(count), "--rate", "10", "--concurrency", "8",
         "--batch", "10", "--handler", "work_durable", "--durability", "handler",
         "--delay-min", "30", "--delay-max", "120"],
    )  # fmt: skip
    k.pause(25)
    pods = k.usable_pods()
    first = pods[0]
    second = next(p for p in pods if p.node != first.node)
    print(f"\nforce-killing {first.name} ({first.node}) and {second.name} ({second.node}) together")
    k.kubectl(
        "delete", "pod", first.name, second.name, "--grace-period=0", "--force", "--wait=false"
    )
    k.wait_for_healthy(timeout=300)
    gen = k.wait_loadgen("lg-durable", timeout=600)
    report = k.wait_report("durable", timeout=900)
    _show("durable, owner and backup killed together", gen, report)
    assert gen["acked"] > 0
    assert report["missing"] == 0, "acknowledged DURABLE jobs were lost"
