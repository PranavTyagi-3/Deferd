"""Scaling and failure scenarios on a real multi-node kind cluster.

Every scenario runs under load (a background loader schedules REPLICATED jobs through the pods'
local scheduler processes) and ends by checking, at the sink, that every acknowledged job ran:
- `missing` must be empty (at-least-once);
- duplicates are allowed only where a failure made them unavoidable, and are printed.

Node-level faults use the fact that each kind node is a Docker container: `docker kill` is a
power-off, `docker network disconnect` a network partition. An autouse fixture restores every
node and the replica count after each test, so scenarios don't leak into each other.
"""

import os
import random
from collections.abc import Iterator

import k8s_helpers as k
import pytest

pytestmark = pytest.mark.usefixtures("healthy")


def _rng() -> random.Random:
    return random.Random(int(os.environ.get("DEFERD_E2E_SEED", "1")))


def _report(name: str, outcome: k.Outcome, loader: k.Loader | None = None) -> None:
    failed = f" failed_batches={loader.failed_batches}" if loader is not None else ""
    print(f"\n{name}: {outcome.summary()}{failed}")
    for job, pods in sorted(outcome.duplicates.items()):
        print(f"  duplicate: job {job} ran on {pods}")


def _wait_fully_replicated() -> None:
    k.wait_until(k.fully_replicated, timeout=180, what="no under-replicated jobs on any pod")


def _clear_dead_pods(node: str) -> None:
    """Pods on a dead node stay Terminating forever (the kubelet can't confirm). Force-delete
    them once Kubernetes has evicted them, as the pod garbage collector eventually would."""
    for pod in k.list_pods():
        if pod.node == node and pod.terminating:
            k.kubectl("delete", "pod", pod.name, "--grace-period=0", "--force", check=False)


@pytest.fixture(autouse=True)
def restore_cluster() -> Iterator[None]:
    yield
    for node in k.worker_nodes():
        k.run(["docker", "start", node], timeout=120, check=False)
        k.run(["docker", "network", "connect", "kind", node], timeout=120, check=False)
    for node in k.worker_nodes():
        k.wait_until(lambda n=node: k.node_ready(n), timeout=300, what=f"node {node} Ready")
    for node in k.worker_nodes():
        _clear_dead_pods(node)
    k.kubectl("scale", f"deployment/{k.APP}", f"--replicas={k.REPLICAS}")
    k.wait_for_healthy(timeout=300)


# ------------------------------------------------------------------ scaling


@pytest.mark.timeout(900)
def test_scale_up_under_load() -> None:
    loader = k.Loader("up")
    loader.start()
    try:
        k.pause(10)
        k.scale(6)
        k.pause(15)
    finally:
        ids = loader.finish()
    # Every member sees all six, and new members take backup copies.
    for pod in k.usable_pods():
        members = k.admin_json(pod.name, "/debug/members")["members"]
        assert sum(m["state"] == "alive" for m in members) == 6, f"{pod.name}: {members}"
    _wait_fully_replicated()
    outcome = k.settle_outcome(ids, timeout=180)
    _report("scale up 3 -> 6", outcome, loader)
    assert outcome.scheduled > 0
    assert not outcome.missing, f"lost jobs: {outcome.missing}"
    assert not outcome.duplicates, f"duplicate runs: {outcome.duplicates}"


@pytest.mark.timeout(900)
def test_scale_down_under_load() -> None:
    k.scale(6)
    loader = k.Loader("down", delay=30.0)
    loader.start()
    try:
        k.pause(15)
        k.scale(2)  # four pods receive SIGTERM at once and hand their jobs off
        k.pause(10)
    finally:
        ids = loader.finish()
    _wait_fully_replicated()
    outcome = k.settle_outcome(ids, timeout=240)
    _report("scale down 6 -> 2", outcome, loader)
    assert outcome.scheduled > 0
    assert not outcome.missing, f"lost jobs: {outcome.missing}"
    assert not outcome.duplicates, f"duplicate runs: {outcome.duplicates}"


@pytest.mark.timeout(900)
def test_scale_down_to_one_and_back() -> None:
    pods = k.usable_pods()
    early: list[str] = []
    for i, pod in enumerate(pods):
        early += k.schedule_batch(pod.name, batch=f"solo-{i}", count=10, delay=90.0)
    assert len(early) == 10 * len(pods)

    k.scale(1)
    (survivor,) = k.usable_pods()
    # One member can't keep a second copy: REPLICATED is refused, never silently downgraded.
    assert k.schedule_batch(survivor.name, batch="solo-refused", count=1, delay=30.0) == []
    memory = k.schedule_batch(
        survivor.name, batch="solo-memory", count=5, delay=30.0, durability="memory"
    )
    assert len(memory) == 5, "MEMORY jobs must still be accepted on a single member"
    held = k.admin_json(survivor.name, "/debug/jobs")
    print(f"\nsingle survivor holds: {held}")

    k.scale(3)
    _wait_fully_replicated()  # the survivor's jobs get backups again
    outcome = k.settle_outcome(early + memory, timeout=240)
    _report("scale 3 -> 1 -> 3", outcome)
    assert not outcome.missing, f"lost jobs: {outcome.missing}"
    assert not outcome.duplicates, f"duplicate runs: {outcome.duplicates}"


# ------------------------------------------------------------------ process and node failures


@pytest.mark.timeout(900)
def test_process_crash_is_a_restart_with_new_incarnation() -> None:
    rng = _rng()
    victim = rng.choice(k.usable_pods())
    ids = k.schedule_batch(victim.name, batch="crash", count=20, delay=45.0)
    assert len(ids) == 20
    before = k.restart_count(victim.name)
    print(f"\ncrashing the deferd process in {victim.name} on {victim.node}")
    k.crash_process(victim)
    k.wait_until(
        lambda: k.restart_count(victim.name) > before, timeout=120, what="container restart"
    )
    k.wait_for_healthy(timeout=240)
    # Same pod name, new incarnation: its peers took over its jobs at once.
    _wait_fully_replicated()
    outcome = k.settle_outcome(ids, timeout=240)
    _report("process crash", outcome)
    assert not outcome.missing, f"lost jobs: {outcome.missing}"
    assert not outcome.duplicates, f"duplicate runs: {outcome.duplicates}"


@pytest.mark.timeout(1200)
def test_node_dies_unexpectedly() -> None:
    rng = _rng()
    pods = k.usable_pods()
    victim_node = rng.choice(sorted({p.node for p in pods}))
    on_victim = [p for p in pods if p.node == victim_node]
    elsewhere = [p for p in pods if p.node != victim_node]
    assert on_victim and elsewhere, f"need pods on and off {victim_node}: {pods}"

    # Jobs owned by pods on the doomed node, due after it dies.
    replicated: list[str] = []
    memory: list[str] = []
    for i, pod in enumerate(on_victim):
        replicated += k.schedule_batch(pod.name, batch=f"node-r{i}", count=15, delay=40.0)
        memory += k.schedule_batch(
            pod.name, batch=f"node-m{i}", count=5, delay=40.0, durability="memory"
        )
    loader = k.Loader("node", delay=25.0)
    loader.start()
    try:
        k.pause(5)
        print(f"\nkilling node {victim_node} (pods: {[p.name for p in on_victim]})")
        k.kill_node(victim_node)
        # Kubernetes marks the node NotReady after its grace period and evicts the pods after
        # 15 s (the e2e toleration); replacements start on the surviving nodes.
        k.wait_until(
            lambda: any(p.node == victim_node and p.terminating for p in k.list_pods()),
            timeout=240,
            what=f"pods on {victim_node} to be evicted",
        )
        _clear_dead_pods(victim_node)
        k.wait_for_healthy(timeout=300)
        k.pause(10)
    finally:
        ids = loader.finish()

    _wait_fully_replicated()
    outcome = k.settle_outcome(replicated + ids, timeout=300)
    _report(f"node {victim_node} died", outcome, loader)
    assert outcome.scheduled > 0
    assert not outcome.missing, f"lost REPLICATED jobs: {outcome.missing}"

    # MEMORY jobs had one copy, on the dead node: lost, exactly as documented.
    runs = k.sink_runs()
    lost_memory = [job for job in memory if job not in runs]
    print(f"MEMORY jobs on the dead node: {len(lost_memory)}/{len(memory)} lost (expected)")
    assert len(lost_memory) == len(memory)


@pytest.mark.timeout(1200)
def test_node_partitioned_then_heals() -> None:
    rng = _rng()
    pods = k.usable_pods()
    victim_node = rng.choice(sorted({p.node for p in pods}))
    on_victim = [p for p in pods if p.node == victim_node]
    ids: list[str] = []
    for i, pod in enumerate(pods):
        ids += k.schedule_batch(pod.name, batch=f"part-{i}", count=10, delay=50.0)

    print(f"\npartitioning node {victim_node} (pods: {[p.name for p in on_victim]})")
    k.disconnect_node(victim_node)
    # Long enough for the others to declare its pods dead and take their jobs over, short
    # enough that Kubernetes hasn't replaced them yet... or has: both are valid outcomes.
    k.pause(30)
    k.reconnect_node(victim_node)
    for node in k.worker_nodes():
        _clear_dead_pods(node)
    k.wait_for_healthy(timeout=300)
    _wait_fully_replicated()
    outcome = k.settle_outcome(ids, timeout=300)
    _report(f"node {victim_node} partitioned for 30 s", outcome)
    # Both sides may run a job during a partition: duplicates are allowed, losses are not.
    assert not outcome.missing, f"lost jobs: {outcome.missing}"
