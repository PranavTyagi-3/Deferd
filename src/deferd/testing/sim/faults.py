"""Fault steps for simulation tests: network faults, kills, pauses, partitions, restarts.

Each step drives a SimCluster and labels the faults it injects (cluster.faults), so duplicate
runs are reported with the faults that were active when they happened.
"""

import random
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID

from deferd.jobs.durability import Durability
from deferd.testing.sim.harness import SimCluster


@contextmanager
def network_faults(
    cluster: SimCluster,
    *,
    drop: float = 0.0,
    duplicate: float = 0.0,
    jitter: float | timedelta = 0.0,
) -> Generator[None]:
    """Drop, duplicate and delay (reorder) messages while the block runs."""
    net = cluster.network
    saved = (net.drop_rate, net.duplicate_rate, net.reorder_jitter)
    labels = {
        label
        for label, on in (("drop", drop > 0), ("duplicate", duplicate > 0), ("reorder", jitter))
        if on
    }
    net.drop_rate = drop
    net.duplicate_rate = duplicate
    net.reorder_jitter = jitter if isinstance(jitter, timedelta) else timedelta(seconds=jitter)
    cluster.faults |= labels
    cluster.log(f"network faults on: drop {drop}, duplicate {duplicate}, jitter {jitter}")
    try:
        yield
    finally:
        net.drop_rate, net.duplicate_rate, net.reorder_jitter = saved
        cluster.faults -= labels
        cluster.log("network faults off")


async def workload(
    cluster: SimCluster,
    per_member: int,
    *,
    delay: tuple[float, float] = (30, 300),
    memory_share: float = 0.0,
    handler: str = "h",
    payload: dict[str, Any] | None = None,
    members: Sequence[str] | None = None,
) -> list[UUID]:
    """Schedule `per_member` jobs on each member, due at seeded random times within
    `delay`; `memory_share` of them MEMORY, the rest the handler's default."""
    rng = cluster.rng
    out: list[UUID] = []
    for mid in members if members is not None else [m.member_id for m in cluster.live()]:
        memory = sum(1 for _ in range(per_member) if rng.random() < memory_share)
        lo, hi = delay
        for count, durability in ((per_member - memory, None), (memory, Durability.MEMORY)):
            if count == 0:
                continue
            delays = [lo + (hi - lo) * rng.random() for _ in range(count)]
            out += await cluster.schedule_many(
                mid,
                count,
                handler,
                payload,
                delay=lambda i, d=delays: d[i],
                durability=durability,
            )
    return out


def random_member(cluster: SimCluster, *, exclude: Sequence[str] = ()) -> str:
    choices = sorted(m.member_id for m in cluster.live() if m.member_id not in exclude)
    return cluster.rng.choice(choices)


async def kill_random(
    cluster: SimCluster, *, exclude: Sequence[str] = (), rng: random.Random | None = None
) -> str:
    """Kill one live member chosen by the seeded generator."""
    choices = sorted(m.member_id for m in cluster.live() if m.member_id not in exclude)
    victim = (rng or cluster.rng).choice(choices)
    await cluster.kill(victim)
    return victim


async def kill_and_replace(cluster: SimCluster, victim: str, *, detect: float = 30) -> str:
    """Kill `victim`, let the others detect it and recover, then start a replacement pod
    (a new member id, as a Kubernetes ReplicaSet does after a node loss)."""
    await cluster.kill(victim)
    await cluster.advance(detect)
    cluster.directory.remove(victim)
    sm = await cluster.add()
    return sm.member_id


async def kill_owner_mid_job(cluster: SimCluster, job_id: UUID) -> str:
    """Kill the member running `job_id` (call while its handler runs)."""
    [owner] = cluster.owners_of(job_id)
    await cluster.kill(owner)
    return owner


async def kill_owner_and_backup(cluster: SimCluster, job_id: UUID) -> tuple[str, ...]:
    """Kill a job's owner and its backup at the same instant (e.g. a node with both)."""
    victims = tuple(sorted(cluster.holders_of(job_id)))
    await cluster.kill(*victims)
    return victims


async def pause_for(cluster: SimCluster, member: str, seconds: float) -> None:
    """Freeze `member` (memory kept) for `seconds`, then let it continue."""
    label = f"pause:{member}"
    cluster.faults.add(label)
    cluster.log(f"{member} paused for {seconds}s")
    cluster.pause(member)
    try:
        await cluster.advance(seconds)
    finally:
        cluster.resume(member)
        cluster.faults.discard(label)
        cluster.log(f"{member} resumed")


async def partition_for(cluster: SimCluster, groups: Sequence[set[str]], seconds: float) -> None:
    """Split the network into `groups` for `seconds`, then heal it."""
    label = "partition " + " | ".join(",".join(sorted(g)) for g in groups)
    cluster.faults.add("partition")
    cluster.log(label)
    cluster.network.partition(*groups)
    try:
        await cluster.advance(seconds)
    finally:
        cluster.network.heal()
        cluster.faults.discard("partition")
        cluster.log("partition healed")


async def restart_all(cluster: SimCluster) -> None:
    """Every member restarts at the same instant (Recreate deploy, whole-cluster outage)."""
    ids = sorted(m.member_id for m in cluster.live())
    await cluster.restart(*ids)
