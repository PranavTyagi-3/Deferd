"""Full members (Node.build) on one FakeClock over a SimNetwork, for runtime tests."""

import asyncio
import random
from collections.abc import Coroutine
from datetime import timedelta
from typing import Any
from uuid import UUID

from deferd.cluster.discovery.static import StaticDiscovery
from deferd.config import Settings
from deferd.engine.handlers import Handler, Handlers
from deferd.jobs.durability import Durability
from deferd.jobs.job import JobContext
from deferd.jobs.retry import Backoff
from deferd.metrics import Metrics
from deferd.node import Node
from deferd.testing import FakeClock
from deferd.testing.sim import SimNetwork

Runs = list[tuple[str, UUID]]


def registry_for(member_id: str, runs: Runs) -> Handlers:
    """One handler, `h`, that records which member ran which job."""

    async def h(payload: dict[str, Any], ctx: JobContext) -> None:
        runs.append((member_id, ctx.job_id))

    registry = Handlers()
    registry.add(
        Handler(
            name="h",
            func=h,
            timeout=timedelta(seconds=10),
            max_attempts=3,
            retry=Backoff(),
            expires_after=None,
            durability=Durability.REPLICATED,
        )
    )
    return registry


class Cluster:
    def __init__(self, ids: list[str], seed: int = 7, **settings: Any) -> None:
        self.clock = FakeClock()
        self.rng = random.Random(seed)
        self.network = SimNetwork(self.clock, random.Random(seed + 1))
        self.ids = ids
        self.peers = {mid: f"{mid}:7946" for mid in ids}
        self.node_names = {mid: f"host-{mid}" for mid in ids}
        self.settings = settings
        self.runs: Runs = []
        self.nodes: dict[str, Node] = {}

    async def build(self, mid: str) -> Node:
        incarnation = UUID(int=self.rng.getrandbits(128), version=4)
        settings = Settings(
            app_name="t",
            discovery=StaticDiscovery(mid, self.peers, self.node_names),
            watchdog=False,
            admin_port=0,
            shutdown_grace=timedelta(seconds=20),
            **self.settings,
        )
        node = await Node.build(
            settings,
            registry_for(mid, self.runs),
            clock=self.clock,
            rng=random.Random(self.rng.getrandbits(32)),
            metrics=Metrics(),
            transport=self.network.endpoint(mid, incarnation, self.peers[mid]),
            member_id=mid,
            incarnation=incarnation,
        )
        self.nodes[mid] = node
        return node

    async def start(self) -> None:
        for mid in self.ids:
            await self.build(mid)
        await self.start_nodes()

    async def start_nodes(self) -> None:
        async def all_started() -> None:
            await asyncio.gather(*(n.start() for n in self.nodes.values()))

        await self.run(all_started())
        await self.advance(3)  # heartbeats: everyone alive everywhere

    async def advance(self, seconds: float) -> None:
        await self.clock.advance(timedelta(seconds=seconds))

    async def run[T](self, coro: Coroutine[Any, Any, T], limit: float = 120) -> T:
        """Run `coro` while advancing the fake clock in small steps until it finishes."""
        task = asyncio.get_running_loop().create_task(coro)
        waited = 0.0
        await self.clock.settle()
        while not task.done():
            if waited > limit:
                task.cancel()
                raise AssertionError(f"still running after {limit}s of fake time")
            await self.advance(0.01)
            waited += 0.01
        return task.result()

    async def crash(self, mid: str) -> None:
        """The process dies: its memory is gone and nothing is said to anyone."""
        self.network.kill(mid)
        node = self.nodes[mid]
        node.stopped = True
        await node.engine.shutdown(self.clock.now())
        await node.replication.stop()
        await node.membership.stop()

    def owners(self, job_id: UUID) -> list[str]:
        return [mid for mid, n in self.nodes.items() if not n.stopped and n.engine.get(job_id)]

    def backups(self, job_id: UUID) -> list[str]:
        return [
            mid
            for mid, n in self.nodes.items()
            if not n.stopped and n.replication.backups.get(job_id) is not None
        ]

    async def close(self) -> None:
        for node in self.nodes.values():
            if not node.stopped:
                await self.run(node.stop(timedelta()))
        await self.network.close()
