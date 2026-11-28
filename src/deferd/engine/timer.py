"""The timer: a heap of (due time, job id). It only says *when*; it never runs job code.

Removing or rescheduling a job doesn't search the heap. `live` remembers the one valid entry
for each job, and stale entries are skipped when they reach the top.
"""

import asyncio
import heapq
from datetime import datetime
from uuid import UUID

from deferd.clock import Clock


class Timer:
    def __init__(self, clock: Clock, ready: asyncio.Queue[UUID]) -> None:
        self.clock = clock
        self.ready = ready  # due job ids go here
        self.heap: list[tuple[datetime, int, UUID]] = []
        self.live: dict[UUID, int] = {}  # job id -> sequence number of its valid heap entry
        self.seq = 0  # breaks ties, so the heap never compares job ids
        self.wakeup = asyncio.Event()

    def add(self, job_id: UUID, due_at: datetime) -> None:
        """Add a job, or move it to a new due time."""
        self.seq += 1
        self.live[job_id] = self.seq
        heapq.heappush(self.heap, (due_at, self.seq, job_id))
        self.wakeup.set()  # it may be earlier than what run() is sleeping for

    def remove(self, job_id: UUID) -> None:
        self.live.pop(job_id, None)

    def __len__(self) -> int:
        return len(self.live)

    def __contains__(self, job_id: object) -> bool:
        return job_id in self.live

    def next_due(self) -> datetime | None:
        while self.heap and self.live.get(self.heap[0][2]) != self.heap[0][1]:
            heapq.heappop(self.heap)  # stale
        return self.heap[0][0] if self.heap else None

    async def run(self) -> None:
        while True:
            # Clear first: an add() from now on leaves it set, so the wait below can't miss it.
            self.wakeup.clear()
            now = self.clock.now()
            while (due := self.next_due()) is not None and due <= now:
                _, _, job_id = heapq.heappop(self.heap)
                del self.live[job_id]
                self.ready.put_nowait(job_id)
            if due is None:
                await self.wakeup.wait()
                continue
            sleeper = asyncio.ensure_future(self.clock.sleep_until(due))
            waker = asyncio.ensure_future(self.wakeup.wait())
            try:
                await asyncio.wait({sleeper, waker}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                sleeper.cancel()
                waker.cancel()
                await asyncio.gather(sleeper, waker, return_exceptions=True)
