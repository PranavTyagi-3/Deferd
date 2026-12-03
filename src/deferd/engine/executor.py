"""Runs one attempt of a handler, with a concurrency limit and a timeout.

The timeout is a race against the clock (not asyncio.timeout), so FakeClock can drive it in
tests. The executor never changes the job; it only reports what happened.
"""

import asyncio
import copy
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID

from deferd.clock import Clock
from deferd.engine.handlers import Handler
from deferd.errors import PermanentError, SchedulerShuttingDown
from deferd.jobs.job import Job, JobContext


class Outcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"  # will be retried if attempts are left
    FAILED_PERMANENT = "failed_permanent"  # the handler raised PermanentError
    TIMED_OUT = "timed_out"  # counts as a failed attempt
    CANCELLED = "cancelled"  # stopped by shutdown; the attempt isn't used up


@dataclass(frozen=True, slots=True)
class AttemptResult:
    outcome: Outcome
    started_at: datetime
    finished_at: datetime
    lateness: timedelta  # how long after its due time it started
    error: str | None = None


class Executor:
    def __init__(self, clock: Clock, max_concurrency: int = 100) -> None:
        self.clock = clock
        self.max_concurrency = max_concurrency
        self.slots = asyncio.Semaphore(max_concurrency)
        self.running_tasks: dict[asyncio.Future[None], tuple[UUID, str]] = {}
        self.draining = False
        self.idle = asyncio.Event()
        self.idle.set()

    async def submit(self, job: Job, handler: Handler) -> AttemptResult:
        if self.draining:
            raise SchedulerShuttingDown("not starting new attempts: shutting down")
        async with self.slots:
            if self.draining:
                raise SchedulerShuttingDown("not starting new attempts: shutting down")
            return await self._run(job, handler)

    async def _run(self, job: Job, handler: Handler) -> AttemptResult:
        started_at = self.clock.now()
        ctx = JobContext(job_id=job.id, handler=job.handler, attempt=job.attempt, due_at=job.due_at)
        # each attempt gets its own copy, so a handler that changes it doesn't affect the retry
        task = asyncio.ensure_future(handler.func(copy.deepcopy(job.payload), ctx))
        self.running_tasks[task] = (job.id, job.handler)
        self.idle.clear()
        deadline = asyncio.ensure_future(self.clock.sleep_until(started_at + job.timeout))
        try:
            await asyncio.wait({task, deadline}, return_when=asyncio.FIRST_COMPLETED)
            if task.done():
                outcome, error = _classify(task)
            else:
                task.cancel()
                await asyncio.wait({task})
                outcome, error = Outcome.TIMED_OUT, None
        except asyncio.CancelledError:
            task.cancel()
            await asyncio.wait({task})
            raise
        finally:
            deadline.cancel()
            del self.running_tasks[task]
            if not self.running_tasks:
                self.idle.set()
        lateness = max(started_at - job.due_at, timedelta())
        return AttemptResult(outcome, started_at, self.clock.now(), lateness, error)

    def running(self) -> list[tuple[UUID, str]]:
        """(job id, handler name) of every attempt in progress."""
        return list(self.running_tasks.values())

    def free_slots(self) -> int:
        return max(self.max_concurrency - len(self.running_tasks), 0)

    async def drain(self, deadline: datetime) -> None:
        """Stop starting attempts, wait for running ones until `deadline`, then cancel the rest."""
        self.draining = True
        if self.running_tasks:
            idle = asyncio.ensure_future(self.idle.wait())
            timer = asyncio.ensure_future(self.clock.sleep_until(deadline))
            try:
                await asyncio.wait({idle, timer}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                idle.cancel()
                timer.cancel()
        leftovers = list(self.running_tasks)
        for task in leftovers:
            task.cancel()
        if leftovers:
            await self.idle.wait()


def _classify(task: asyncio.Future[None]) -> tuple[Outcome, str | None]:
    if task.cancelled():
        return Outcome.CANCELLED, None
    error = task.exception()
    if error is None:
        return Outcome.SUCCEEDED, None
    if not isinstance(error, Exception):  # KeyboardInterrupt and friends: don't swallow them
        raise error
    text = f"{type(error).__name__}: {error}"
    if isinstance(error, PermanentError):
        return Outcome.FAILED_PERMANENT, text
    return Outcome.FAILED, text
