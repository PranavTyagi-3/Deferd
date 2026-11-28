"""The engine: holds the jobs this pod owns and runs each one when it's due.

    schedule() -> copies.on_new (backup) -> timer -> ready queue -> run_attempt -> executor
                                                                              -> apply outcome

`copies` is how the engine keeps other pods in the loop. on_new(job) must not return until the
job has every copy its durability needs; on_change(job) is called after every state change and
must not block. Replication provides both; NoCopies is for a pod running alone.
"""

import asyncio
import inspect
import logging
import random
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from deferd import metrics as m
from deferd.clock import Clock
from deferd.config import Settings
from deferd.engine.executor import AttemptResult, Executor, Outcome
from deferd.engine.handlers import Handler, Handlers
from deferd.engine.timer import Timer
from deferd.errors import (
    CapacityExceeded,
    ConfigurationError,
    DurabilityNotSatisfied,
    PayloadTooLarge,
    SchedulerShuttingDown,
    UnknownHandler,
)
from deferd.jobs.durability import Durability, check_supported
from deferd.jobs.job import Job, JobState, is_final, new_job_id, newer
from deferd.jobs.payload import encode_payload
from deferd.jobs.retry import is_expired, next_retry_at
from deferd.metrics import Metrics

log = logging.getLogger("deferd.runtime.engine")


class NoCopies:
    """For a pod with no cluster: MEMORY jobs only."""

    async def on_new(self, job: Job) -> None:
        if job.durability.replicas > 0:
            raise DurabilityNotSatisfied(
                f"job {job.id} (handler {job.handler!r}) needs a backup copy, but this pod runs "
                "without a cluster. For a single pod or local development, use "
                'Scheduler(default_durability="memory"). deferd never downgrades silently.'
            )

    def on_change(self, job: Job) -> None:
        pass


class CatchUp:
    """A token bucket: lets overdue jobs (after a takeover) start at `rate` per second, so a
    big backlog doesn't hit downstream systems all at once."""

    def __init__(self, clock: Clock, rate: float, burst: int) -> None:
        if rate <= 0 or burst < 1:
            raise ConfigurationError("catch-up rate must be positive and burst at least 1")
        self.clock = clock
        self.rate = rate
        self.burst = float(burst)
        self.tokens = float(burst)
        self.last = clock.monotonic()

    async def take(self) -> None:
        while True:
            now = self.clock.monotonic()
            self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens >= 1.0 - 1e-9:  # a little slack for float rounding
                self.tokens -= 1.0
                return
            wait = max((1.0 - self.tokens) / self.rate, 1e-6)
            await self.clock.sleep_until(self.clock.now() + timedelta(seconds=wait))


class Engine:
    def __init__(
        self,
        clock: Clock,
        rng: random.Random,
        handlers: Handlers,
        executor: Executor,
        settings: Settings,
        member_id: str,
        incarnation: UUID,
        metrics: Metrics,
        hooks: dict[JobState, Callable[[Job], Any]] | None = None,
    ) -> None:
        self.clock = clock
        self.rng = rng
        self.handlers = handlers
        self.executor = executor
        self.settings = settings
        self.member_id = member_id
        self.incarnation = incarnation
        self.metrics = metrics
        self.hooks = hooks or {}  # called when a job reaches SUCCEEDED, DEAD or EXPIRED
        self.copies: Any = NoCopies()
        self.attempt_observers: list[Callable[[Job, AttemptResult], None]] = []  # for tests

        self.jobs: dict[UUID, Job] = {}  # every job this pod owns
        self.sizes: dict[UUID, int] = {}  # estimated bytes per job, for the memory limit
        self.total_bytes = 0
        self.reserved_jobs = 0  # jobs between the capacity check and the commit
        self.reserved_bytes = 0
        self.running: set[UUID] = set()  # jobs with an attempt in progress

        self.ready: asyncio.Queue[UUID] = asyncio.Queue()  # due now
        self.overdue: asyncio.Queue[UUID] = asyncio.Queue()  # due long ago; through catch_up
        self.timer = Timer(clock, self.ready)
        self.catch_up = CatchUp(clock, settings.catch_up_rate, settings.catch_up_burst)
        self.slots = asyncio.Semaphore(settings.max_concurrency)
        self.loops: list[asyncio.Task[None]] = []
        self.attempts: set[asyncio.Task[None]] = set()
        self.started = False
        self.closed = False  # no new jobs, but held jobs still run (during handoff)
        self.stopping = False  # nothing runs any more

    # ---------------------------------------------------------------- starting and stopping

    def start(self) -> None:
        if self.started:
            raise RuntimeError("engine already started")
        self.started = True
        self.loops = [
            asyncio.create_task(self.timer.run(), name="deferd-timer"),
            asyncio.create_task(self._catch_up_loop(), name="deferd-catch-up"),
            asyncio.create_task(self._dispatch_loop(), name="deferd-dispatch"),
        ]

    @property
    def accepting(self) -> bool:
        return self.started and not self.closed and not self.stopping

    def stop_accepting(self) -> None:
        self.closed = True

    async def shutdown(self, deadline: datetime) -> None:
        """Stop running jobs. Attempts still going at `deadline` are cancelled; their jobs go
        back to pending (attempt not used up) and stay here, ready to be handed off."""
        if self.stopping:
            return
        self.stopping = True
        for task in self.loops:
            task.cancel()
        await asyncio.gather(*self.loops, return_exceptions=True)
        self.loops = []
        await self.executor.drain(deadline)
        if self.attempts:
            await asyncio.gather(*self.attempts, return_exceptions=True)

    # ---------------------------------------------------------------- jobs held here

    def get(self, job_id: UUID) -> Job | None:
        return self.jobs.get(job_id)

    def owned(self) -> list[Job]:
        return list(self.jobs.values())

    def running_count(self) -> int:
        return len(self.running)

    async def adopt(self, job: Job) -> None:
        """Become the owner of a job another pod had (takeover or handoff).

        If we already hold a copy, keep the newer one. A copy that was RUNNING is in doubt (the
        old owner may or may not have finished it), so it runs again here.
        """
        if job.id in self.running:
            return  # running here already, so our copy is the newest
        held = self.jobs.get(job.id)
        job = newer(held, job) if held is not None else job
        if is_final(job.state):
            self._forget(job.id)
            return
        now = self.clock.now()
        if job.state == JobState.RUNNING:
            job.transition(JobState.PENDING, now)
        elif job.state != JobState.PENDING:
            raise ValueError(f"can't adopt job {job.id} in state {job.state}")
        job.owner_member = self.member_id
        job.owner_incarnation = self.incarnation
        self._hold(job, self._size(job))
        self.timer.remove(job.id)
        if job.due_at <= now:
            self.overdue.put_nowait(job.id)
        else:
            self.timer.add(job.id, job.due_at)

    def release(self, job_id: UUID) -> Job | None:
        """Stop owning a pending job (handoff) and return it. A running job can't be released:
        it finishes here, and its final state reaches the backup as usual."""
        job = self.jobs.get(job_id)
        if job is None or job_id in self.running or job.state != JobState.PENDING:
            return None
        self.timer.remove(job_id)
        self._forget(job_id)
        return job

    # ---------------------------------------------------------------- scheduling

    async def schedule(
        self,
        handler: str,
        payload: dict[str, Any],
        delay: timedelta | None = None,
        at: datetime | None = None,
        durability: Durability | str | None = None,
    ) -> UUID:
        """Check everything now, wait until every copy exists, then start the timer."""
        if not self.accepting:
            raise SchedulerShuttingDown("this pod isn't accepting jobs")
        if delay is not None and at is not None:
            raise ConfigurationError("pass delay or at to schedule(), not both")
        if at is not None and at.tzinfo is None:
            raise ConfigurationError("at must be a timezone-aware datetime")
        spec = self.handlers.get(handler)
        payload_size = len(encode_payload(payload))
        if payload_size > self.settings.max_payload_bytes:
            raise PayloadTooLarge(
                f"payload for {handler!r} is {payload_size} bytes; the limit is "
                f"{self.settings.max_payload_bytes} (max_payload_bytes). Every copy of a job "
                "travels between pods, so pass an id or a storage key instead of the data."
            )
        size = payload_size + self.settings.job_overhead_bytes
        policy = spec.durability if durability is None else Durability.parse(durability)
        check_supported(policy, self.settings.has_store)

        now = self.clock.now()
        if delay is not None:
            due_at = max(now + delay, now)
        elif at is not None:
            due_at = max(at, now)  # a time in the past means now
        else:
            due_at = now
        job = Job(
            id=new_job_id(now, self.rng),
            app_name=self.settings.app_name,
            handler=spec.name,
            payload=payload,
            durability=policy,
            original_due_at=due_at,
            due_at=due_at,
            expires_at=None if spec.expires_after is None else due_at + spec.expires_after,
            max_attempts=spec.max_attempts,
            timeout=spec.timeout,
            created_at=now,
            updated_at=now,
            owner_member=self.member_id,
            owner_incarnation=self.incarnation,
            retain_for=spec.retain_for,
        )

        self._check_capacity(size)
        # Count the job against the limits while its backup copy is on the way, so many
        # schedule() calls at once can't overshoot.
        self.reserved_jobs += 1
        self.reserved_bytes += size
        try:
            await self.copies.on_new(job)  # raises if the copies can't be made
        finally:
            self.reserved_jobs -= 1
            self.reserved_bytes -= size
        self._hold(job, size)
        self.timer.add(job.id, job.due_at)
        return job.id

    def _check_capacity(self, size: int) -> None:
        jobs = len(self.jobs) + self.reserved_jobs
        if jobs >= self.settings.max_pending_jobs:
            raise CapacityExceeded(
                f"this pod holds {jobs} jobs (max_pending_jobs={self.settings.max_pending_jobs})"
            )
        total = self.total_bytes + self.reserved_bytes + size
        if total > self.settings.max_pending_bytes:
            raise CapacityExceeded(
                f"this pod would hold about {total} bytes of jobs "
                f"(max_pending_bytes={self.settings.max_pending_bytes})"
            )

    def _size(self, job: Job) -> int:
        return len(encode_payload(job.payload)) + self.settings.job_overhead_bytes

    def _hold(self, job: Job, size: int) -> None:
        self.total_bytes += size - self.sizes.get(job.id, 0)
        self.sizes[job.id] = size
        self.jobs[job.id] = job
        self.metrics.set(m.JOBS_PENDING, len(self.jobs))

    def _forget(self, job_id: UUID) -> None:
        self.jobs.pop(job_id, None)
        self.total_bytes -= self.sizes.pop(job_id, 0)
        self.metrics.set(m.JOBS_PENDING, len(self.jobs))

    # ---------------------------------------------------------------- running jobs

    async def _catch_up_loop(self) -> None:
        while True:
            job_id = await self.overdue.get()
            await self.catch_up.take()
            self.ready.put_nowait(job_id)

    async def _dispatch_loop(self) -> None:
        while True:
            # Take a slot before taking a job: a job waiting for a slot stays pending, so it can
            # still expire instead of looking as if it were running.
            await self.slots.acquire()
            try:
                job_id = await self.ready.get()
            except BaseException:
                self.slots.release()
                raise
            task = asyncio.create_task(self._attempt(job_id))
            self.attempts.add(task)
            task.add_done_callback(self.attempts.discard)

    async def _attempt(self, job_id: UUID) -> None:
        try:
            await self._run_attempt(job_id)
        except Exception:
            log.exception("error while running job %s", job_id)
        finally:
            self.running.discard(job_id)
            self.slots.release()

    async def _run_attempt(self, job_id: UUID) -> None:
        job = self.jobs.get(job_id)
        if job is None or job.state != JobState.PENDING or job_id in self.running or self.stopping:
            return  # handed off, taken back, or already running
        if job_id in self.timer:
            return  # a stale queue entry: the job was rescheduled
        now = self.clock.now()
        if job.due_at > now:
            self.timer.add(job_id, job.due_at)
            return
        if is_expired(job, now):
            job.transition(JobState.EXPIRED, now)
            job.last_error = "expired before it could run"
            await self._finish(job)
            return
        try:
            spec = self.handlers.get(job.handler)
        except UnknownHandler:
            job.transition(JobState.DEAD, now)
            job.last_error = (
                f"unknown handler {job.handler!r} when it came due; "
                f"registered: {', '.join(self.handlers.names()) or 'none'}"
            )
            await self._finish(job)
            return

        self.running.add(job_id)
        job.transition(JobState.RUNNING, now)
        self._notify(job)
        try:
            result = await self.executor.submit(job, spec)
        except SchedulerShuttingDown:
            t = self.clock.now()
            result = AttemptResult(Outcome.CANCELLED, t, t, timedelta())
        self._record(job, result)
        await self._apply(job, spec, result)

    def _record(self, job: Job, result: AttemptResult) -> None:
        if result.outcome != Outcome.CANCELLED:
            labels = {"handler": job.handler}
            self.metrics.observe(m.JOB_LATENESS, result.lateness.total_seconds(), labels)
            self.metrics.observe(
                m.JOB_DURATION, (result.finished_at - result.started_at).total_seconds(), labels
            )
        for observer in self.attempt_observers:
            try:
                observer(job, result)
            except Exception:
                log.exception("attempt observer failed")

    async def _apply(self, job: Job, spec: Handler, result: AttemptResult) -> None:
        """Turn the result of an attempt into the job's next state."""
        now = self.clock.now()
        if result.outcome == Outcome.SUCCEEDED:
            job.transition(JobState.SUCCEEDED, now)
            await self._finish(job)
            return
        if result.outcome == Outcome.CANCELLED:
            job.transition(JobState.PENDING, now)  # the attempt isn't used up
            self._notify(job)
            if not self.stopping:
                self.timer.add(job.id, job.due_at)
            return

        # A failure and its retry are two state changes but one message to the backup.
        job.transition(JobState.FAILED, now)
        if result.outcome == Outcome.TIMED_OUT:
            job.last_error = f"timed out after {job.timeout}"
        else:
            job.last_error = result.error
        if result.outcome == Outcome.FAILED_PERMANENT or job.attempt >= job.max_attempts:
            job.transition(JobState.DEAD, now)
            await self._finish(job)
            return
        retry_at = next_retry_at(job, now, self.rng, spec.retry)
        if is_expired(job, retry_at):
            job.transition(JobState.EXPIRED, now)
            await self._finish(job)
            return
        job.attempt += 1
        job.due_at = retry_at
        job.transition(JobState.PENDING, now)
        self.metrics.inc(m.RETRIES, labels={"handler": job.handler})
        log.info(
            "attempt failed, retry at %s job_id=%s handler=%s: %s",
            retry_at.isoformat(), job.id, job.handler, job.last_error,
        )  # fmt: skip
        self._notify(job)
        self.timer.add(job.id, job.due_at)

    async def _finish(self, job: Job) -> None:
        # The store may delete the finished job after its retention.
        job.purge_at = job.updated_at + (job.retain_for or self.settings.finished_retention)
        self._notify(job)
        self._forget(job.id)
        self.metrics.inc(m.JOBS_FINISHED, labels={"state": str(job.state)})
        if job.state == JobState.SUCCEEDED:
            log.info(
                "job succeeded job_id=%s handler=%s attempt=%s member_id=%s",
                job.id, job.handler, job.attempt, self.member_id,
            )  # fmt: skip
        else:
            log.warning(
                "job %s job_id=%s handler=%s: %s", job.state, job.id, job.handler, job.last_error
            )
        hook = self.hooks.get(job.state)
        if hook is None:
            return
        try:
            result = hook(job)
            if inspect.isawaitable(result):
                await result
        except Exception:
            log.exception("on_%s hook failed for job %s", job.state, job.id)

    def _notify(self, job: Job) -> None:
        try:
            self.copies.on_change(job)
        except Exception:
            log.exception("couldn't pass the %s state of job %s to its backup", job.state, job.id)
