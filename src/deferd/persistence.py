"""Persistence for one pod: keeps PERSISTED and DURABLE jobs in the store, and claims the jobs
of dead owners from it.

It wraps the Replication and is the engine's `copies` when a store is configured. Jobs that
don't need the store go straight to the replication, as before. For the others:

    schedule()   on_new: insert in the store (the commit point; if that fails, schedule()
                 fails), then for DURABLE the backup copy as well, for a fast takeover
    every state  on_change: queued, and a writer task saves the latest state of each job with
    change       a compare-and-set on the version it last confirmed and on our incarnation
    a write is   another pod owns the job now: we let go of it
    refused
    owner dead   a backup (or a hand-off) claims the job in the store before adopting it, and
                 a recovery loop claims what no live pod owns, found by orphan_owners()
    cleanup      finished jobs stay in the store for finished_retention (so a late write can't
                 revive them), then a cleanup loop deletes them

A pod that starts while the store is unreachable runs without it until the node's connector
task reaches it: persisted jobs are refused until then (see Node.connect_store_later).

While the store is down, running jobs go on and their state changes wait in the queue
(deferd_store_pending_writes); schedule() of a persisted job fails, because that needs the store.
"""

import asyncio
import copy
import logging
import random
from collections import defaultdict
from datetime import datetime, timedelta
from uuid import UUID

from deferd import metrics as m
from deferd.clock import Clock, sleep_or_wake
from deferd.cluster.member import UNKNOWN_INCARNATION
from deferd.cluster.membership import Membership, MemberState
from deferd.config import Settings
from deferd.errors import DurabilityNotSatisfied
from deferd.jobs.job import Job, is_final
from deferd.metrics import Metrics
from deferd.stores.base import AppRecord, JobStore, Owner

log = logging.getLogger("deferd.persistence")

HEALTH_INTERVAL = timedelta(seconds=10)
APP_REFRESH = timedelta(minutes=10)  # how often the app_name record's last_seen is renewed
CLEANUP_BATCH = 1000


class Persistence:
    def __init__(
        self,
        store: JobStore,
        replication,
        engine,
        membership: Membership,
        clock: Clock,
        rng: random.Random,
        settings: Settings,
        metrics: Metrics | None = None,
    ) -> None:
        self.store = store
        self.replication = replication
        self.engine = engine
        self.membership = membership
        self.clock = clock
        self.rng = rng
        self.settings = settings
        self.metrics = metrics or Metrics()

        self.confirmed: dict[UUID, int] = {}  # job -> the version the store holds
        self.queue: dict[UUID, Job] = {}  # job -> its latest state, waiting to be written
        self.wake = asyncio.Event()  # a job was queued
        self.progress = asyncio.Event()  # a write finished, or a job was dropped
        self.orphans: set[Owner] = set()  # orphaned owners seen in the last recovery round
        self.tasks: list[asyncio.Task] = []
        self.up = True  # the last health check
        self.connected = True  # False while the store has never been reached (see Node)
        self.app: AppRecord | None = None  # who we are, if the store checks app_name clashes
        self.app_checked: datetime | None = None
        self.app_clash: str | None = None  # set when another application took over app_name

        replication.claim = self.claim

    # Lifecycle

    async def start(self) -> None:
        """Claim every job of owners that are gone (a cold start), then start the loops."""
        self.metrics.set(m.STORE_PENDING_WRITES, 0)
        await self.check_health()
        await self.recover(cold=True)
        self.tasks = [
            asyncio.create_task(self.write_loop(), name="deferd-store-writer"),
            asyncio.create_task(self.every(self.settings.recovery_interval, self.recover_round)),
            asyncio.create_task(self.every(self.settings.cleanup_interval, self.clean_up)),
            asyncio.create_task(self.every(HEALTH_INTERVAL, self.check_health)),
        ]

    def not_connected(self) -> None:
        """The store was unreachable at startup: refuse persisted jobs until start() runs."""
        self.connected = False
        self.up = False
        self.metrics.set(m.STORE_UP, 0)
        self.metrics.set(m.STORE_PENDING_WRITES, 0)

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()

    async def every(self, interval: timedelta, work) -> None:
        """Run `work` again and again, `interval` apart. A failure is logged, not fatal."""
        while True:
            await self.clock.sleep_until(self.clock.now() + interval)
            try:
                await work()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("%s failed", work.__name__)

    # Called by the engine

    async def on_new(self, job: Job) -> None:
        """Return once the job is in the store (and, for DURABLE, has its backup copy).
        Raises DurabilityNotSatisfied if the store can't be written."""
        if not job.durability.needs_store:
            await self.replication.on_new(job)
            return
        if self.app_clash is not None:
            raise DurabilityNotSatisfied(
                f"job {job.id} (handler {job.handler!r}) needs the store, but {self.app_clash}"
            )
        if not self.connected:
            raise DurabilityNotSatisfied(
                f"job {job.id} (handler {job.handler!r}) needs the store, but the store is "
                "not connected yet"
            )
        try:
            await self.store.insert(job)
        except Exception as e:
            raise DurabilityNotSatisfied(
                f"job {job.id} (handler {job.handler!r}) needs the store, but the store is "
                f"unavailable: {type(e).__name__}: {e}"
            ) from e
        self.confirmed[job.id] = job.version
        if job.durability.replicas > 0:
            # The store has the job. The backup only makes a takeover faster: if it can't be
            # placed now, the job is accepted and a backup is placed in the background.
            try:
                await self.replication.on_new(job)
            except DurabilityNotSatisfied as e:
                log.warning("job %s is stored but has no backup yet: %s", job.id, e)
                self.replication.rereplicator.mark([job.id])

    def on_change(self, job: Job) -> None:
        """A state change of one of our jobs: to the backup, and to the store if it's persisted."""
        self.replication.on_change(job)
        if job.durability.needs_store:
            # The engine goes on changing its job, so keep a copy. Only the latest state of a
            # job is kept: the store doesn't need the ones in between.
            self.queue[job.id] = copy.copy(job)
            self.metrics.set(m.STORE_PENDING_WRITES, len(self.queue))
            self.wake.set()

    def pending_writes(self) -> int:
        """State changes the store hasn't confirmed yet."""
        return len(self.queue)

    async def flush(self, deadline: datetime) -> bool:
        """Wait until every queued state change is written (True), or the deadline (False)."""
        while self.queue:
            if self.clock.now() >= deadline:
                return False
            self.progress.clear()
            await sleep_or_wake(self.clock, deadline, self.progress)
        return True

    # Writing state changes

    async def write_loop(self) -> None:
        failures = 0
        while True:
            if not self.queue:
                self.wake.clear()
                await self.wake.wait()
                continue
            job = next(iter(self.queue.values()))
            try:
                await self.write(job)
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                failures += 1
                log.warning("can't write job %s to the store (will retry): %s", job.id, e)
                delay = self.settings.push_backoff_base * 2 ** min(failures - 1, 16)
                delay = min(delay, self.settings.push_backoff_max)
                await self.clock.sleep_until(self.clock.now() + delay)

    async def write(self, job: Job) -> None:
        """Save one queued state. Raises if the store can't be reached."""
        expected = self.confirmed.get(job.id)
        if expected is not None:
            applied = await self.store.update(
                job, expected_version=expected, expected_owner=self.membership.me.incarnation
            )
            if applied:
                self.written(job)
                return
        # Refused: ask the store why.
        stored = await self.store.get(job.id)
        me = self.membership.me
        if stored is None or stored.owner_incarnation != me.incarnation:
            self.lost(job)
        elif stored.version == job.version:
            self.written(job)  # an earlier try did get through
        elif stored.version > job.version or is_final(stored.state):
            self.lost(job)
        else:
            self.confirmed[job.id] = stored.version  # our version was behind: try again

    def written(self, job: Job) -> None:
        self.confirmed[job.id] = job.version
        self.drop(job)
        if is_final(job.state):
            self.confirmed.pop(job.id, None)

    def lost(self, job: Job) -> None:
        """Another pod owns this job in the store now: let go of it."""
        log.warning("job %s is owned by another pod now; no longer owning it", job.id)
        self.engine.release(job.id)  # only pending jobs; a running one finishes, its write fails
        self.replication.replicator.forget([job.id], discard_copy=True)
        self.confirmed.pop(job.id, None)
        self.drop(job)

    def drop(self, job: Job) -> None:
        """Remove `job` from the queue, unless a newer state of it was queued meanwhile."""
        if self.queue.get(job.id) is job:
            del self.queue[job.id]
        self.metrics.set(m.STORE_PENDING_WRITES, len(self.queue))
        self.progress.set()

    # Claiming

    async def claim(self, jobs: list[Job]) -> list[Job]:
        """Claim these persisted jobs in the store for this pod, from the owner each one has.
        Returns the ones we won, as the store has them. Used before a takeover or hand-off."""
        by_owner: dict[Owner, list[UUID]] = defaultdict(list)
        for job in jobs:
            if job.owner_member is not None and job.owner_incarnation is not None:
                by_owner[(job.owner_member, job.owner_incarnation)].append(job.id)
        won: list[Job] = []
        for owner, job_ids in by_owner.items():
            try:
                claimed = await self.store.claim(
                    from_owners={owner},
                    to_owner=self.my_owner(),
                    limit=len(job_ids),
                    job_ids=job_ids,
                )
            except Exception as e:
                # The recovery loop claims them once the store is back.
                log.warning("can't claim %d job(s) of %s in the store: %s", len(job_ids), owner, e)
                continue
            won += self.claimed(claimed)
        return won

    def claimed(self, jobs: list[Job]) -> list[Job]:
        for job in jobs:
            self.confirmed[job.id] = job.version
        self.metrics.inc(m.STORE_CLAIMED, len(jobs))
        return jobs

    def my_owner(self) -> Owner:
        me = self.membership.me
        return (me.member_id, me.incarnation)

    def live_owners(self) -> set[Owner]:
        """Us, and every member that isn't dead or gone and whose incarnation we know."""
        owners = {self.my_owner()}
        for member, state in self.membership.view().members.values():
            if state in (MemberState.DEAD, MemberState.LEFT):
                continue
            if member.incarnation != UNKNOWN_INCARNATION:
                owners.add((member.member_id, member.incarnation))
        return owners

    async def recover(self, cold: bool) -> None:
        """Claim the jobs of owners that are gone. On a cold start that's every orphaned owner;
        later only the ones orphaned in two rounds in a row, which gives a DURABLE job's backup
        and membership time to act first."""
        total = 0
        try:
            orphans = await self.store.orphan_owners(self.live_owners())
            owners = orphans if cold else orphans & self.orphans
            self.orphans = orphans
            while owners:
                jobs = await self.store.claim(
                    from_owners=owners,
                    to_owner=self.my_owner(),
                    limit=self.settings.store_claim_batch,
                )
                if not jobs:
                    break
                total += len(self.claimed(jobs))
                await self.replication.take_over(jobs, "claimed", claimed=True)
        except Exception as e:
            log.warning("can't recover jobs from the store: %s", e)
        if total:
            log.info("claimed %d job(s) of owners that are gone", total)

    async def recover_round(self) -> None:
        await self.recover(cold=False)

    # Cleaning up and health

    async def clean_up(self) -> None:
        """Delete finished jobs whose retention has run out."""
        now = self.clock.now()
        while await self.store.delete_finished(now, CLEANUP_BATCH) == CLEANUP_BATCH:
            pass

    async def check_health(self) -> None:
        try:
            up = (await self.store.health()).ok
        except Exception:
            up = False
        self.metrics.set(m.STORE_UP, 1 if up else 0)
        self.up = up
        if up:
            await self.refresh_app()

    async def refresh_app(self) -> None:
        """Renew our app_name record (at most every APP_REFRESH). If another application has
        replaced it, stop accepting persisted jobs."""
        now = self.clock.now()
        if self.app is None or self.app_clash is not None:
            return
        if self.app_checked is not None and now - self.app_checked < APP_REFRESH:
            return
        try:
            kept = await self.store.claim_app(self.app, False, self.settings.app_stale_after, now)
        except Exception as e:
            log.warning("can't renew the app_name record in the store: %s", e)
            return
        self.app_checked = now
        if kept.fingerprint != self.app.fingerprint:
            self.app_clash = (
                f'app_name "{self.app.app_name}" is now used by another application '
                f"({kept.description})"
            )
            log.error(
                "%s; persisted jobs are refused from now on. Choose a different app_name.",
                self.app_clash,
            )
