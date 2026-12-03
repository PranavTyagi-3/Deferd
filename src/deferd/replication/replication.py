"""Replication for one pod: keeps a backup copy of each REPLICATED job on another pod, and
takes jobs over when their owner dies.

The pieces:

    owner.py    Replicator: STORE at schedule() time, then push every state change to the
                backup; answers STATUS_QUERY. Rereplicator: new backups for jobs that lost one.
    backup.py   BackupStore: copies we hold for others. TakeoverWatcher: asks late owners
                and takes over when they're gone.
    handoff.py  graceful shutdown.

This class wires them together: it is the engine's `copies` (on_new / on_change), routes
incoming messages, and reacts to membership events:

    an owner FAILED, RESTARTED or LEFT    -> take over its jobs at once
    a backup FAILED, RESTARTED, LEFT or
      is LEAVING                          -> find new backups for our jobs it held
    a pod JOINED again after FAILED       -> discard stale copies there, repeat our TAKEOVER

Messages from an incarnation that membership reported as replaced are ignored. Handlers only
touch memory and return quickly; slow work (adopting thousands of jobs) runs in tasks.
"""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable
from datetime import datetime
from uuid import UUID

from deferd import memory
from deferd import metrics as m
from deferd.clock import Clock
from deferd.cluster.membership import EventKind, Membership, MembershipEvent, MemberState
from deferd.cluster.network.base import Sender, Transport, TransportError
from deferd.config import Settings
from deferd.jobs.job import Job, is_final
from deferd.jobs.payload import encode_payload
from deferd.metrics import Metrics
from deferd.replication.backup import BackupStore, Copy, TakeoverWatcher
from deferd.replication.handoff import HandoffReport, hand_off
from deferd.replication.messages import (
    Ack,
    Completed,
    Discard,
    Handoff,
    ReleaseBackup,
    Retry,
    Started,
    StatusQuery,
    Store,
    Takeover,
    WhoOwns,
    WhoOwnsReply,
)
from deferd.replication.owner import Replicator, Rereplicator, snapshot

log = logging.getLogger("deferd.replication")

# After these, the old owner can't still hold the job (it restarted or left), so there's no
# need to remind it of the takeover if it shows up again.
OWNER_GONE_FOR_GOOD = {"handoff", "restarted", "owner restarted", "left"}


class Replication:
    def __init__(
        self,
        membership: Membership,
        transport: Transport,
        engine,
        clock: Clock,
        rng: random.Random,
        settings: Settings,
        metrics: Metrics | None = None,
    ) -> None:
        self.membership = membership
        self.transport = transport
        self.engine = engine
        self.clock = clock
        self.rng = rng
        self.settings = settings
        self.metrics = metrics or Metrics()

        self.backups = BackupStore(
            clock,
            settings.takeover_delay,
            settings.min_grace,
            settings.tombstone_ttl,
            settings.backup_overhead_bytes,
        )
        self.memory = memory.MemoryWatch(clock, settings.memory_high_water)
        # None means automatic: a share of the container memory limit, if there is one
        self.max_backup_bytes = memory.default_backup_bytes(memory.container_limit())
        if settings.max_backup_bytes is not None:
            self.max_backup_bytes = settings.max_backup_bytes
        self.replicator = Replicator(self)
        self.rereplicator = Rereplicator(self)
        self.watcher = TakeoverWatcher(self)

        self.retired: set[tuple[str, UUID]] = set()  # (member_id, incarnation) replaced
        # Jobs we took over from a pod declared FAILED, per pod. If it was only cut off (a
        # partition, a freeze) it still thinks it owns them; when it's back, we repeat the
        # TAKEOVER so it lets go.
        self.taken_from: dict[str, set[UUID]] = {}
        self.tasks: set[asyncio.Task] = set()
        self.running = False
        self.subscribed = False
        self.handing_off = False
        self.taking_over: set[UUID] = set()  # jobs whose copies are being taken over here
        # With a store: claims persisted jobs in it and returns the ones that are ours now.
        self.claim: Callable[[list[Job]], Awaitable[list[Job]]] | None = None

    # Inspection

    def backup_of(self, job_id: UUID) -> str | None:
        """The rank-0 backup of our job, if it has one."""
        backups = self.replicator.backups_of(job_id)
        return backups[0] if backups else None

    def backups_of(self, job_id: UUID) -> list[str]:
        return self.replicator.backups_of(job_id)

    @property
    def under_replicated(self) -> int:
        return len(self.rereplicator.under)

    @property
    def leaving(self) -> bool:
        return self.handing_off or self.membership.leaving

    def pending_pushes(self) -> int:
        """State changes of our jobs not yet acknowledged by their backups."""
        return self.replicator.queued()

    # Lifecycle

    async def start(self) -> None:
        if self.running:
            return
        self.running = True
        if not self.subscribed:
            self.subscribed = True
            handlers = {
                Store: self.on_store,
                Discard: self.on_discard,
                Started: self.on_started,
                Retry: self.on_retry,
                Completed: self.on_completed,
                StatusQuery: self.on_status_query,
                ReleaseBackup: self.on_release_backup,
                Takeover: self.on_takeover,
                Handoff: self.on_handoff,
                WhoOwns: self.on_who_owns,
            }
            for message_type, handler in handlers.items():
                self.transport.subscribe(message_type, handler)
            self.membership.subscribe(self.on_membership_event)
        self.spawn(self.watcher.run())
        self.spawn(self.rereplicator.run())

    async def stop(self) -> None:
        self.running = False
        await self.replicator.stop()
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.tasks.clear()

    def spawn(self, coro) -> asyncio.Task:
        task = asyncio.get_running_loop().create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.error("replication task failed", exc_info=task.exception())

    # Called by the engine

    async def on_new(self, job: Job) -> None:
        """Return once the job has its backup copy (at once for MEMORY jobs).
        Raises DurabilityNotSatisfied if no pod acknowledged it."""
        if job.durability.replicas > 0:
            await self.replicator.store(job)

    def on_change(self, job: Job) -> None:
        """A state change of one of our jobs: sent to its backup in the background."""
        self.replicator.push(job)
        if is_final(job.state):
            self.rereplicator.discard([job.id])

    async def flush(self, deadline: datetime) -> bool:
        """Wait until every queued state change is acknowledged (True), or the deadline
        (False). Graceful shutdown calls this before closing connections."""
        return await self.replicator.flush(deadline)

    async def hand_off(self, deadline: datetime) -> HandoffReport:
        """Graceful shutdown, after membership announced leaving. See handoff.py."""
        self.handing_off = True
        return await hand_off(self, deadline)

    # Messages to us as a backup

    def _retired(self, sender: Sender) -> bool:
        return (sender.member_id, sender.incarnation) in self.retired

    def _apply(
        self, sender: Sender, job: Job, store: bool, lease=None, store_id=None, rank: int = 0
    ) -> None:
        if self.engine.get(job.id) is not None:
            return  # we own it now (took it over): a late message from the old owner
        owner = (sender.member_id, sender.incarnation)
        result = self.backups.apply(
            owner, job, store, lease_until=lease, store_id=store_id, rank=rank
        )
        if result in ("stored", "updated"):
            copy = self.backups.get(job.id)
            if copy is not None:
                self.watcher.check_by(copy.check_at)  # type: ignore[arg-type]

    async def on_store(self, sender: Sender, msg: Store) -> Ack:
        if self._retired(sender):
            return Ack(ok=False, reason="sender incarnation was replaced")
        if self.leaving or not self.running:
            return Ack(ok=False, reason="leaving")
        if len(self.backups) + len(msg.jobs) > self.settings.max_backup_copies:
            return Ack(ok=False, reason="backup copies full")
        # Count the incoming copies like apply() does: payload plus a fixed overhead each.
        incoming = sum(
            len(encode_payload(job.payload)) + self.settings.backup_overhead_bytes
            for job in msg.jobs
            if job.id not in self.backups
        )
        if self.backups.bytes + incoming > self.max_backup_bytes:
            return Ack(ok=False, reason="backup bytes full")
        if self.memory.is_high():
            return Ack(ok=False, reason="memory nearly full")
        for i, job in enumerate(msg.jobs):
            rank = msg.ranks[i] if msg.ranks else 0
            self._apply(sender, job, store=True, store_id=msg.store_id, rank=rank)
        self.metrics.set(m.BACKUP_BYTES, self.backups.bytes)
        return Ack()

    async def on_discard(self, sender: Sender, msg: Discard) -> Ack:
        if not self._retired(sender):
            self.backups.discard(sender.member_id, msg.store_id, msg.job_ids)
            self.metrics.set(m.BACKUP_BYTES, self.backups.bytes)
        return Ack()

    async def on_started(self, sender: Sender, msg: Started) -> Ack:
        if self._retired(sender):
            return Ack(ok=False, reason="sender incarnation was replaced")
        for job, lease in zip(msg.jobs, msg.leases, strict=True):
            self._apply(sender, job, store=False, lease=lease)
        return Ack()

    async def on_retry(self, sender: Sender, msg: Retry) -> Ack:
        if self._retired(sender):
            return Ack(ok=False, reason="sender incarnation was replaced")
        for job in msg.jobs:
            self._apply(sender, job, store=False)
        return Ack()

    async def on_completed(self, sender: Sender, msg: Completed) -> Ack:
        if not self._retired(sender):
            for job_id in msg.job_ids:
                self.backups.complete(sender.member_id, job_id)
            self.metrics.set(m.BACKUP_BYTES, self.backups.bytes)
        return Ack()

    # Messages to us as an owner

    async def on_status_query(self, sender: Sender, msg: StatusQuery):
        return self.replicator.status(sender, msg.job_ids)

    async def on_release_backup(self, sender: Sender, msg: ReleaseBackup) -> Ack:
        if not self._retired(sender):
            released = self.replicator.release_backup(sender.member_id, msg.job_ids)
            self.rereplicator.mark(released)
        return Ack()

    async def on_takeover(self, sender: Sender, msg: Takeover) -> None:
        if self._retired(sender):
            return None
        mine_ids: list[UUID] = []
        mine_versions: list[int] = []
        for job_id, version in zip(msg.job_ids, msg.versions, strict=True):
            # Another pod owns it now with a newer version: stop owning our older one. Two
            # backups that both took it over (the first TAKEOVER was lost) have the same
            # version: the one with the lower member id keeps it, and tells the other.
            if self._other_owns(sender.member_id, job_id, version):
                mine_ids.append(job_id)
                mine_versions.append(version)
            # A copy we hold for some other owner is out of date now.
            copy = self.backups.get(job_id)
            if (
                copy is not None
                and copy.owner[0] != sender.member_id
                and copy.job.version < version
            ):
                self.backups.remove(job_id)
        if mine_ids:
            self.spawn(self._send_takeover(mine_ids, mine_versions, only=sender.member_id))
        return None

    def _other_owns(self, other: str, job_id: UUID, version: int) -> bool:
        """`other` owns job_id at `version` now: stop owning our copy if it's older. Returns True
        when we keep it instead (same version, and our member id is lower), so the caller can
        tell `other` with a TAKEOVER."""
        mine = self.engine.get(job_id)
        if mine is None or is_final(mine.state):
            return False
        if mine.version == version and other > self.membership.me.member_id:
            return True
        if mine.version <= version and self.engine.release(job_id) is not None:
            log.warning("%s took over job %s; no longer owning it", other, job_id)
            self.replicator.forget([job_id], discard_copy=True)
            self.rereplicator.discard([job_id])
        return False

    async def on_who_owns(self, sender: Sender, msg: WhoOwns) -> WhoOwnsReply:
        reply = WhoOwnsReply()
        for job_id in msg.job_ids:
            job = self.engine.get(job_id)
            if job is not None and not is_final(job.state):
                reply.job_ids.append(job_id)
                reply.versions.append(job.version)
            elif self.backups.is_finished(job_id):
                reply.finished.append(job_id)  # another pod ran it while we were frozen
        return reply

    async def check_after_freeze(self, job_ids: list[UUID]) -> None:
        """We were frozen long enough to be declared dead. Ask every other pod which of our jobs
        it owns now or knows are finished, and let go of those, before the engine starts any.
        A pod that doesn't answer in time (or is too old to know the question) tells us
        nothing."""
        me = self.membership.me.member_id
        peers = [
            member_id
            for member_id, (_, state) in self.membership.view().members.items()
            if member_id != me and state is not MemberState.LEFT
        ]
        if not job_ids or not peers:
            return
        batch_size = self.settings.handoff_batch
        chunks = [job_ids[i : i + batch_size] for i in range(0, len(job_ids), batch_size)]

        async def ask(peer: str, chunk: list[UUID]) -> None:
            try:
                reply = await self.transport.request(
                    peer, WhoOwns(chunk), self.settings.request_timeout
                )
            except TransportError as e:
                log.debug("asking %s about jobs after a freeze failed: %s", peer, e)
                return
            if not isinstance(reply, WhoOwnsReply):
                return
            keep_ids = []
            keep_versions = []
            for job_id, version in zip(reply.job_ids, reply.versions, strict=True):
                if self._other_owns(peer, job_id, version):
                    keep_ids.append(job_id)
                    keep_versions.append(version)
            if keep_ids:
                self.spawn(self._send_takeover(keep_ids, keep_versions, only=peer))
            for job_id in reply.finished:
                if self.engine.release(job_id) is not None:
                    log.warning("job %s was finished by another pod; no longer owning it", job_id)
                    self.replicator.forget([job_id], discard_copy=True)
                    self.rereplicator.discard([job_id])

        before = len(job_ids)
        await asyncio.gather(*(ask(peer, chunk) for peer in peers for chunk in chunks))
        lost = sum(1 for job_id in job_ids if self.engine.get(job_id) is None)
        log.info("after the freeze: %d of %d job(s) were taken over by other pods", lost, before)

    async def on_handoff(self, sender: Sender, msg: Handoff) -> Ack:
        if self._retired(sender):
            return Ack(ok=False, reason="sender incarnation was replaced")
        if self.leaving or not self.running:
            return Ack(ok=False, reason="leaving")
        for job in msg.jobs:
            self.backups.remove(job.id)  # if we held it as a backup: we own it now
        self.spawn(self.take_over(list(msg.jobs), "handoff"))
        return Ack()

    # Membership

    def on_membership_event(self, event: MembershipEvent) -> None:
        if not self.running:
            return
        member_id = event.member.member_id
        if member_id == self.membership.me.member_id:
            return
        kind = event.kind
        if kind in (EventKind.FAILED, EventKind.LEFT):
            self._backup_lost(member_id, may_return=kind is EventKind.FAILED)
            if kind is EventKind.LEFT:
                self.replicator.stale.pop(member_id, None)
                self.taken_from.pop(member_id, None)
            self.take_over_copies(self.backups.copies_of(member_id), str(kind))
        elif kind is EventKind.RESTARTED:
            if event.previous is not None:
                self.retired.add((member_id, event.previous.incarnation))
            self._backup_lost(member_id)
            self.replicator.stale.pop(member_id, None)  # its old copies died with its memory
            self.taken_from.pop(member_id, None)
            copies = self.backups.copies_of(member_id, except_incarnation=event.member.incarnation)
            self.take_over_copies(copies, "restarted")
        elif kind is EventKind.LEAVING:
            self._backup_lost(member_id, release=True)
        elif kind is EventKind.JOINED:
            # Back after being declared FAILED (it was frozen, not dead): drop the copies it
            # still holds of jobs that have a new backup by now.
            stale = self.replicator.discard_stale(member_id)
            if stale:
                log.info("%s is back; discarding %d stale copies there", member_id, stale)
            self._remind_takeover(member_id)
            self.rereplicator.wake()

    def _backup_lost(self, member_id: str, may_return: bool = False, release: bool = False) -> None:
        lost = self.replicator.backup_lost(member_id, may_return=may_return, release=release)
        if lost:
            log.info("%d job(s) lost their backup %s; re-replicating", len(lost), member_id)
            self.rereplicator.mark(lost)

    # Taking over

    def promote(self, jobs: list[Job], reason: str) -> None:
        """Take these jobs over, in the background."""
        self.spawn(self.take_over(jobs, reason))

    def take_over_copies(self, copies: list[Copy], reason: str) -> None:
        """Take over the jobs of these copies. Rank 0 goes at once; a copy of rank N waits
        N * takeover_stagger, and is skipped if another backup took the job over meanwhile
        (its TAKEOVER removes our copy)."""
        now = [copy for copy in copies if copy.job.id not in self.taking_over]
        self.taking_over.update(copy.job.id for copy in now)
        first = [copy for copy in now if copy.rank == 0]
        for copy in first:
            self.backups.remove(copy.job.id)
        if first:
            self.promote([copy.job for copy in first], reason)
        for copy in now:
            if copy.rank > 0:
                self.spawn(self._take_over_later(copy, reason))
        self.taking_over.difference_update(copy.job.id for copy in first)

    async def _take_over_later(self, copy: Copy, reason: str) -> None:
        job_id = copy.job.id
        owner = copy.owner
        try:
            delay = copy.rank * self.settings.takeover_stagger
            await self.clock.sleep_until(self.clock.now() + delay)
            if self.backups.get(job_id) is copy and copy.owner == owner:
                self.backups.remove(job_id)
                self.promote([copy.job], reason)
        finally:
            self.taking_over.discard(job_id)

    async def take_over(self, jobs: list[Job], reason: str, claimed: bool = False) -> None:
        """Become the owner: adopt into the engine, find new backups, tell everyone.

        Persisted jobs are claimed in the store first, and only the ones we win are adopted
        (the store's claim already raised their version). `claimed`: the caller did that."""
        me = self.membership.me
        now = self.clock.now()
        claimed_ids = {job.id for job in jobs} if claimed else set()
        if self.claim is not None and not claimed:
            persisted = [job for job in jobs if job.durability.needs_store]
            won = {job.id: job for job in await self.claim(persisted)} if persisted else {}
            others = [job for job in jobs if not job.durability.needs_store]
            for job in persisted:
                if job.id not in won:
                    log.info("job %s is owned by another pod; not taking it over", job.id)
            jobs = others + list(won.values())
            claimed_ids = set(won)
        ids = []
        versions = []
        need_backup = []
        for job in jobs:
            if is_final(job.state):
                continue
            adopted = snapshot(job)
            if job.id not in claimed_ids:
                adopted.version += 1  # newer than anything the old owner sent
            adopted.updated_at = now
            adopted.owner_member = me.member_id
            adopted.owner_incarnation = me.incarnation
            await self.engine.adopt(adopted)
            ids.append(adopted.id)
            versions.append(adopted.version)
            backups = self.replicator.backups.get(adopted.id, {})
            if len(backups) < adopted.durability.replicas:
                need_backup.append(adopted.id)
        if not ids:
            return
        if reason not in OWNER_GONE_FOR_GOOD:
            for job in jobs:
                if job.owner_member is not None and job.owner_member != me.member_id:
                    self.taken_from.setdefault(job.owner_member, set()).add(job.id)
        self.rereplicator.mark(need_backup)
        if reason != "handoff":
            self.metrics.inc(m.TAKEOVERS, len(ids), {"reason": reason})
        log.info("now owning %d job(s) (%s)", len(ids), reason)
        await self._send_takeover(ids, versions)

    def _remind_takeover(self, member_id: str) -> None:
        """`member_id` is back after we took jobs over from it: repeat the TAKEOVER, with
        current versions, for the ones we still own."""
        ids = []
        versions = []
        for job_id in sorted(self.taken_from.pop(member_id, set())):
            job = self.engine.get(job_id)
            if job is not None and not is_final(job.state):
                ids.append(job_id)
                versions.append(job.version)
        if ids:
            log.info("%s is back; repeating the TAKEOVER of %d job(s)", member_id, len(ids))
            self.spawn(self._send_takeover(ids, versions, only=member_id))

    async def _send_takeover(
        self, ids: list[UUID], versions: list[int], only: str | None = None
    ) -> None:
        size = self.settings.handoff_batch
        targets = [only] if only is not None else sorted(self.membership.view().members)
        for member_id in targets:
            for start in range(0, len(ids), size):
                msg = Takeover(ids[start : start + size], versions[start : start + size])
                try:
                    await self.transport.send(member_id, msg)
                except TransportError:
                    break  # informational only
