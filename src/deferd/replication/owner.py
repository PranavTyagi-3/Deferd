"""The owner side: getting a backup copy of each job, and keeping it up to date.

- store(job): the commit point for REPLICATED jobs. Send STORE to as many backups as the job
  wants (`replicas`), trying more candidates if fewer than `min_replicas` acknowledge; if still
  too few do, schedule() fails with DurabilityNotSatisfied.
- push(job): every later state change is sent in the background, so the engine never waits on
  the network. Each backup has a queue holding only the latest state per job, drained in
  batches by one task that retries with backoff until the backup acknowledges.
- status(...): answers a backup's STATUS_QUERY.
- When a backup is lost, its jobs go to Rereplicator, which finds them a new backup.

`backups` maps each of our jobs to its backups: member -> rank. Rank 0 takes over first, rank
N waits N staggers. A job with fewer backups than it wants is under-replicated.
"""

import asyncio
import copy
import itertools
import logging
from collections import Counter, deque
from datetime import datetime, timedelta
from uuid import UUID

from deferd import metrics as m
from deferd.clock import sleep_or_wake
from deferd.cluster.member import Member
from deferd.cluster.membership import MemberState
from deferd.cluster.network.base import Sender, TransportError
from deferd.errors import DurabilityNotSatisfied
from deferd.jobs.job import Job, JobState, is_final
from deferd.replication.backup import lease_end
from deferd.replication.messages import (
    Ack,
    Completed,
    Discard,
    Retry,
    Started,
    StatusReply,
    Store,
    batches,
    job_bytes,
)
from deferd.replication.placement import choose_backups, same_node

log = logging.getLogger("deferd.replication.owner")

DISCARD_ATTEMPTS = 8


def snapshot(job: Job) -> Job:
    """A copy the engine can't change under us. The payload is never changed, so it's shared."""
    return copy.copy(job)


class Done:
    """A final state waiting to be sent as COMPLETED."""

    def __init__(self, job: Job) -> None:
        self.job_id = job.id
        self.version = job.version
        self.state = job.state


class PushQueue:
    """State changes waiting to be sent to one backup: the latest per job, oldest first."""

    def __init__(self) -> None:
        self.pending: dict[UUID, Job | Done] = {}
        self.wake = asyncio.Event()
        self.task: asyncio.Task | None = None


class Replicator:
    def __init__(self, replication) -> None:
        self.rep = replication
        self.backups: dict[UUID, dict[str, int]] = {}  # our job -> {backup member: rank}
        self.by_backup: dict[str, set[UUID]] = {}  # member -> our jobs it holds
        self.queues: dict[str, PushQueue] = {}
        self.in_flight: dict[UUID, set[str]] = {}  # job -> members its STORE is on the way to
        self.storing: Counter[str] = Counter()  # jobs in unacknowledged STOREs, per member
        # (our job, backup member) -> the STORE that placed that copy
        self.placed_by: dict[tuple[UUID, str], UUID] = {}
        # Backups declared FAILED may only have been frozen and come back with their copies.
        # Remember those copies (member -> STORE id -> jobs) to DISCARD them if it does.
        self.stale: dict[str, dict[UUID, set[UUID]]] = {}
        # Jobs that recently finished ("completed", with the Done) or left us ("released").
        self.gone: dict[UUID, tuple[str, datetime, Done | None]] = {}
        self.gone_order: deque[tuple[datetime, UUID]] = deque()
        self.progress = asyncio.Event()  # set whenever the push queues may have shrunk

    # Who backs what

    def backups_of(self, job_id: UUID) -> list[str]:
        """The members holding a copy of our job, rank 0 first."""
        ranks = self.backups.get(job_id, {})
        return sorted(ranks, key=lambda member_id: ranks[member_id])

    def set_backup(self, job_id: UUID, member_id: str, rank: int) -> None:
        self.backups.setdefault(job_id, {})[member_id] = rank
        self.by_backup.setdefault(member_id, set()).add(job_id)

    def clear_backup(self, job_id: UUID, member_id: str) -> bool:
        """Remove one backup of a job. Returns whether it was there."""
        ranks = self.backups.get(job_id)
        if ranks is None or member_id not in ranks:
            return False
        del ranks[member_id]
        if not ranks:
            del self.backups[job_id]
        jobs = self.by_backup.get(member_id)
        if jobs is not None:
            jobs.discard(job_id)
            if not jobs:
                del self.by_backup[member_id]
        return True

    def clear_backups(self, job_id: UUID) -> list[str]:
        """Remove all backups of a job. Returns their members."""
        members = self.backups_of(job_id)
        for member_id in members:
            self.clear_backup(job_id, member_id)
        return members

    def next_rank(self, job_id: UUID) -> int:
        return max(self.backups.get(job_id, {}).values(), default=-1) + 1

    def copies_on(self, member_id: str) -> int:
        """How many of our copies `member_id` holds or is being sent. Counting STOREs in
        flight spreads concurrent schedule() calls instead of all picking the same pod."""
        return len(self.by_backup.get(member_id, ())) + self.storing[member_id]

    def candidates(
        self,
        count: int,
        exclude: frozenset[str] | set[str] = frozenset(),
        avoid_nodes: frozenset[str] | set[str] = frozenset(),
    ) -> list[Member]:
        view = self.rep.membership.view()
        return choose_backups(view.me, view, count, exclude, self.copies_on, avoid_nodes)

    # The commit point

    async def store(self, job: Job) -> None:
        """Get enough backups to acknowledge a STORE of `job` (`durability.required`)."""
        rep = self.rep
        need = job.durability.replicas
        required = job.durability.required
        limit = rep.settings.max_store_candidates + need - 1
        candidates = self.candidates(len(rep.membership.view().members))[:limit]
        sent = snapshot(job)
        acked: dict[str, tuple[int, UUID]] = {}  # member -> (rank, store_id)
        # The first `need` candidates get a STORE at once, ranked in order.
        first = candidates[:need]
        for member in first:
            self.storing[member.member_id] += 1  # counted now, so concurrent calls spread out
        results = await asyncio.gather(
            *(self._store_one(member, sent, rank) for rank, member in enumerate(first))
        )
        for rank, (member, (ok, store_id)) in enumerate(zip(first, results, strict=True)):
            self._record(job, member, rank, ok, store_id, acked)
        # Too few acknowledged: try the other candidates, one at a time.
        for member in candidates[need:]:
            if len(acked) >= required:
                break
            taken = {rank for rank, _ in acked.values()}
            rank = next(r for r in itertools.count() if r not in taken)
            self.storing[member.member_id] += 1
            ok, store_id = await self._store_one(member, sent, rank)
            self._record(job, member, rank, ok, store_id, acked)

        if acked and len(acked) >= required:
            if len(acked) < need:
                rep.rereplicator.mark([job.id])
            return
        if required == 0:
            log.warning(
                "accepted job %s without a backup (min_replicas=0); placing one in the background",
                job.id,
            )
            rep.metrics.inc(m.ACCEPTED_WITHOUT_BACKUP)
            rep.rereplicator.mark([job.id])
            return
        # Not enough: undo the copies that did arrive.
        for member_id, (_, store_id) in acked.items():
            self.clear_backup(job.id, member_id)
            self.placed_by.pop((job.id, member_id), None)
            self.send_discard(member_id, [job.id], store_id)
        # If a DISCARD gets lost too, the copy asks us later and hears "released".
        self.mark_gone(job.id, "released")
        tried = ", ".join(member.member_id for member in candidates)
        if not candidates:
            detail = "no other member is alive"
        elif required > 1:
            detail = f"only {len(acked)} acknowledged (tried {tried})"
        else:
            detail = f"no backup acknowledged (tried {tried})"
        raise DurabilityNotSatisfied(
            f"job {job.id} (handler {job.handler!r}) needs {required} backup cop"
            f"{'y' if required == 1 else 'ies'} on other members, but {detail}. "
            "For a single pod or local development, use "
            'Scheduler(default_durability="memory") (or durability="memory" on the handler). '
            "deferd never downgrades silently."
        )

    async def _store_one(self, member: Member, job: Job, rank: int) -> tuple[bool, UUID]:
        """Send a one-job STORE (already counted in `storing`). Returns (ok, store_id)."""
        msg = Store([job], self._new_id(), [rank])
        try:
            ok = await self.request_ok(member.member_id, msg)
        finally:
            self._done_storing(member.member_id, 1)
        return ok, msg.store_id

    def _record(
        self,
        job: Job,
        member: Member,
        rank: int,
        ok: bool,
        store_id: UUID,
        acked: dict[str, tuple[int, UUID]],
    ) -> None:
        """Remember an acknowledged STORE; DISCARD what a failed one may have left."""
        if not ok:
            self.send_discard(member.member_id, [job.id], store_id)
            return
        acked[member.member_id] = (rank, store_id)
        self.set_backup(job.id, member.member_id, rank)
        self.placed_by[(job.id, member.member_id)] = store_id
        self._count_weak(member, 1)

    async def store_batch(self, backup: Member, jobs: list[Job], ranks: list[int]) -> bool:
        """STORE many jobs on a new backup (re-replication); ranks[i] is its rank for jobs[i].
        On success, record the new backup and send it any changes made while the STORE was on
        its way."""
        rep = self.rep
        member_id = backup.member_id
        for job in jobs:
            self.in_flight.setdefault(job.id, set()).add(member_id)
        msg = Store(jobs, self._new_id(), ranks)
        self.storing[member_id] += len(jobs)
        try:
            ok = await self.request_ok(member_id, msg)
        finally:
            self._done_storing(member_id, len(jobs))
            for job in jobs:
                members = self.in_flight.get(job.id)
                if members is not None:
                    members.discard(member_id)
                    if not members:
                        del self.in_flight[job.id]
        if not ok:
            self.send_discard(member_id, [job.id for job in jobs], msg.store_id)
            return False
        placed = 0
        for sent, rank in zip(jobs, ranks, strict=True):
            current = rep.engine.get(sent.id)
            if current is None:
                # It finished or left meanwhile. If it finished, tell the backup; if it was
                # released, the backup will ask and hear "released".
                entry = self.gone.get(sent.id)
                if entry is not None and entry[2] is not None:
                    self._enqueue(member_id, entry[2])
                continue
            if is_final(current.state):
                self._enqueue(member_id, Done(current))
                continue
            self.set_backup(sent.id, member_id, rank)
            self.placed_by[(sent.id, member_id)] = msg.store_id
            placed += 1
            if current.version != sent.version:
                self._enqueue(member_id, snapshot(current))
        self._count_weak(backup, placed)
        return True

    def _done_storing(self, member_id: str, count: int) -> None:
        self.storing[member_id] -= count
        if self.storing[member_id] <= 0:
            del self.storing[member_id]

    def _new_id(self) -> UUID:
        return UUID(int=self.rep.rng.getrandbits(128), version=4)

    def _count_weak(self, backup: Member, count: int) -> None:
        if count and same_node(self.rep.membership.me, backup):
            self.rep.metrics.inc(m.WEAKLY_PLACED, count)

    def send_discard(self, to: str, job_ids: list[UUID], store_id: UUID) -> None:
        """In the background, ask `to` to drop the copies STORE `store_id` left there.

        Used when a STORE may have arrived although its ack didn't. Safe to arrive late or
        twice: it only removes copies placed by that very STORE. If it never gets through, the
        copy asks us later and hears "released".
        """
        rep = self.rep
        msg = Discard(sorted(job_ids), store_id)

        async def send() -> None:
            for attempt in range(DISCARD_ATTEMPTS):
                if await self.request_ok(to, msg):
                    return
                state = rep.membership.view().state_of(to)
                if state is None or state in (MemberState.DEAD, MemberState.LEFT):
                    return
                delay = min(
                    rep.settings.push_backoff_base * 2**attempt, rep.settings.push_backoff_max
                )
                await rep.clock.sleep_until(rep.clock.now() + delay)

        rep.spawn(send())

    async def request_ok(self, to: str, msg) -> bool:
        """Send a request; True if it was acknowledged with ok."""
        try:
            reply = await self.rep.transport.request(to, msg, self.rep.settings.request_timeout)
        except TransportError as e:
            log.debug("%s to %s failed: %s", msg.type, to, e)
            return False
        if isinstance(reply, Ack) and not reply.ok:
            log.debug("%s refused %s: %s", to, msg.type, reply.reason)
        return isinstance(reply, Ack) and reply.ok

    # State changes

    def push(self, job: Job) -> None:
        """Queue the job's current state for each of its backups. Never blocks."""
        if job.durability.replicas == 0:
            return
        backups = self.backups_of(job.id)
        if is_final(job.state):
            self.mark_gone(job.id, "completed", Done(job))
            for backup in backups:
                self.placed_by.pop((job.id, backup), None)
        # With no backup right now, re-replication sends the newest state when it finds one.
        for backup in backups:
            self._enqueue(backup, Done(job) if is_final(job.state) else snapshot(job))

    def _enqueue(self, backup: str, entry: Job | Done) -> None:
        job_id = entry.job_id if isinstance(entry, Done) else entry.id
        queue = self.queues.get(backup)
        if queue is None:
            queue = PushQueue()
            self.queues[backup] = queue
            queue.task = self.rep.spawn(self._drain(backup, queue))
        queue.pending.pop(job_id, None)  # move it to the end: the order of the latest change
        queue.pending[job_id] = entry
        queue.wake.set()

    async def _drain(self, backup: str, queue: PushQueue) -> None:
        rep = self.rep
        failures = 0
        while True:
            if not queue.pending:
                queue.wake.clear()
                await queue.wake.wait()
                continue
            size = lambda item: 64 if isinstance(item[1], Done) else job_bytes(item[1])  # noqa: E731
            batch = next(batches(queue.pending.items(), size, rep.settings.push_batch))
            if await self._send_batch(backup, [entry for _, entry in batch]):
                failures = 0
                for job_id, entry in batch:
                    if queue.pending.get(job_id) is entry:
                        del queue.pending[job_id]
                    if isinstance(entry, Done):
                        self.clear_backup(job_id, backup)
                self.progress.set()
                continue
            failures += 1
            delay = rep.settings.push_backoff_base * 2 ** min(failures - 1, 16)
            delay = min(delay, rep.settings.push_backoff_max) * (0.5 + rep.rng.random() / 2)
            await rep.clock.sleep_until(rep.clock.now() + delay)

    async def _send_batch(self, backup: str, entries: list[Job | Done]) -> bool:
        started = [e for e in entries if isinstance(e, Job) and e.state == JobState.RUNNING]
        retried = [e for e in entries if isinstance(e, Job) and e.state != JobState.RUNNING]
        done = [e for e in entries if isinstance(e, Done)]
        messages = []
        if started:
            messages.append(Started(started, [lease_end(job) for job in started]))
        if retried:
            messages.append(Retry(retried))
        if done:
            messages.append(
                Completed(
                    [d.job_id for d in done],
                    [d.version for d in done],
                    [str(d.state) for d in done],
                )
            )
        for msg in messages:
            if not await self.request_ok(backup, msg):
                return False
        return True

    # Backups coming and going

    def backup_lost(
        self, backup: str, may_return: bool = False, release: bool = False
    ) -> set[UUID]:
        """`backup` failed, left, restarted or is leaving. Forget it as a backup (a job's other
        backups stay) and return our jobs that lost it.

        may_return: it was declared FAILED but may only have been frozen, and could come back
        with these copies. Remember them so discard_stale() can remove them then; otherwise it
        would keep copies nobody updates, and take those jobs over too if we fail later.

        release: it is leaving but still running. DISCARD the copies now: we stop updating
        them, and the leaving pod would run them again if it saw us leave before it exits. In
        Kubernetes that window is real: peers see a pod leaving (deletionTimestamp) while its
        preStop hook still delays the SIGTERM.
        """
        queue = self.queues.pop(backup, None)
        if queue is not None and queue.task is not None:
            queue.task.cancel()
        lost = set(self.by_backup.get(backup, ()))
        to_discard: dict[UUID, list[UUID]] = {}
        for job_id in lost:
            self.clear_backup(job_id, backup)
            store_id = self.placed_by.pop((job_id, backup), None)
            if store_id is None:
                continue
            if may_return:
                self.stale.setdefault(backup, {}).setdefault(store_id, set()).add(job_id)
            if release:
                to_discard.setdefault(store_id, []).append(job_id)
        for store_id, job_ids in to_discard.items():
            self.send_discard(backup, job_ids, store_id)
        self.progress.set()
        return lost

    def discard_stale(self, member_id: str) -> int:
        """`member_id` is alive again after being declared FAILED: DISCARD the copies it held
        from before (only those STOREs, so newer copies placed there since are kept)."""
        stale = self.stale.pop(member_id, {})
        for store_id, job_ids in stale.items():
            self.send_discard(member_id, list(job_ids), store_id)
        return sum(len(job_ids) for job_ids in stale.values())

    def release_backup(self, sender: str, job_ids: list[UUID]) -> set[UUID]:
        """RELEASE_BACKUP from `sender`: the jobs it backed for us that now need another backup."""
        released = {job_id for job_id in job_ids if sender in self.backups.get(job_id, {})}
        for job_id in released:
            self.clear_backup(job_id, sender)
            self.placed_by.pop((job_id, sender), None)
        queue = self.queues.get(sender)
        if queue is not None:
            for job_id in released:
                queue.pending.pop(job_id, None)
        self.progress.set()
        return released

    def forget(self, job_ids: list[UUID], discard_copy: bool = False) -> None:
        """These jobs aren't ours any more (handed off, or another pod took them over).

        discard_copy: also DISCARD our backups' copies (taken over: the new owner has its own
        backups, and ours would otherwise linger until it checks with us).
        """
        for job_id in job_ids:
            for backup in self.clear_backups(job_id):
                store_id = self.placed_by.pop((job_id, backup), None)
                if discard_copy and store_id is not None:
                    self.send_discard(backup, [job_id], store_id)
                queue = self.queues.get(backup)
                if queue is not None:
                    queue.pending.pop(job_id, None)
            self.mark_gone(job_id, "released")
        self.progress.set()

    def unforget(self, job_id: UUID, backups: dict[str, int] | None) -> None:
        """Undo forget() for a job that came back (its handoff failed)."""
        self.gone.pop(job_id, None)
        for member_id, rank in (backups or {}).items():
            self.set_backup(job_id, member_id, rank)

    def queued(self) -> int:
        """State changes not yet acknowledged by their backups."""
        return sum(len(queue.pending) for queue in self.queues.values())

    async def flush(self, deadline: datetime) -> bool:
        """Wait until every queued change is acknowledged (True) or the deadline (False).

        A backup lost meanwhile drops its queue (re-replication sends the newest state to the
        next backup), so this never waits on a pod that is gone.
        """
        clock = self.rep.clock
        while self.queued():
            if clock.now() >= deadline:
                return False
            self.progress.clear()
            await sleep_or_wake(clock, deadline, self.progress)
        return True

    async def stop(self) -> None:
        tasks = [queue.task for queue in self.queues.values() if queue.task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.queues.clear()
        self.progress.set()

    # STATUS_QUERY

    def status(self, sender: Sender, job_ids: list[UUID]) -> StatusReply:
        reply = StatusReply(self.rep.membership.me.incarnation)
        for job_id in job_ids:
            job = self.rep.engine.get(job_id)
            if job is not None and not is_final(job.state):
                holders = self.backups.get(job_id, {}).keys() | self.in_flight.get(job_id, set())
                if sender.member_id in holders:
                    reply.jobs.append(snapshot(job))
                else:
                    reply.released.append(job_id)  # the asker isn't its backup (any more)
                continue
            gone = self._gone_kind(job_id)
            if gone == "completed" or job is not None:
                reply.completed.append(job_id)
            elif gone == "released":
                reply.released.append(job_id)
            else:
                reply.unknown.append(job_id)
        return reply

    # Recently gone jobs

    def mark_gone(self, job_id: UUID, kind: str, done: Done | None = None) -> None:
        expiry = self.rep.clock.now() + self.rep.settings.tombstone_ttl
        self.gone[job_id] = (kind, expiry, done)
        self.gone_order.append((expiry, job_id))
        self._prune()

    def _gone_kind(self, job_id: UUID) -> str | None:
        self._prune()
        entry = self.gone.get(job_id)
        return None if entry is None else entry[0]

    def _prune(self) -> None:
        now = self.rep.clock.now()
        while self.gone_order and self.gone_order[0][0] <= now:
            expiry, job_id = self.gone_order.popleft()
            entry = self.gone.get(job_id)
            if entry is not None and entry[1] == expiry:
                del self.gone[job_id]


class Rereplicator:
    """Finds more backups for jobs that have fewer than they want, at a limited rate.

    Jobs land here when a backup is lost (it failed, left, restarted, is leaving, or released
    them), when we become their owner (takeover, handoff), and when schedule() got fewer
    backups than wanted. A loop adds one backup per job per round and sends STOREs in batches,
    at most `rereplication_rate` jobs per second, so recovering from a big failure doesn't
    flood the network. A job stays here until it has all its backups.

    While no pod is eligible, the jobs keep running with fewer copies: they show in the
    deferd_under_replicated_jobs gauge, and we try again every retry_interval and whenever a
    pod joins. The time each job spent below its target goes to deferd_single_copy_seconds.
    """

    def __init__(self, replication) -> None:
        self.rep = replication
        self.under: dict[
            UUID, float
        ] = {}  # job -> clock.monotonic() when it fell below its backups
        self.busy: set[UUID] = set()  # STORE in flight
        self.avoid: dict[str, datetime] = {}  # members that failed a STORE recently, until when
        self.wake_event = asyncio.Event()

    def mark(self, job_ids) -> None:
        now = self.rep.clock.monotonic()
        for job_id in job_ids:
            self.under.setdefault(job_id, now)
        self._update_gauge()
        self.wake_event.set()

    def discard(self, job_ids) -> None:
        for job_id in job_ids:
            self.under.pop(job_id, None)
        self._update_gauge()

    def wake(self) -> None:
        if self.under:
            self.wake_event.set()

    def _update_gauge(self) -> None:
        self.rep.metrics.set(m.UNDER_REPLICATED, len(self.under))

    async def run(self) -> None:
        rep = self.rep
        rate = rep.settings.rereplication_rate
        batch_size = max(1, min(rep.settings.push_batch, int(rate)))
        while True:
            todo = [job_id for job_id in self.under if job_id not in self.busy][:batch_size]
            if not todo:
                self.wake_event.clear()
                await self.wake_event.wait()
                continue
            started = rep.clock.now()
            sent = await self._place(todo)
            if sent is None:  # nowhere to put them: wait for a pod to join, or try again later
                self.wake_event.clear()
                await sleep_or_wake(
                    rep.clock, started + rep.settings.retry_interval, self.wake_event
                )
            elif sent:
                await rep.clock.sleep_until(started + timedelta(seconds=sent / rate))

    async def _place(self, todo: list[UUID]) -> int | None:
        """Place one batch. Returns how many jobs were sent, or None if no pod is eligible."""
        rep = self.rep
        replicator: Replicator = rep.replicator
        jobs = []
        for job_id in todo:
            job = rep.engine.get(job_id)
            if job is None or is_final(job.state) or job.durability.replicas == 0:
                self.under.pop(job_id, None)
            elif len(replicator.backups.get(job_id, {})) >= job.durability.replicas:
                self.under.pop(job_id, None)
            else:
                jobs.append(snapshot(job))
        self._update_gauge()
        if not jobs:
            return 0
        jobs = next(batches(jobs, job_bytes, len(jobs)))  # the rest go next round
        now = rep.clock.now()
        self.avoid = {member: until for member, until in self.avoid.items() if until > now}
        # Pick one new backup per job, on a node that holds no copy of it yet if possible.
        view = rep.membership.view()
        groups: dict[str, tuple[Member, list[Job]]] = {}
        for job in jobs:
            current = replicator.backups.get(job.id, {})
            nodes = {
                node
                for member_id in current
                if member_id in view.members
                and (node := view.members[member_id][0].node) is not None
            }
            choices = replicator.candidates(1, set(self.avoid) | set(current), nodes)
            if choices:
                groups.setdefault(choices[0].member_id, (choices[0], []))[1].append(job)
        if not groups:
            return None
        sent = 0
        for backup, group in groups.values():
            ids = [job.id for job in group]
            ranks = [replicator.next_rank(job_id) for job_id in ids]
            self.busy.update(ids)
            try:
                ok = await replicator.store_batch(backup, group, ranks)
            finally:
                self.busy.difference_update(ids)
            sent += len(group)
            if not ok:
                log.info("re-replication to %s failed; trying another member", backup.member_id)
                self.avoid[backup.member_id] = rep.clock.now() + rep.settings.retry_interval
                continue
            now_mono = rep.clock.monotonic()
            for job in group:
                if len(replicator.backups.get(job.id, {})) >= job.durability.replicas:
                    since = self.under.pop(job.id, None)
                    if since is not None:
                        rep.metrics.observe(m.SINGLE_COPY, now_mono - since)
        self._update_gauge()
        return sent
