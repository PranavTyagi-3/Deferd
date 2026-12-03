"""The backup side: copies we hold for other owners, and when to take a job over.

A copy only changes to a newer version (see jobs.job.newer), so duplicate, late and reordered
messages are ignored. Removed jobs are remembered for a while (tombstones), so a late message
can't bring them back: a completed job never comes back; a job removed for another reason
(taken over, handed off, released) comes back only with a newer version.

Each copy has a check time: when something should have happened by.

    pending: due_at + takeover_delay      (no STARTED by then?)
    running: lease end + takeover_delay   (no RETRY or COMPLETED by then?)

When a check time passes, we ask the owner (STATUS_QUERY) and act on the answer (`decide`).
If membership says the owner failed, restarted or left, replication takes over at once without
asking. Taking over sooner means faster recovery but more duplicate runs; waiting longer means
fewer duplicates but later jobs.

When a job has several backups, the rank-0 backup takes over at once; a backup of rank N waits
N * takeover_stagger first, and does nothing if a TAKEOVER from another backup removed its copy
meanwhile.
"""

import asyncio
import heapq
import itertools
import logging
from collections import deque
from datetime import datetime, timedelta
from uuid import UUID

from deferd.clock import sleep_or_wake
from deferd.cluster.member import UNKNOWN_INCARNATION
from deferd.cluster.membership import MemberState
from deferd.cluster.network.base import TransportError
from deferd.jobs.job import Job, JobState, is_final, newer
from deferd.jobs.payload import encode_payload
from deferd.replication.messages import StatusQuery, StatusReply, batches, job_bytes

log = logging.getLogger("deferd.replication.backup")

Owner = tuple[str, UUID]  # (member_id, incarnation)


def lease_end(job: Job) -> datetime:
    """When a running attempt times out: its start time plus the job's timeout."""
    return job.updated_at + job.timeout


class Copy:
    def __init__(
        self, job: Job, owner: Owner, lease_until=None, store_id=None, rank: int = 0
    ) -> None:
        self.job = job
        self.size = 0  # bytes counted for this copy in BackupStore.bytes
        self.rank = rank  # 0 takes over first
        self.owner = owner
        self.lease_until: datetime | None = lease_until
        self.store_id: UUID | None = store_id  # the STORE that placed it here, for DISCARD
        self.check_at: datetime | None = None
        self.stamp = 0  # matches the live heap entry; changes on every reschedule
        self.no_reply_since: datetime | None = None  # first unanswered STATUS_QUERY

    def expected_by(self) -> datetime:
        """When the owner's next message about this job is due."""
        if self.job.state == JobState.RUNNING:
            return self.lease_until if self.lease_until is not None else lease_end(self.job)
        return self.job.due_at


class BackupStore:
    def __init__(
        self,
        clock,
        takeover_delay: timedelta,
        min_grace: timedelta,
        tombstone_ttl: timedelta,
        overhead_bytes: int = 0,
    ):
        self.clock = clock
        self.takeover_delay = takeover_delay
        self.min_grace = min_grace  # never check a fresh copy sooner than this
        self.tombstone_ttl = tombstone_ttl
        self.copies: dict[UUID, Copy] = {}
        # Bytes of all copies: payload + overhead_bytes each. Changes only in apply and remove.
        self.overhead_bytes = overhead_bytes
        self.bytes = 0
        self.heap: list[tuple[datetime, int, UUID]] = []  # (check_at, stamp, job_id)
        self.stamps = itertools.count(1)
        # job_id -> (expiry, version). Version None: it completed, never accept it again.
        self.tombstones: dict[UUID, tuple[datetime, int | None]] = {}
        self.tombstone_order: deque[tuple[datetime, UUID]] = deque()

    def __len__(self) -> int:
        return len(self.copies)

    def __contains__(self, job_id) -> bool:
        return job_id in self.copies

    def get(self, job_id: UUID) -> Copy | None:
        return self.copies.get(job_id)

    def all(self) -> list[Copy]:
        return list(self.copies.values())

    def jobs_by_owner(self) -> dict[str, list[UUID]]:
        """The jobs we back, by owner member_id."""
        owners: dict[str, list[UUID]] = {}
        for copy in self.copies.values():
            owners.setdefault(copy.owner[0], []).append(copy.job.id)
        return owners

    def is_gone(self, job_id: UUID) -> bool:
        self._prune()
        return job_id in self.tombstones

    def is_finished(self, job_id: UUID) -> bool:
        """Did this job reach a final state recently (its tombstone blocks every version)?"""
        self._prune()
        entry = self.tombstones.get(job_id)
        return entry is not None and entry[1] is None

    def _blocked(self, job: Job) -> bool:
        self._prune()
        entry = self.tombstones.get(job.id)
        return entry is not None and (entry[1] is None or job.version <= entry[1])

    # Changes from the owner

    def apply(
        self, owner: Owner, job: Job, store: bool, lease_until=None, store_id=None, rank: int = 0
    ) -> str:
        """Apply a snapshot from `owner`: a STORE (store=True), STARTED, RETRY, or a snapshot
        in a STATUS_REPLY. Returns what happened: "stored", "updated", "removed", "duplicate",
        "stale", "gone" or "foreign".

        Only a STORE may move a copy to a new owner (a takeover or handoff picked us as the new
        backup). A snapshot for a job we don't hold is kept: it is a full copy, and tombstones
        stop a late one from bringing back a job that already left.
        """
        if self._blocked(job):
            return "gone"
        held = self.copies.get(job.id)
        if is_final(job.state):
            if held is not None and held.owner[0] != owner[0]:
                return "foreign"
            self.remove(job.id, final=True)
            return "removed"
        if held is None:
            copy = Copy(job, owner, lease_until, store_id, rank)
            copy.size = len(encode_payload(job.payload)) + self.overhead_bytes
            self.copies[job.id] = copy
            self.bytes += copy.size
            self._schedule(copy, self._first_check(copy))
            return "stored"
        if held.owner != owner:
            if not store:
                return "foreign"  # a state change from someone who isn't the owner
            if job.version < held.job.version:
                return "stale"
            held.owner = owner
        else:
            if store:
                held.store_id = store_id  # the newest STORE placed it, whatever the version
                held.rank = rank
            if newer(held.job, job) is held.job:
                return "duplicate" if job.version == held.job.version else "stale"
        if store:
            held.store_id = store_id
            held.rank = rank
        held.job = job
        held.lease_until = lease_until
        held.no_reply_since = None
        self._schedule(held, self._first_check(held))
        return "updated"

    def complete(self, owner: str, job_id: UUID) -> None:
        """COMPLETED: delete the copy. An unknown job is still remembered as final."""
        held = self.copies.get(job_id)
        if held is not None and held.owner[0] != owner:
            return
        self.remove(job_id, final=True)

    def discard(self, owner: str, store_id: UUID, job_ids: list[UUID]) -> None:
        """DISCARD: drop the copies that STORE `store_id` placed here, and nothing newer."""
        for job_id in job_ids:
            held = self.copies.get(job_id)
            if held is not None and held.owner[0] == owner and held.store_id == store_id:
                self.remove(job_id, tombstone=False)

    # Removing copies

    def remove(self, job_id: UUID, final: bool = False, tombstone: bool = True) -> Copy | None:
        """Delete a copy. The tombstone blocks every later message for a final job, and
        snapshots no newer than the removed copy otherwise."""
        copy = self.copies.pop(job_id, None)
        if copy is not None:
            self.bytes -= copy.size
        if tombstone and (final or copy is not None):
            version = None if final or copy is None else copy.job.version
            self.add_tombstone(job_id, version)
        return copy

    def add_tombstone(self, job_id: UUID, version: int | None = None) -> None:
        expiry = self.clock.now() + self.tombstone_ttl
        self.tombstones[job_id] = (expiry, version)
        self.tombstone_order.append((expiry, job_id))
        self._prune()

    def copies_of(self, member_id: str, except_incarnation: UUID | None = None) -> list[Copy]:
        """Every copy held for `member_id` (except one incarnation's), left in place."""
        return [
            copy
            for copy in self.copies.values()
            if copy.owner[0] == member_id and copy.owner[1] != except_incarnation
        ]

    def take_owner(self, member_id: str, except_incarnation: UUID | None = None) -> list[Copy]:
        """Remove and return every copy held for `member_id` (except one incarnation's)."""
        taken = self.copies_of(member_id, except_incarnation)
        for copy in taken:
            self.remove(copy.job.id)
        return taken

    # Check times

    def next_check(self) -> datetime | None:
        while self.heap:
            at, stamp, job_id = self.heap[0]
            copy = self.copies.get(job_id)
            if copy is not None and copy.stamp == stamp:
                return at
            heapq.heappop(self.heap)  # an old entry for a rescheduled or removed copy
        return None

    def pop_due(self, now: datetime) -> list[Copy]:
        """Copies whose check time has passed. Each leaves the heap until rescheduled."""
        due = []
        while self.heap and self.heap[0][0] <= now:
            _, stamp, job_id = heapq.heappop(self.heap)
            copy = self.copies.get(job_id)
            if copy is not None and copy.stamp == stamp:
                due.append(copy)
        return due

    def reschedule(self, copy: Copy, at: datetime) -> None:
        if self.copies.get(copy.job.id) is copy:
            self._schedule(copy, at)

    def recheck_when_expected(self, copy: Copy, not_before: datetime) -> None:
        """Check again when the copy's next message is due, but not before `not_before`."""
        self.reschedule(copy, max(copy.expected_by() + self.takeover_delay, not_before))

    def _first_check(self, copy: Copy) -> datetime:
        return max(copy.expected_by() + self.takeover_delay, self.clock.now() + self.min_grace)

    def _schedule(self, copy: Copy, at: datetime) -> None:
        copy.stamp = next(self.stamps)
        copy.check_at = at
        heapq.heappush(self.heap, (at, copy.stamp, copy.job.id))

    def _prune(self) -> None:
        now = self.clock.now()
        while self.tombstone_order and self.tombstone_order[0][0] <= now:
            expiry, job_id = self.tombstone_order.popleft()
            entry = self.tombstones.get(job_id)
            if entry is not None and entry[0] == expiry:
                del self.tombstones[job_id]


# Deciding what to do with a copy whose owner is late

DELETE = "delete"
WAIT = "wait"
UPDATE = "update"
TAKE_OVER = "take_over"


def decide(
    answer: str | None,
    answer_incarnation: UUID | None,
    copy_incarnation: UUID,
    owner_state: MemberState | None,
    owner_incarnation: UUID | None,
    now: datetime,
    no_reply_since: datetime | None,
    no_reply_timeout: timedelta,
) -> tuple[str, str, datetime | None]:
    """What to do with a copy, given the owner's answer about it.

    `answer` is "completed", "released", "running", "pending", "unknown", or None when the
    owner didn't answer. `owner_state` / `owner_incarnation` are from our membership view
    (None: not in it). Returns (decision, reason, when): `when` is set for WAIT, the time to
    give up waiting for a reply.
    """
    if answer == "completed":
        return DELETE, "owner completed it", None
    if answer == "released":
        return DELETE, "owner released it", None
    if answer == "running":
        return WAIT, "running under a lease", None
    if answer == "pending":
        return UPDATE, "pending at a later time", None
    if answer == "unknown":
        if answer_incarnation != copy_incarnation:
            return TAKE_OVER, "owner restarted", None
        return TAKE_OVER, "owner lost the job", None

    # No answer.
    restarted = owner_incarnation not in (None, UNKNOWN_INCARNATION, copy_incarnation)
    if owner_state is None or owner_state in (MemberState.DEAD, MemberState.LEFT) or restarted:
        return TAKE_OVER, "owner gone", None
    give_up_at = (no_reply_since or now) + no_reply_timeout
    if now >= give_up_at:
        return TAKE_OVER, "no reply", None
    return WAIT, "no reply yet", give_up_at


def answers(reply: StatusReply) -> dict[UUID, tuple[str, Job | None]]:
    """The owner's answer for each job in a STATUS_REPLY: (answer, snapshot or None).

    Built once per reply: looking each copy up in the reply's lists made a 500-job query cost
    250,000 comparisons.
    """
    rows: dict[UUID, tuple[str, Job | None]] = {}
    for job_id in reply.unknown:
        rows[job_id] = ("unknown", None)
    for job_id in reply.released:
        rows[job_id] = ("released", None)
    for job_id in reply.completed:
        rows[job_id] = ("completed", None)
    for job in reply.jobs:  # a snapshot wins over a bare id
        rows[job.id] = ("running" if job.state == JobState.RUNNING else "pending", job)
    return rows


class TakeoverWatcher:
    """Waits for copies' check times, asks their owners, and acts on the answers."""

    def __init__(self, replication) -> None:
        self.rep = replication
        self.store: BackupStore = replication.backups
        self.wake = asyncio.Event()
        self.sleeping_until: datetime | None = None
        self.asking: set[UUID] = set()  # jobs with a STATUS_QUERY in flight

    def check_by(self, at: datetime) -> None:
        """A copy's check time was set; wake the loop if it is sleeping past it."""
        if self.sleeping_until is None or at < self.sleeping_until:
            self.wake.set()

    async def run(self) -> None:
        clock = self.rep.clock
        while True:
            next_check = self.store.next_check()
            now = clock.now()
            if next_check is None or next_check > now:
                self.sleeping_until = next_check
                if next_check is None:
                    await self.wake.wait()
                else:
                    await sleep_or_wake(clock, next_check, self.wake)
                self.wake.clear()
                self.sleeping_until = None
                continue
            by_owner: dict[str, list[Copy]] = {}
            for copy in self.store.pop_due(now):
                if copy.job.id not in self.asking:
                    by_owner.setdefault(copy.owner[0], []).append(copy)
            for owner, copies in by_owner.items():
                # The reply carries a snapshot per job, so keep each query within a message.
                for chunk in batches(
                    copies, lambda c: job_bytes(c.job), self.rep.settings.push_batch
                ):
                    self.asking.update(c.job.id for c in chunk)
                    self.rep.spawn(self._ask(owner, chunk))

    async def _ask(self, owner: str, copies: list[Copy]) -> None:
        stamps = {copy.job.id: copy.stamp for copy in copies}
        try:
            reply = None
            try:
                query = StatusQuery(list(stamps))
                answer = await self.rep.transport.request(
                    owner, query, self.rep.settings.request_timeout
                )
                if isinstance(answer, StatusReply):
                    reply = answer
            except TransportError as e:
                log.debug("status query to %s failed: %s", owner, e)
            self._act(owner, copies, stamps, reply)
        finally:
            self.asking.difference_update(stamps)

    def _act(self, owner: str, copies: list[Copy], stamps: dict, reply: StatusReply | None) -> None:
        settings = self.rep.settings
        now = self.rep.clock.now()
        entry = self.rep.membership.view().members.get(owner)
        owner_state = None if entry is None else entry[1]
        owner_incarnation = None if entry is None else entry[0].incarnation
        rows = {} if reply is None else answers(reply)
        take_over: dict[str, list[Copy]] = {}

        for copy in copies:
            if self.store.get(copy.job.id) is not copy or copy.stamp != stamps[copy.job.id]:
                continue  # the owner updated it while we were asking
            answer, snapshot = rows.get(copy.job.id, (None, None))
            if answer is None:
                if copy.no_reply_since is None:
                    copy.no_reply_since = now
            else:
                copy.no_reply_since = None
            decision, reason, give_up_at = decide(
                answer,
                None if reply is None else reply.incarnation,
                copy.owner[1],
                owner_state,
                owner_incarnation,
                now,
                copy.no_reply_since,
                settings.no_reply_timeout,
            )
            retry_at = now + settings.query_retry

            if decision == DELETE:
                self.store.remove(copy.job.id, final=answer == "completed")
            elif snapshot is not None:
                # WAIT (running) or UPDATE (pending): take the owner's snapshot, then check
                # again when its next message is due, but never sooner than query_retry.
                lease = lease_end(snapshot) if answer == "running" else None
                self.store.apply(copy.owner, snapshot, store=False, lease_until=lease)
                held = self.store.get(copy.job.id)
                if held is not None:
                    self.store.recheck_when_expected(held, not_before=retry_at)
                    self.check_by(held.check_at)  # type: ignore[arg-type]
            elif decision == WAIT:
                until = give_up_at if give_up_at is not None else retry_at
                self.store.reschedule(copy, max(min(until, retry_at), now))
                self.check_by(copy.check_at)  # type: ignore[arg-type]
            elif decision == TAKE_OVER:
                if reason == "owner lost the job":
                    log.error(
                        "owner %s (same incarnation) doesn't know job %s: a bug or a lost "
                        "message; taking it over",
                        owner,
                        copy.job.id,
                    )
                take_over.setdefault(reason, []).append(copy)

        for reason, taken in take_over.items():
            log.warning("taking over %d job(s) from %s: %s", len(taken), owner, reason)
            self.rep.take_over_copies(taken, reason)
