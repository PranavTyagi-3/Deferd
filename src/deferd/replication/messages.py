"""Messages between an owner and its backups.

Owner -> backup:
    STORE      new jobs (or a new backup for existing ones), full copies, with the rank of
               the receiving backup for each (rank 0 takes over first). Acknowledged; this
               is the commit point for REPLICATED jobs.
    STARTED    an attempt is running; the lease says until when.
    RETRY      the attempt failed or was cancelled; pending again at its new due_at.
    COMPLETED  a final state was reached; delete the copy.
    DISCARD    my STORE `store_id` failed and I placed the jobs elsewhere; drop what it left.
Backup -> owner:
    STATUS_QUERY    what's the state of these jobs? Answered with STATUS_REPLY.
    RELEASE_BACKUP  I'm leaving; choose a new backup for these jobs.
Ownership changes:
    HANDOFF    leaving owner -> another pod: you own these jobs now.
    TAKEOVER   new owner -> everyone: I own these jobs now, at these versions.

Requests are answered with ACK. Every message is safe to receive twice or out of order: a copy
changes only when the incoming version is newer. State changes carry full job snapshots, so any
one message is enough to bring a copy up to date. Messages carry many jobs at once, split by
size (see batches) so they stay under the frame limit.
"""

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from deferd.cluster.network.wire import MAX_FRAME_BYTES, Message, message
from deferd.jobs.job import Job
from deferd.jobs.payload import encode_payload


@message("replication.store")
@dataclass(slots=True)
class Store(Message):
    jobs: list[Job]
    store_id: UUID  # names this attempt, so a DISCARD can undo exactly it
    ranks: list[int] = field(default_factory=list)  # ranks[i]: rank of this backup for jobs[i]


@message("replication.discard")
@dataclass(slots=True)
class Discard(Message):
    job_ids: list[UUID]
    store_id: UUID


@message("replication.started")
@dataclass(slots=True)
class Started(Message):
    jobs: list[Job]
    leases: list[datetime]  # leases[i]: when jobs[i]'s attempt times out


@message("replication.retry")
@dataclass(slots=True)
class Retry(Message):
    jobs: list[Job]


@message("replication.completed")
@dataclass(slots=True)
class Completed(Message):
    job_ids: list[UUID]
    versions: list[int]
    states: list[str]


@message("replication.status_query")
@dataclass(slots=True)
class StatusQuery(Message):
    job_ids: list[UUID]


@message("replication.status_reply")
@dataclass(slots=True)
class StatusReply(Message):
    """The owner's answer, one list per kind of answer.

    jobs:      still pending or running here (snapshots)
    completed: reached a final state
    released:  no longer here and not lost (handed off, refused, or the asker isn't its backup
               any more); the asker deletes its copy
    unknown:   never heard of it; `incarnation` tells whether the owner restarted
    """

    incarnation: UUID
    jobs: list[Job] = field(default_factory=list)
    completed: list[UUID] = field(default_factory=list)
    released: list[UUID] = field(default_factory=list)
    unknown: list[UUID] = field(default_factory=list)


@message("replication.release_backup")
@dataclass(slots=True)
class ReleaseBackup(Message):
    job_ids: list[UUID]


@message("replication.takeover")
@dataclass(slots=True)
class Takeover(Message):
    job_ids: list[UUID]
    versions: list[int]


@message("replication.handoff")
@dataclass(slots=True)
class Handoff(Message):
    jobs: list[Job]


@message("replication.who_owns")
@dataclass(slots=True)
class WhoOwns(Message):
    """Sent by an owner that was frozen: do you own any of these jobs now?"""

    job_ids: list[UUID]


@message("replication.who_owns_reply")
@dataclass(slots=True)
class WhoOwnsReply(Message):
    """The asked jobs the replier owns, with its versions, and those it knows are finished."""

    job_ids: list[UUID] = field(default_factory=list)
    versions: list[int] = field(default_factory=list)
    finished: list[UUID] = field(default_factory=list)


@message("replication.ack")
@dataclass(slots=True)
class Ack(Message):
    """ok=False: refused (e.g. the receiver is leaving); the sender should try elsewhere."""

    ok: bool = True
    reason: str = ""


# Message size. A batch of big payloads must never exceed the frame limit: 500 jobs of 64 KB
# once made a 33 MB HANDOFF that could never be sent.
MESSAGE_BUDGET = MAX_FRAME_BYTES // 4
JOB_OVERHEAD = 1024  # every field but the payload, generously


def job_bytes(job: Job) -> int:
    """About how many bytes `job` takes inside a message."""
    return len(encode_payload(job.payload)) + JOB_OVERHEAD


def batches(
    items: Iterable, size: Callable[..., int], max_count: int, budget: int | None = None
) -> Iterator[list]:
    """Split items into batches of at most max_count items and about `budget` bytes
    (default MESSAGE_BUDGET). An item bigger than the budget goes alone."""
    if budget is None:
        budget = MESSAGE_BUDGET
    batch = []
    total = 0
    for item in items:
        n = size(item)
        if batch and (len(batch) >= max_count or total + n > budget):
            yield batch
            batch, total = [], 0
        batch.append(item)
        total += n
    if batch:
        yield batch
