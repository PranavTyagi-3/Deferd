"""A job: one delayed call of a handler, and the states it moves through.

    pending -> running -> succeeded
                       -> failed -> pending   (retry later)
                                 -> dead      (no attempts left)
                                 -> expired   (the next try would be too late)
    pending -> expired (waited past expires_at)
    pending -> dead    (the handler doesn't exist any more)
    running -> pending (cancelled at shutdown; the attempt isn't used up)

Every change bumps `version`. When two pods hold different copies of a job, the newer version
wins, and a finished job always beats an unfinished one (see `newer`).
"""

import os
import random
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from deferd.errors import DeferdError
from deferd.jobs.durability import Durability


class JobState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    FAILED = "failed"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    EXPIRED = "expired"


FINAL_STATES = {JobState.SUCCEEDED, JobState.DEAD, JobState.EXPIRED}

ALLOWED = {
    JobState.PENDING: {JobState.RUNNING, JobState.EXPIRED, JobState.DEAD},
    JobState.RUNNING: {JobState.SUCCEEDED, JobState.FAILED, JobState.PENDING},
    JobState.FAILED: {JobState.PENDING, JobState.DEAD, JobState.EXPIRED},
    JobState.SUCCEEDED: set(),
    JobState.DEAD: set(),
    JobState.EXPIRED: set(),
}


class IllegalTransition(DeferdError):
    """A bug: something tried a state change that isn't allowed."""


def is_final(state: JobState) -> bool:
    return state in FINAL_STATES


@dataclass(slots=True)
class Job:
    id: UUID
    app_name: str
    handler: str
    payload: dict[str, Any]
    durability: Durability
    original_due_at: datetime  # expiry is counted from here
    due_at: datetime  # when the current attempt should start
    expires_at: datetime | None
    max_attempts: int
    timeout: timedelta  # per attempt
    created_at: datetime
    updated_at: datetime
    attempt: int = 1
    state: JobState = JobState.PENDING
    version: int = 0
    owner_member: str | None = None
    owner_incarnation: UUID | None = None
    last_error: str | None = None
    retain_for: timedelta | None = None  # None: use the scheduler's finished_retention
    purge_at: datetime | None = None  # when the store may delete the finished job

    def transition(self, to: JobState, now: datetime) -> None:
        if to not in ALLOWED[self.state]:
            raise IllegalTransition(f"job {self.id}: {self.state} -> {to} isn't allowed")
        self.state = to
        self.version += 1
        self.updated_at = now

    def copy(self) -> "Job":
        """A separate copy whose fields can change without touching this one."""
        return replace(self)


def newer(a: Job, b: Job) -> Job:
    """Pick between two copies of the same job: finished beats unfinished, then the higher
    version wins. On a tie, `a` is kept."""
    if a.id != b.id:
        raise ValueError(f"can't compare different jobs {a.id} and {b.id}")
    if is_final(a.state) != is_final(b.state):
        return a if is_final(a.state) else b
    return b if b.version > a.version else a


@dataclass(frozen=True, slots=True)
class JobContext:
    """Passed to every handler call. Use job_id as an idempotency key: a job can run twice."""

    job_id: UUID
    handler: str
    attempt: int
    due_at: datetime


# ---------------------------------------------------------------- ids

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def new_job_id(now: datetime, rng: random.Random | None = None) -> UUID:
    """A UUID v7: the first 48 bits are Unix milliseconds, so ids sort by creation time.
    Python 3.12 has no uuid.uuid7(), so it's built by hand (RFC 9562)."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    millis = (now.astimezone(UTC) - EPOCH) // timedelta(milliseconds=1)
    if not 0 <= millis < 1 << 48:
        raise ValueError("now is outside what a UUID v7 can hold")
    bits = int.from_bytes(os.urandom(10)) if rng is None else rng.getrandbits(80)
    high = bits >> 68  # 12 random bits
    low = bits & ((1 << 62) - 1)  # 62 random bits
    return UUID(int=(millis << 80) | (0x7 << 76) | (high << 64) | (0b10 << 62) | low)


def new_incarnation() -> UUID:
    """A random id made each time the process starts. A restarted pod keeps its name but gets
    a new incarnation, which tells the other pods its memory is empty."""
    return uuid4()


# ---------------------------------------------------------------- wire form

MICROSECOND = timedelta(microseconds=1)


def _micros(t: datetime) -> int:
    if t.tzinfo is None:
        raise ValueError("datetimes must be timezone-aware")
    return (t - EPOCH) // MICROSECOND


def _time(micros: int) -> datetime:
    return EPOCH + timedelta(microseconds=micros)


def job_to_dict(job: Job) -> dict[str, Any]:
    """Plain values only (bytes, ints, strings), so it can go through msgpack unchanged."""
    return {
        "id": job.id.bytes,
        "app_name": job.app_name,
        "handler": job.handler,
        "payload": job.payload,
        "durability": job.durability.encode(),
        "original_due_at": _micros(job.original_due_at),
        "due_at": _micros(job.due_at),
        "expires_at": None if job.expires_at is None else _micros(job.expires_at),
        "max_attempts": job.max_attempts,
        "timeout": job.timeout // MICROSECOND,
        "created_at": _micros(job.created_at),
        "updated_at": _micros(job.updated_at),
        "attempt": job.attempt,
        "state": str(job.state),
        "version": job.version,
        "owner_member": job.owner_member,
        "owner_incarnation": None if job.owner_incarnation is None else job.owner_incarnation.bytes,
        "last_error": job.last_error,
        "retain_for": None if job.retain_for is None else job.retain_for // MICROSECOND,
        "purge_at": None if job.purge_at is None else _micros(job.purge_at),
    }


def job_from_dict(d: dict[str, Any]) -> Job:
    return Job(
        id=UUID(bytes=d["id"]),
        app_name=d["app_name"],
        handler=d["handler"],
        payload=d["payload"],
        durability=Durability.decode(d["durability"]),
        original_due_at=_time(d["original_due_at"]),
        due_at=_time(d["due_at"]),
        expires_at=None if d["expires_at"] is None else _time(d["expires_at"]),
        max_attempts=d["max_attempts"],
        timeout=timedelta(microseconds=d["timeout"]),
        created_at=_time(d["created_at"]),
        updated_at=_time(d["updated_at"]),
        attempt=d["attempt"],
        state=JobState(d["state"]),
        version=d["version"],
        owner_member=d["owner_member"],
        owner_incarnation=None
        if d["owner_incarnation"] is None
        else UUID(bytes=d["owner_incarnation"]),
        last_error=d["last_error"],
        retain_for=None if d.get("retain_for") is None else timedelta(microseconds=d["retain_for"]),
        purge_at=None if d.get("purge_at") is None else _time(d["purge_at"]),
    )
