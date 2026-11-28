"""The JobStore contract.

The one hard requirement: an atomic conditional update (compare-and-set). Every implementation
must pass `deferd.testing.conformance.store`.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol, Self
from uuid import UUID

from deferd.jobs.job import Job

Owner = tuple[str, UUID]  # (member_id, incarnation)


@dataclass(frozen=True, slots=True)
class StoreHealth:
    ok: bool
    detail: str = ""


@dataclass(frozen=True, slots=True)
class AppRecord:
    """Which application uses an app_name."""

    app_name: str
    fingerprint: str
    description: str
    first_seen: datetime
    last_seen: datetime
    replaced: str | None = None  # set only by the call that replaced a record: its fingerprint


class Safety(StrEnum):
    SAFE = "safe"  # accepted
    WEAK = "weak"  # accepted with a warning
    UNSAFE = "unsafe"  # refused unless allow_unsafe=True


@dataclass(frozen=True, slots=True)
class StoreGuarantees:
    """What the store's *current configuration* really provides."""

    survives_store_crash: bool
    safety: Safety
    notes: tuple[str, ...] = ()


class JobStore(Protocol):
    @classmethod
    def from_url(cls, url: str) -> Self:
        """Build from a URL such as `mysql://user:pass@db:3306/app`. Must not do I/O."""
        ...

    async def connect(self) -> None:
        """Open the connection pool."""
        ...

    async def close(self) -> None: ...

    async def migrate(self) -> None:
        """Create the schema and indexes the store needs. Safe to run again.

        Works before connect(): it opens and closes its own connection if needed.
        """
        ...

    async def insert(self, job: Job) -> None:
        """Save a job. If a record with this id exists, do nothing (the first one wins)."""
        ...

    async def update(self, job: Job, *, expected_version: int, expected_owner: UUID) -> bool:
        """Atomic compare-and-set.

        Replace the stored record with `job` (every field, `job.version` as given; the store
        does not change it) only if the stored version is `expected_version`, the stored owner
        incarnation is `expected_owner`, and the stored state is not final. Return True if it
        was applied. Return False, and change nothing, otherwise or if the job doesn't exist.
        """
        ...

    async def claim(
        self,
        *,
        from_owners: set[Owner],
        to_owner: Owner,
        limit: int,
        job_ids: list[UUID] | None = None,
    ) -> list[Job]:
        """Take over non-final jobs, atomically per job.

        Takes jobs whose owner is in `from_owners` (and whose id is in `job_ids`, if given),
        at most `limit`. Sets their owner to `to_owner`, adds 1 to their version and returns
        them as updated. Two concurrent claimers never get the same job.
        """
        ...

    async def get(self, job_id: UUID) -> Job | None: ...

    def load_owned(self, owner: Owner) -> AsyncIterator[Job]:
        """Stream all non-final jobs of `owner`, in batches.

        Declared without `async` so implementations can be `async def` generators.
        """
        ...

    async def orphan_owners(self, live_owners: set[Owner]) -> set[Owner]:
        """Every owner of a non-final job that is not in `live_owners`.

        Jobs with no owner are ignored: insert always sets one.
        """
        ...

    async def delete_finished(self, now: datetime, limit: int) -> int:
        """Delete at most `limit` final-state jobs with `purge_at < now`; return how many.

        A final job whose `purge_at` is None is never deleted. Safe to run concurrently.
        """
        ...

    async def claim_app(
        self, app: AppRecord, takeover: bool, stale_after: timedelta, now: datetime
    ) -> AppRecord:
        """Atomically register `app` as the user of its app_name, and return the record kept.

        No record: store `app` and return it. A record with the same fingerprint: set its
        last_seen to `now` and return it. A record with another fingerprint: if `takeover` is
        set or its last_seen is older than `now - stale_after`, replace it with `app` (first_seen
        = `now`; the returned record has `replaced` set to the old fingerprint). Otherwise return
        the existing record unchanged, and the caller refuses to run.
        """
        ...

    async def health(self) -> StoreHealth: ...

    def guarantees(self) -> StoreGuarantees: ...
