"""In-memory reference store: a dict and a lock.

When a real store and the conformance suite disagree, compare against this one.
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Self
from uuid import UUID

from deferd.jobs.job import Job, is_final
from deferd.stores.base import AppRecord, Owner, Safety, StoreGuarantees, StoreHealth

BATCH_SIZE = 500


def owner_of(job: Job) -> Owner | None:
    if job.owner_member is None or job.owner_incarnation is None:
        return None
    return (job.owner_member, job.owner_incarnation)


class MemoryStore:
    def __init__(self) -> None:
        self.jobs: dict[UUID, Job] = {}
        self.apps: dict[str, AppRecord] = {}
        self.lock = asyncio.Lock()

    @classmethod
    def from_url(cls, url: str) -> Self:
        return cls()

    async def connect(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def migrate(self) -> None:
        pass

    async def insert(self, job: Job) -> None:
        async with self.lock:
            if job.id not in self.jobs:
                self.jobs[job.id] = job.copy()

    async def update(self, job: Job, *, expected_version: int, expected_owner: UUID) -> bool:
        async with self.lock:
            stored = self.jobs.get(job.id)
            if stored is None or is_final(stored.state):
                return False
            if stored.version != expected_version or stored.owner_incarnation != expected_owner:
                return False
            self.jobs[job.id] = job.copy()
            return True

    async def claim(
        self,
        *,
        from_owners: set[Owner],
        to_owner: Owner,
        limit: int,
        job_ids: list[UUID] | None = None,
    ) -> list[Job]:
        async with self.lock:
            claimed = []
            for job in sorted(self.jobs.values(), key=lambda j: j.id):
                if len(claimed) >= limit:
                    break
                if is_final(job.state) or owner_of(job) not in from_owners:
                    continue
                if job_ids is not None and job.id not in job_ids:
                    continue
                job.owner_member, job.owner_incarnation = to_owner
                job.version += 1
                claimed.append(job.copy())
            return claimed

    async def get(self, job_id: UUID) -> Job | None:
        async with self.lock:
            job = self.jobs.get(job_id)
            return None if job is None else job.copy()

    async def load_owned(self, owner: Owner) -> AsyncIterator[Job]:
        async with self.lock:
            owned = [j.copy() for j in self.jobs.values() if owner_of(j) == owner]
        owned = sorted((j for j in owned if not is_final(j.state)), key=lambda j: j.id)
        for start in range(0, len(owned), BATCH_SIZE):
            for job in owned[start : start + BATCH_SIZE]:
                yield job

    async def orphan_owners(self, live_owners: set[Owner]) -> set[Owner]:
        async with self.lock:
            owners = {owner_of(j) for j in self.jobs.values() if not is_final(j.state)}
        return {o for o in owners if o is not None and o not in live_owners}

    async def delete_finished(self, now: datetime, limit: int) -> int:
        async with self.lock:
            old = [
                j.id
                for j in self.jobs.values()
                if is_final(j.state) and j.purge_at is not None and j.purge_at < now
            ]
            for job_id in old[:limit]:
                del self.jobs[job_id]
            return min(len(old), limit)

    async def claim_app(
        self, app: AppRecord, takeover: bool, stale_after: timedelta, now: datetime
    ) -> AppRecord:
        async with self.lock:
            stored = self.apps.get(app.app_name)
            if stored is None:
                self.apps[app.app_name] = app
            elif stored.fingerprint == app.fingerprint:
                self.apps[app.app_name] = replace(stored, last_seen=now)
            elif takeover or stored.last_seen < now - stale_after:
                new = replace(app, first_seen=now, last_seen=now)
                self.apps[app.app_name] = new
                return replace(new, replaced=stored.fingerprint)
            return self.apps[app.app_name]

    async def health(self) -> StoreHealth:
        return StoreHealth(ok=True)

    def guarantees(self) -> StoreGuarantees:
        return StoreGuarantees(
            survives_store_crash=False,
            safety=Safety.SAFE,
            notes=("in memory: for tests only",),
        )
