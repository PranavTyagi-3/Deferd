"""Redis 7+ or Valkey, AOF required.

Import redis.asyncio here and nowhere else, so `import deferd` works without the extra.
Conditional updates and claims run as the Lua scripts in `scripts/`.
"""

import json
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Self
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse
from uuid import UUID

from redis.asyncio import Redis
from redis.commands.core import AsyncScript
from redis.exceptions import RedisError, ResponseError

from deferd.jobs.job import EPOCH, MICROSECOND, Job, is_final, job_from_dict, job_to_dict
from deferd.stores.base import AppRecord, Owner, Safety, StoreGuarantees, StoreHealth
from deferd.stores.redis import keys

BATCH_SIZE = 500
SCRIPTS = Path(__file__).parent / "scripts"

# Job fields kept as separate hash fields, so scripts can change them without editing JSON.
HASH_FIELDS = ("version", "state", "owner_member", "owner_incarnation")


def encode_job(job: Job) -> dict[str, str]:
    """The hash fields of a job: the scripts' fields, plus `data` with everything else."""
    d = job_to_dict(job)
    d["id"] = job.id.hex
    for name in HASH_FIELDS:
        del d[name]
    return {
        "version": str(job.version),
        "state": str(job.state),
        "final": "1" if is_final(job.state) else "0",
        "owner_member": job.owner_member or "",
        "owner_incarnation": "" if job.owner_incarnation is None else str(job.owner_incarnation),
        "data": json.dumps(d),
    }


def decode_job(fields: dict[Any, Any]) -> Job:
    d = json.loads(fields["data"])
    d["id"] = UUID(d["id"]).bytes
    d["version"] = int(fields["version"])
    d["state"] = fields["state"]
    d["owner_member"] = fields["owner_member"] or None
    incarnation = fields["owner_incarnation"]
    d["owner_incarnation"] = UUID(incarnation).bytes if incarnation else None
    return job_from_dict(d)


def micros(t: datetime) -> int:
    return (t - EPOCH) // MICROSECOND


def flatten(fields: dict[str, str]) -> list[str]:
    return [x for pair in fields.items() for x in pair]


def split_label(label: str) -> Owner:
    member, incarnation = label.rsplit(":", 1)
    return (member, UUID(incarnation))


class RedisStore:
    def __init__(self, url: str, app_name: str = "default") -> None:
        self._url = url
        self._app_name = app_name
        self._client: Redis | None = None
        self._guarantees = StoreGuarantees(False, Safety.UNSAFE, ("not connected",))
        self._scripts: dict[str, AsyncScript] = {}

    @classmethod
    def from_url(cls, url: str) -> Self:
        parts = urlparse(url)
        query = parse_qsl(parts.query)
        app_name = dict(query).get("app_name", "default")
        rest = [(k, v) for k, v in query if k != "app_name"]
        return cls(urlunparse(parts._replace(query=urlencode(rest))), app_name)

    async def connect(self) -> None:
        self._client = Redis.from_url(self._url, decode_responses=True)
        await self._client.ping()
        self._guarantees = await self._read_guarantees(self._client)
        for name in (
            "insert_if_absent",
            "update_if_version",
            "claim_owner",
            "delete_finished",
            "claim_app",
        ):
            text = (SCRIPTS / f"{name}.lua").read_text()
            self._scripts[name] = self._client.register_script(text)

    async def _read_guarantees(self, client: Redis) -> StoreGuarantees:
        # Work out what the server's persistence settings really give us.
        try:
            appendonly = (await client.config_get("appendonly")).get("appendonly")
            appendfsync = (await client.config_get("appendfsync")).get("appendfsync")
        except ResponseError:
            note = "can't read persistence settings (CONFIG is disabled)"
            return StoreGuarantees(True, Safety.WEAK, (note,))
        if appendonly != "yes":
            note = "appendonly is off: a Redis restart loses every job"
            return StoreGuarantees(False, Safety.UNSAFE, (note,))
        if appendfsync == "always":
            return StoreGuarantees(True, Safety.SAFE)
        note = f"appendfsync is {appendfsync}: a crash can lose the last second of writes"
        return StoreGuarantees(True, Safety.WEAK, (note,))

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def migrate(self) -> None:
        pass

    def _redis(self) -> Redis:
        if self._client is None:
            raise RuntimeError("RedisStore isn't connected")
        return self._client

    def _key(self, job_id: UUID) -> str:
        return keys.job_key(self._app_name, job_id)

    async def insert(self, job: Job) -> None:
        fields = encode_job(job)
        score = "" if job.purge_at is None else micros(job.purge_at)
        await self._scripts["insert_if_absent"](
            keys=[
                self._key(job.id),
                keys.finished_key(self._app_name),
                keys.owners_key(self._app_name),
            ],
            args=[str(job.id), keys.prefix(self._app_name) + "owner:", score, *flatten(fields)],
            client=self._redis(),
        )

    async def update(self, job: Job, *, expected_version: int, expected_owner: UUID) -> bool:
        fields = encode_job(job)
        score = "" if job.purge_at is None else micros(job.purge_at)
        applied = await self._scripts["update_if_version"](
            keys=[
                self._key(job.id),
                keys.finished_key(self._app_name),
                keys.owners_key(self._app_name),
            ],
            args=[
                expected_version,
                str(expected_owner),
                str(job.id),
                keys.prefix(self._app_name) + "owner:",
                score,
                *flatten(fields),
            ],
            client=self._redis(),
        )
        return applied == 1

    async def claim(
        self,
        *,
        from_owners: set[Owner],
        to_owner: Owner,
        limit: int,
        job_ids: list[UUID] | None = None,
    ) -> list[Job]:
        if not from_owners or limit <= 0 or job_ids == []:
            return []
        prefix = keys.prefix(self._app_name)
        labels = [f"{member}:{incarnation}" for member, incarnation in from_owners]
        wanted = [] if job_ids is None else [str(i) for i in job_ids]
        ids = await self._scripts["claim_owner"](
            keys=[keys.owners_key(self._app_name)],
            args=[
                prefix + "owner:",
                prefix + "job:",
                to_owner[0],
                str(to_owner[1]),
                limit,
                len(labels),
                -1 if job_ids is None else len(wanted),
                *labels,
                *wanted,
            ],
            client=self._redis(),
        )
        return await self._read_jobs(ids)

    async def _read_jobs(self, ids: list[Any]) -> list[Job]:
        # Read many job hashes in one round trip; skip the ones that are gone.
        pipe = self._redis().pipeline(transaction=False)
        for job_id in ids:
            pipe.hgetall(self._key(UUID(job_id)))
        return [decode_job(f) for f in await pipe.execute() if f]

    async def get(self, job_id: UUID) -> Job | None:
        fields = await self._redis().hgetall(self._key(job_id))
        return decode_job(fields) if fields else None

    async def load_owned(self, owner: Owner) -> AsyncIterator[Job]:
        key = keys.owner_key(self._app_name, *owner)
        cursor = 0
        while True:
            cursor, ids = await self._redis().sscan(key, cursor, count=BATCH_SIZE)
            for job in await self._read_jobs(ids):
                yield job
            if cursor == 0:
                break

    async def orphan_owners(self, live_owners: set[Owner]) -> set[Owner]:
        labels = await self._redis().smembers(keys.owners_key(self._app_name))
        return {o for o in map(split_label, map(str, labels)) if o not in live_owners}

    async def delete_finished(self, now: datetime, limit: int) -> int:
        cutoff = micros(now)
        deleted = await self._scripts["delete_finished"](
            keys=[keys.finished_key(self._app_name)],
            args=[keys.prefix(self._app_name) + "job:", cutoff, limit],
            client=self._redis(),
        )
        return int(deleted)

    async def claim_app(
        self, app: AppRecord, takeover: bool, stale_after: timedelta, now: datetime
    ) -> AppRecord:
        fingerprint, description, first_seen, last_seen, replaced = await self._scripts[
            "claim_app"
        ](
            keys=[keys.app_key(app.app_name)],
            args=[
                app.fingerprint,
                app.description,
                micros(now),
                "1" if takeover else "0",
                stale_after // MICROSECOND,
            ],
            client=self._redis(),
        )
        return AppRecord(
            app.app_name,
            fingerprint,
            description,
            EPOCH + int(first_seen) * MICROSECOND,
            EPOCH + int(last_seen) * MICROSECOND,
            replaced or None,
        )

    async def health(self) -> StoreHealth:
        try:
            await self._redis().ping()
        except (RedisError, OSError) as e:
            return StoreHealth(ok=False, detail=str(e))
        return StoreHealth(ok=True)

    def guarantees(self) -> StoreGuarantees:
        return self._guarantees
