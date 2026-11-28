"""MongoDB store. Extra: `deferd[mongo]`."""

import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any, Self
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import UUID

from pymongo import AsyncMongoClient, ReturnDocument, WriteConcern
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.errors import DuplicateKeyError, PyMongoError

from deferd.jobs.durability import Durability
from deferd.jobs.job import EPOCH, FINAL_STATES, MICROSECOND, Job, JobState
from deferd.stores.base import AppRecord, Owner, Safety, StoreGuarantees, StoreHealth
from deferd.stores.mongo.indexes import INDEXES

COLLECTION = "deferd_jobs"
APPS_COLLECTION = "deferd_apps"
DEFAULT_DATABASE = "deferd"
DEFAULT_APP_NAME = "default"
BATCH_SIZE = 500
FINAL = sorted(str(s) for s in FINAL_STATES)


def _us(t: datetime) -> int:
    return (t - EPOCH) // MICROSECOND


def _time(us: int) -> datetime:
    return EPOCH + timedelta(microseconds=us)


def _to_fields(job: Job, app_name: str) -> dict[str, Any]:
    """The stored document without `_id`."""
    return {
        "app": app_name,
        "app_name": job.app_name,
        "handler": job.handler,
        "payload_json": json.dumps(job.payload),
        "durability": job.durability.encode(),
        "state": str(job.state),
        "version": job.version,
        "attempt": job.attempt,
        "max_attempts": job.max_attempts,
        "timeout_us": job.timeout // MICROSECOND,
        "original_due_at_us": _us(job.original_due_at),
        "due_at_us": _us(job.due_at),
        "expires_at_us": None if job.expires_at is None else _us(job.expires_at),
        "created_at_us": _us(job.created_at),
        "updated_at_us": _us(job.updated_at),
        "owner": {"member": job.owner_member, "incarnation": job.owner_incarnation},
        "last_error": job.last_error,
        "retain_for_us": None if job.retain_for is None else job.retain_for // MICROSECOND,
        # A real date, for the TTL index (milliseconds), and the exact value in microseconds.
        "purge_at": job.purge_at,
        "purge_at_us": None if job.purge_at is None else _us(job.purge_at),
    }


def _from_doc(doc: dict[str, Any]) -> Job:
    owner = doc["owner"]
    return Job(
        id=doc["_id"],
        app_name=doc["app_name"],
        handler=doc["handler"],
        payload=json.loads(doc["payload_json"]),
        durability=Durability.decode(doc["durability"]),
        original_due_at=_time(doc["original_due_at_us"]),
        due_at=_time(doc["due_at_us"]),
        expires_at=None if doc["expires_at_us"] is None else _time(doc["expires_at_us"]),
        max_attempts=doc["max_attempts"],
        timeout=timedelta(microseconds=doc["timeout_us"]),
        created_at=_time(doc["created_at_us"]),
        updated_at=_time(doc["updated_at_us"]),
        attempt=doc["attempt"],
        state=JobState(doc["state"]),
        version=doc["version"],
        owner_member=owner["member"],
        owner_incarnation=owner["incarnation"],
        last_error=doc["last_error"],
        retain_for=None
        if doc["retain_for_us"] is None
        else timedelta(microseconds=doc["retain_for_us"]),
        purge_at=None if doc["purge_at_us"] is None else _time(doc["purge_at_us"]),
    )


class MongoStore:
    def __init__(self, url: str) -> None:
        parts = urlsplit(url)
        query = parse_qsl(parts.query)
        self._app_name = dict(query).get("app_name", DEFAULT_APP_NAME)
        rest = [(k, v) for k, v in query if k != "app_name"]
        self._client_url = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(rest), ""))
        self._database = parts.path.lstrip("/") or DEFAULT_DATABASE
        self._client = None
        self._jobs = None
        self._apps = None
        self._replica_set = False

    @classmethod
    def from_url(cls, url: str) -> Self:
        return cls(url)

    async def connect(self) -> None:
        self._client = AsyncMongoClient(
            self._client_url, uuidRepresentation="standard", tz_aware=True
        )
        await self._client.admin.command("ping")
        hello = await self._client.admin.command("hello")
        self._replica_set = "setName" in hello
        collection = self._client[self._database].get_collection(
            COLLECTION, write_concern=WriteConcern("majority", j=True)
        )
        self._jobs = collection
        self._apps = self._client[self._database].get_collection(
            APPS_COLLECTION, write_concern=WriteConcern("majority", j=True)
        )
        await self.migrate()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def migrate(self) -> None:
        if self._jobs is None:
            # not connected: connect() creates the indexes
            await self.connect()
            await self.close()
            return
        for keys, options in INDEXES:
            await self._coll().create_index(keys, **options)

    def _coll(self) -> AsyncCollection:
        if self._jobs is None:
            raise RuntimeError("MongoStore is not connected")
        return self._jobs

    def _scope(self) -> dict[str, Any]:
        return {"app": self._app_name}

    async def insert(self, job: Job) -> None:
        try:
            await self._coll().update_one(
                {"_id": job.id},
                {"$setOnInsert": _to_fields(job, self._app_name)},
                upsert=True,
            )
        except DuplicateKeyError:
            # A concurrent insert of the same id won; the first one stays.
            pass

    async def update(self, job: Job, *, expected_version: int, expected_owner: UUID) -> bool:
        result = await self._coll().update_one(
            {
                "_id": job.id,
                **self._scope(),
                "version": expected_version,
                "owner.incarnation": expected_owner,
                "state": {"$nin": FINAL},
            },
            {"$set": _to_fields(job, self._app_name)},
        )
        return result.matched_count == 1

    async def claim(
        self,
        *,
        from_owners: set[Owner],
        to_owner: Owner,
        limit: int,
        job_ids: list[UUID] | None = None,
    ) -> list[Job]:
        if not from_owners or limit <= 0:
            return []
        candidates: dict[str, Any] = {
            **self._scope(),
            "state": {"$nin": FINAL},
            "$or": [{"owner.member": m, "owner.incarnation": i} for m, i in from_owners],
        }
        if job_ids is not None:
            candidates["_id"] = {"$in": job_ids}

        claimed: list[Job] = []
        while len(claimed) < limit:
            cursor = (
                self._coll()
                .find(candidates, {"owner": 1})
                .sort("_id", 1)
                .limit(limit - len(claimed))
            )
            found = [doc async for doc in cursor]
            if not found:
                break
            for doc in found:
                if len(claimed) >= limit:
                    break
                # Take the job only if its owner is still the one we saw.
                won = await self._coll().find_one_and_update(
                    {
                        "_id": doc["_id"],
                        **self._scope(),
                        "owner.member": doc["owner"]["member"],
                        "owner.incarnation": doc["owner"]["incarnation"],
                        "state": {"$nin": FINAL},
                    },
                    {
                        "$set": {"owner.member": to_owner[0], "owner.incarnation": to_owner[1]},
                        "$inc": {"version": 1},
                    },
                    return_document=ReturnDocument.AFTER,
                )
                if won is not None:
                    claimed.append(_from_doc(won))
        return claimed

    async def get(self, job_id: UUID) -> Job | None:
        doc = await self._coll().find_one({"_id": job_id, **self._scope()})
        return None if doc is None else _from_doc(doc)

    async def load_owned(self, owner: Owner) -> AsyncIterator[Job]:
        cursor = (
            self._coll()
            .find(
                {
                    **self._scope(),
                    "owner.member": owner[0],
                    "owner.incarnation": owner[1],
                    "state": {"$nin": FINAL},
                }
            )
            .sort("_id", 1)
            .batch_size(BATCH_SIZE)
        )
        async for doc in cursor:
            yield _from_doc(doc)

    async def orphan_owners(self, live_owners: set[Owner]) -> set[Owner]:
        pipeline = [
            {"$match": {**self._scope(), "state": {"$nin": FINAL}}},
            {"$group": {"_id": {"member": "$owner.member", "incarnation": "$owner.incarnation"}}},
        ]
        orphans: set[Owner] = set()
        cursor = await self._coll().aggregate(pipeline)
        async for row in cursor:
            member, incarnation = row["_id"]["member"], row["_id"]["incarnation"]
            if member is None or incarnation is None:
                continue
            if (member, incarnation) not in live_owners:
                orphans.add((member, incarnation))
        return orphans

    async def delete_finished(self, now: datetime, limit: int) -> int:
        # The TTL index normally deletes these; this catches what it hasn't reached yet.
        match = {
            **self._scope(),
            "state": {"$in": FINAL},
            "purge_at_us": {"$lt": _us(now)},
        }
        deleted = 0
        while deleted < limit:
            cursor = self._coll().find(match, {"_id": 1}).sort("_id", 1).limit(limit - deleted)
            ids = [doc["_id"] async for doc in cursor]
            if not ids:
                break
            # Another deleter may take some of these first; deleted_count only counts ours.
            result = await self._coll().delete_many({**match, "_id": {"$in": ids}})
            deleted += result.deleted_count
        return deleted

    async def claim_app(
        self, app: AppRecord, takeover: bool, stale_after: timedelta, now: datetime
    ) -> AppRecord:
        assert self._apps is not None
        apps = self._apps
        new = {
            "fingerprint": app.fingerprint,
            "description": app.description,
            "first_seen_us": _us(now),
            "last_seen_us": _us(now),
        }
        # An atomic step per case; if another pod changes the record meanwhile, look again.
        for _ in range(5):
            same = await apps.find_one_and_update(
                {"_id": app.app_name, "fingerprint": app.fingerprint},
                {"$set": {"last_seen_us": _us(now)}},
                return_document=ReturnDocument.AFTER,
            )
            if same is not None:
                return self._app_record(app.app_name, same)
            other: dict[str, Any] = {"_id": app.app_name, "fingerprint": {"$ne": app.fingerprint}}
            if not takeover:
                other["last_seen_us"] = {"$lt": _us(now - stale_after)}
            old = await apps.find_one_and_replace(other, new, return_document=ReturnDocument.BEFORE)
            if old is not None:
                record = self._app_record(app.app_name, new)
                return replace(record, replaced=old["fingerprint"])
            try:
                await apps.insert_one({"_id": app.app_name, **new})
                return self._app_record(app.app_name, new)
            except DuplicateKeyError:
                pass
            existing = await apps.find_one({"_id": app.app_name})
            if existing is not None and existing["fingerprint"] != app.fingerprint:
                return self._app_record(app.app_name, existing)
        raise RuntimeError(f"can't claim app_name {app.app_name!r}: the record keeps changing")

    @staticmethod
    def _app_record(app_name: str, doc: dict[str, Any]) -> AppRecord:
        return AppRecord(
            app_name,
            doc["fingerprint"],
            doc["description"],
            _time(doc["first_seen_us"]),
            _time(doc["last_seen_us"]),
        )

    async def health(self) -> StoreHealth:
        try:
            await self._coll().database.command("ping")
        except PyMongoError as e:
            return StoreHealth(ok=False, detail=str(e))
        return StoreHealth(ok=True)

    def guarantees(self) -> StoreGuarantees:
        if self._replica_set:
            return StoreGuarantees(survives_store_crash=True, safety=Safety.SAFE)
        return StoreGuarantees(
            survives_store_crash=True,
            safety=Safety.WEAK,
            notes=("standalone: no replica set",),
        )
