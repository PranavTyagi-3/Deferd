"""Elasticsearch store. Extra: `deferd[elasticsearch]`.

Every write is conditional on the document's `_seq_no` / `_primary_term`; a 409 means "no".
"""

import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any, Self
from urllib.parse import parse_qsl, urlsplit
from uuid import UUID

from elasticsearch import ApiError, AsyncElasticsearch, ConflictError, NotFoundError

from deferd.jobs.durability import Durability
from deferd.jobs.job import EPOCH, FINAL_STATES, MICROSECOND, Job, JobState
from deferd.stores.base import AppRecord, Owner, Safety, StoreGuarantees, StoreHealth

DEFAULT_INDEX = "deferd_jobs"
DEFAULT_APP_NAME = "default"
BATCH_SIZE = 500
FINAL = sorted(str(s) for s in FINAL_STATES)

_LONG = {"type": "long"}
_KEYWORD = {"type": "keyword"}
_STORED_ONLY = {"type": "keyword", "index": False, "doc_values": False}

JOBS_MAPPING: dict[str, Any] = {
    "dynamic": "strict",
    "properties": {
        "id": _KEYWORD,
        "app": _KEYWORD,
        "app_name": _KEYWORD,
        "handler": _KEYWORD,
        "payload_json": _STORED_ONLY,
        "durability": _KEYWORD,
        "state": _KEYWORD,
        "version": _LONG,
        "attempt": _LONG,
        "max_attempts": _LONG,
        "timeout_us": _LONG,
        "original_due_at_us": _LONG,
        "due_at_us": _LONG,
        "expires_at_us": _LONG,
        "created_at_us": _LONG,
        "updated_at_us": _LONG,
        "owner_member": _KEYWORD,
        "owner_incarnation": _KEYWORD,
        "last_error": _STORED_ONLY,
        "retain_for_us": _LONG,
        "purge_at_us": _LONG,
    },
}

APPS_MAPPING: dict[str, Any] = {
    "dynamic": "strict",
    "properties": {
        "fingerprint": _KEYWORD,
        "description": _STORED_ONLY,
        "first_seen_us": _LONG,
        "last_seen_us": _LONG,
    },
}


def _us(t: datetime) -> int:
    return (t - EPOCH) // MICROSECOND


def _time(us: int) -> datetime:
    return EPOCH + timedelta(microseconds=us)


def _to_doc(job: Job, app_name: str) -> dict[str, Any]:
    return {
        "id": str(job.id),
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
        "owner_member": job.owner_member,
        "owner_incarnation": None if job.owner_incarnation is None else str(job.owner_incarnation),
        "last_error": job.last_error,
        "retain_for_us": None if job.retain_for is None else job.retain_for // MICROSECOND,
        "purge_at_us": None if job.purge_at is None else _us(job.purge_at),
    }


def _from_doc(doc: dict[str, Any]) -> Job:
    incarnation = doc["owner_incarnation"]
    return Job(
        id=UUID(doc["id"]),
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
        owner_member=doc["owner_member"],
        owner_incarnation=None if incarnation is None else UUID(incarnation),
        last_error=doc["last_error"],
        retain_for=None
        if doc["retain_for_us"] is None
        else timedelta(microseconds=doc["retain_for_us"]),
        purge_at=None if doc["purge_at_us"] is None else _time(doc["purge_at_us"]),
    )


class ElasticsearchStore:
    def __init__(self, url: str) -> None:
        parts = urlsplit(url)
        query = dict(parse_qsl(parts.query))
        self._app_name = query.get("app_name", DEFAULT_APP_NAME)
        self._index = query.get("index", DEFAULT_INDEX)
        self._apps_index = "deferd_apps" if self._index == DEFAULT_INDEX else f"{self._index}_apps"
        # elasticsearch:// is http; ?tls=1 (or elasticsearchs://) is https.
        tls = parts.scheme.lower() == "elasticsearchs" or query.get("tls") in ("1", "true")
        host = parts.hostname or "localhost"
        self._host = f"{'https' if tls else 'http'}://{host}:{parts.port or 9200}"
        self._auth = (parts.username, parts.password or "") if parts.username else None
        self._client: AsyncElasticsearch | None = None
        self._guarantees = StoreGuarantees(survives_store_crash=True, safety=Safety.WEAK)

    @classmethod
    def from_url(cls, url: str) -> Self:
        return cls(url)

    async def connect(self) -> None:
        self._client = AsyncElasticsearch(self._host, basic_auth=self._auth)
        if not await self._client.ping():
            raise ConnectionError(f"can't reach Elasticsearch at {self._host}")
        await self.migrate()
        self._guarantees = await self._read_guarantees()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def migrate(self) -> None:
        if self._client is None:
            # Called before connect(): connect() migrates, then we let go again.
            await self.connect()
            await self.close()
            self._client = None
            return
        for index, mapping in ((self._index, JOBS_MAPPING), (self._apps_index, APPS_MAPPING)):
            if not await self._es().indices.exists(index=index):
                try:
                    await self._es().indices.create(index=index, mappings=mapping)
                except ApiError as e:
                    if e.status_code != 400:  # 400: another pod created it meanwhile
                        raise

    def _es(self) -> AsyncElasticsearch:
        if self._client is None:
            raise RuntimeError("ElasticsearchStore is not connected")
        return self._client

    async def _read_guarantees(self) -> StoreGuarantees:
        es = self._es()
        resp = await es.indices.get_settings(index=self._index, include_defaults=True)
        entry = next(iter(resp.body.values()))
        durability = (
            entry.get("settings", {}).get("index", {}).get("translog", {}).get("durability")
            or entry.get("defaults", {}).get("index", {}).get("translog", {}).get("durability")
            or "request"
        )
        health = await es.cluster.health()
        notes: list[str] = []
        if durability != "request":
            notes.append(f"index.translog.durability={durability}: recent writes can be lost")
        if health["number_of_nodes"] < 2:
            notes.append("single node: no replicas")
        return StoreGuarantees(
            survives_store_crash=durability == "request",
            safety=Safety.WEAK if notes else Safety.SAFE,
            notes=tuple(notes),
        )

    def _scope(self) -> dict[str, Any]:
        return {"term": {"app": self._app_name}}

    async def _refresh(self) -> None:
        # Searches only see refreshed data; gets are real-time and need no refresh.
        await self._es().indices.refresh(index=self._index)

    async def _fetch(self, job_id: UUID) -> tuple[dict[str, Any], int, int] | None:
        try:
            r = await self._es().get(index=self._index, id=str(job_id))
        except NotFoundError:
            return None
        if r["_source"]["app"] != self._app_name:
            return None
        return r["_source"], r["_seq_no"], r["_primary_term"]

    async def _put_if(self, job_id: UUID, doc: dict[str, Any], seq_no: int, term: int) -> bool:
        try:
            await self._es().index(
                index=self._index,
                id=str(job_id),
                document=doc,
                if_seq_no=seq_no,
                if_primary_term=term,
            )
        except ConflictError:
            return False
        return True

    async def insert(self, job: Job) -> None:
        try:
            await self._es().create(
                index=self._index, id=str(job.id), document=_to_doc(job, self._app_name)
            )
        except ConflictError:
            pass  # the first insert stays

    async def update(self, job: Job, *, expected_version: int, expected_owner: UUID) -> bool:
        found = await self._fetch(job.id)
        if found is None:
            return False
        doc, seq_no, term = found
        if (
            doc["version"] != expected_version
            or doc["owner_incarnation"] != str(expected_owner)
            or doc["state"] in FINAL
        ):
            return False
        return await self._put_if(job.id, _to_doc(job, self._app_name), seq_no, term)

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
        owners = [
            {
                "bool": {
                    "filter": [
                        {"term": {"owner_member": m}},
                        {"term": {"owner_incarnation": str(i)}},
                    ]
                }
            }
            for m, i in from_owners
        ]
        filters: list[dict[str, Any]] = [
            self._scope(),
            {"bool": {"should": owners, "minimum_should_match": 1}},
        ]
        if job_ids is not None:
            filters.append({"terms": {"id": [str(j) for j in job_ids]}})
        query = {"bool": {"filter": filters, "must_not": {"terms": {"state": FINAL}}}}

        claimed: list[Job] = []
        while len(claimed) < limit:
            await self._refresh()
            resp = await self._es().search(
                index=self._index,
                query=query,
                sort=[{"id": "asc"}],
                size=limit - len(claimed),
                source=False,
            )
            hits = resp["hits"]["hits"]
            if not hits:
                break
            progress = False
            for hit in hits:
                if len(claimed) >= limit:
                    break
                # Re-read the job (real-time) and take it only if it is still ours to take.
                found = await self._fetch(UUID(hit["_id"]))
                if found is None:
                    continue
                doc, seq_no, term = found
                current = (doc["owner_member"], UUID(doc["owner_incarnation"]))
                if doc["state"] in FINAL or current not in from_owners:
                    continue
                doc["owner_member"], doc["owner_incarnation"] = to_owner[0], str(to_owner[1])
                doc["version"] += 1
                if await self._put_if(UUID(hit["_id"]), doc, seq_no, term):
                    claimed.append(_from_doc(doc))
                    progress = True
            if not progress:
                break
        return claimed

    async def get(self, job_id: UUID) -> Job | None:
        found = await self._fetch(job_id)
        return None if found is None else _from_doc(found[0])

    async def load_owned(self, owner: Owner) -> AsyncIterator[Job]:
        await self._refresh()
        query = {
            "bool": {
                "filter": [
                    self._scope(),
                    {"term": {"owner_member": owner[0]}},
                    {"term": {"owner_incarnation": str(owner[1])}},
                ],
                "must_not": {"terms": {"state": FINAL}},
            }
        }
        after: list[Any] | None = None
        while True:
            resp = await self._es().search(
                index=self._index,
                query=query,
                sort=[{"id": "asc"}],
                size=BATCH_SIZE,
                search_after=after,
            )
            hits = resp["hits"]["hits"]
            for hit in hits:
                yield _from_doc(hit["_source"])
            if len(hits) < BATCH_SIZE:
                return
            after = hits[-1]["sort"]

    async def orphan_owners(self, live_owners: set[Owner]) -> set[Owner]:
        await self._refresh()
        query = {"bool": {"filter": [self._scope()], "must_not": {"terms": {"state": FINAL}}}}
        orphans: set[Owner] = set()
        after: dict[str, Any] | None = None
        while True:
            composite: dict[str, Any] = {
                "size": 1000,
                "sources": [
                    {"member": {"terms": {"field": "owner_member"}}},
                    {"incarnation": {"terms": {"field": "owner_incarnation"}}},
                ],
            }
            if after is not None:
                composite["after"] = after
            resp = await self._es().search(
                index=self._index, query=query, size=0, aggs={"owners": {"composite": composite}}
            )
            agg = resp["aggregations"]["owners"]
            for bucket in agg["buckets"]:
                owner = (bucket["key"]["member"], UUID(bucket["key"]["incarnation"]))
                if owner not in live_owners:
                    orphans.add(owner)
            after = agg.get("after_key")
            if after is None or not agg["buckets"]:
                return orphans

    async def delete_finished(self, now: datetime, limit: int) -> int:
        query = {
            "bool": {
                "filter": [
                    self._scope(),
                    {"terms": {"state": FINAL}},
                    {"range": {"purge_at_us": {"lt": _us(now)}}},
                ]
            }
        }
        deleted = 0
        while deleted < limit:
            await self._refresh()
            resp = await self._es().search(
                index=self._index,
                query=query,
                sort=[{"id": "asc"}],
                size=limit - deleted,
                seq_no_primary_term=True,
                source=False,
            )
            hits = resp["hits"]["hits"]
            if not hits:
                break
            for hit in hits:
                try:
                    await self._es().delete(
                        index=self._index,
                        id=hit["_id"],
                        if_seq_no=hit["_seq_no"],
                        if_primary_term=hit["_primary_term"],
                    )
                except (ConflictError, NotFoundError):
                    continue  # another deleter got it first
                deleted += 1
        return deleted

    async def claim_app(
        self, app: AppRecord, takeover: bool, stale_after: timedelta, now: datetime
    ) -> AppRecord:
        es = self._es()
        new = {
            "fingerprint": app.fingerprint,
            "description": app.description,
            "first_seen_us": _us(now),
            "last_seen_us": _us(now),
        }
        # Each step is conditional on the record we read; if it changed meanwhile, read again.
        for _ in range(5):
            try:
                r = await es.get(index=self._apps_index, id=app.app_name)
            except NotFoundError:
                try:
                    await es.create(index=self._apps_index, id=app.app_name, document=new)
                except ConflictError:
                    continue
                return self._app_record(app.app_name, new)
            old = r["_source"]
            cond = {"if_seq_no": r["_seq_no"], "if_primary_term": r["_primary_term"]}
            if old["fingerprint"] == app.fingerprint:
                seen = {**old, "last_seen_us": _us(now)}
                try:
                    await es.index(index=self._apps_index, id=app.app_name, document=seen, **cond)
                except ConflictError:
                    continue
                return self._app_record(app.app_name, seen)
            if not takeover and old["last_seen_us"] >= _us(now - stale_after):
                return self._app_record(app.app_name, old)
            try:
                await es.index(index=self._apps_index, id=app.app_name, document=new, **cond)
            except ConflictError:
                continue
            record = self._app_record(app.app_name, new)
            return replace(record, replaced=old["fingerprint"])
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
            health = await self._es().cluster.health()
        except Exception as e:
            return StoreHealth(ok=False, detail=str(e))
        if health["status"] == "red":
            return StoreHealth(ok=False, detail="cluster status is red")
        return StoreHealth(ok=True)

    def guarantees(self) -> StoreGuarantees:
        return self._guarantees
