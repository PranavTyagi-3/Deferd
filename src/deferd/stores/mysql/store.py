"""MySQL 8.0+ / MariaDB 10.6+, InnoDB.

Import the driver here and nowhere else, so `import deferd` works without the extra.
"""

import asyncio
import json
import re
from collections.abc import AsyncIterator, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self
from urllib.parse import parse_qs, unquote, urlparse
from uuid import UUID

import aiomysql
from pymysql.constants import CLIENT

from deferd.errors import ConfigurationError
from deferd.jobs.durability import Durability
from deferd.jobs.job import FINAL_STATES, Job, JobState
from deferd.stores.base import AppRecord, Owner, Safety, StoreGuarantees, StoreHealth

BATCH_SIZE = 500
DEADLOCK = 1213
MIGRATIONS_DIR = Path(__file__).parent / "migrations"
MIGRATIONS_TABLE = "deferd_schema_migrations"

FINAL = sorted(str(s) for s in FINAL_STATES)
NON_FINAL = sorted(str(s) for s in JobState if s not in FINAL_STATES)

COLUMNS = (
    "id, app_name, handler, payload, durability, state, version, attempt, max_attempts, "
    "timeout_us, original_due_at, due_at, expires_at, owner_member, owner_incarnation, "
    "last_error, created_at, updated_at, retain_us, purge_at"
)


def marks(n: int) -> str:
    return ", ".join(["%s"] * n)


# Binary values go to the server as hex text, because the driver can't escape bytes.
HEX = "UNHEX(%s)"
BINARY_COLUMNS = {"id", "owner_incarnation"}


def hex_marks(n: int) -> str:
    return ", ".join([HEX] * n)


def column_marks(columns: Sequence[str]) -> str:
    return ", ".join(HEX if c in BINARY_COLUMNS else "%s" for c in columns)


def to_db_time(t: datetime | None) -> datetime | None:
    # DATETIME(6) holds naive UTC
    if t is None:
        return None
    return t.astimezone(UTC).replace(tzinfo=None)


def from_db_time(t: datetime) -> datetime:
    return t.replace(tzinfo=UTC)


def to_row(job: Job) -> tuple[Any, ...]:
    return (
        job.id.hex,
        job.app_name,
        job.handler,
        json.dumps(job.payload, separators=(",", ":"), ensure_ascii=False),
        job.durability.encode(),
        str(job.state),
        job.version,
        job.attempt,
        job.max_attempts,
        job.timeout // timedelta(microseconds=1),
        to_db_time(job.original_due_at),
        to_db_time(job.due_at),
        to_db_time(job.expires_at),
        job.owner_member,
        None if job.owner_incarnation is None else job.owner_incarnation.hex,
        job.last_error,
        to_db_time(job.created_at),
        to_db_time(job.updated_at),
        None if job.retain_for is None else job.retain_for // timedelta(microseconds=1),
        to_db_time(job.purge_at),
    )


def from_row(row: dict[str, Any]) -> Job:
    payload = row["payload"]
    if isinstance(payload, str | bytes):
        payload = json.loads(payload)
    expires_at = row["expires_at"]
    incarnation = row["owner_incarnation"]
    retain_us = row["retain_us"]
    purge_at = row["purge_at"]
    return Job(
        id=UUID(bytes=bytes(row["id"])),
        app_name=row["app_name"],
        handler=row["handler"],
        payload=payload,
        durability=Durability.decode(row["durability"]),
        original_due_at=from_db_time(row["original_due_at"]),
        due_at=from_db_time(row["due_at"]),
        expires_at=None if expires_at is None else from_db_time(expires_at),
        max_attempts=row["max_attempts"],
        timeout=timedelta(microseconds=row["timeout_us"]),
        created_at=from_db_time(row["created_at"]),
        updated_at=from_db_time(row["updated_at"]),
        attempt=row["attempt"],
        state=JobState(row["state"]),
        version=row["version"],
        owner_member=row["owner_member"],
        owner_incarnation=None if incarnation is None else UUID(bytes=bytes(incarnation)),
        last_error=row["last_error"],
        retain_for=None if retain_us is None else timedelta(microseconds=retain_us),
        purge_at=None if purge_at is None else from_db_time(purge_at),
    )


class MySQLStore:
    def __init__(self, url: str) -> None:
        parts = urlparse(url)
        options = {k: v[-1] for k, v in parse_qs(parts.query).items()}
        self._host = parts.hostname or "localhost"
        self._port = parts.port or 3306
        self._user = unquote(parts.username or "")
        self._password = unquote(parts.password or "")
        self._database = parts.path.lstrip("/")
        self._app_name = options.get("app_name", "default")
        self._table = options.get("table", "deferd_jobs")
        if not re.fullmatch(r"[A-Za-z0-9_]{1,64}", self._table):
            raise ConfigurationError(f"invalid table name {self._table!r}")
        self._pool: Any = None
        self._guarantees = StoreGuarantees(
            survives_store_crash=False,
            safety=Safety.WEAK,
            notes=("not connected yet: the database's durability settings are unknown",),
        )

    @classmethod
    def from_url(cls, url: str) -> Self:
        return cls(url)

    async def _open_pool(self) -> None:
        # autocommit on; FOUND_ROWS makes rowcount count matched rows, not only changed ones
        self._pool = await aiomysql.create_pool(
            host=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            db=self._database or None,
            charset="utf8mb4",
            autocommit=True,
            client_flag=CLIENT.FOUND_ROWS,
            connect_timeout=5,
            minsize=1,
            maxsize=10,
        )

    async def connect(self) -> None:
        await self._open_pool()
        try:
            await self._check_ready()
        except BaseException:
            await self.close()
            raise

    async def _check_ready(self) -> None:
        for table in (self._table, "deferd_apps"):
            found = await self._fetch(
                "SELECT 1 AS found FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (table,),
            )
            if not found:
                raise ConfigurationError(
                    f"table {table!r} does not exist; run `deferd migrate --store <url>`"
                )
        rows = await self._fetch("SELECT @@innodb_flush_log_at_trx_commit AS flush")
        flush = int(rows[0]["flush"])
        if flush == 1:
            self._guarantees = StoreGuarantees(survives_store_crash=True, safety=Safety.SAFE)
        else:
            note = (
                f"innodb_flush_log_at_trx_commit={flush}: the last second of commits can be "
                "lost if the database server crashes; set it to 1"
            )
            self._guarantees = StoreGuarantees(
                survives_store_crash=False, safety=Safety.WEAK, notes=(note,)
            )

    async def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            await self._pool.wait_closed()
            self._pool = None

    async def migrate(self) -> None:
        # works before connect(), which needs the table to exist
        if self._pool is not None:
            await self._apply_migrations()
            return
        await self._open_pool()
        try:
            await self._apply_migrations()
        finally:
            await self.close()

    async def _apply_migrations(self) -> None:
        # run each numbered file once, in order, and record it
        await self._execute(
            f"CREATE TABLE IF NOT EXISTS {MIGRATIONS_TABLE} ("
            "table_name VARCHAR(64) NOT NULL, name VARCHAR(255) NOT NULL, "
            "applied_at DATETIME(6) NOT NULL, PRIMARY KEY (table_name, name))"
        )
        done = await self._fetch(
            f"SELECT name FROM {MIGRATIONS_TABLE} WHERE table_name = %s", (self._table,)
        )
        applied = {row["name"] for row in done}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in applied:
                continue
            text = path.read_text(encoding="utf-8").replace("{table}", self._table)
            lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
            for statement in "\n".join(lines).split(";"):
                if statement.strip():
                    await self._execute(statement)
            await self._execute(
                f"INSERT INTO {MIGRATIONS_TABLE} (table_name, name, applied_at) "
                "VALUES (%s, %s, UTC_TIMESTAMP(6))",
                (self._table, path.name),
            )

    async def _execute(self, sql: str, args: tuple[Any, ...] | list[Any] = ()) -> int:
        async with self._pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(sql, args)
            return cur.rowcount

    async def _fetch(self, sql: str, args: tuple[Any, ...] | list[Any] = ()) -> list[Any]:
        async with self._pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute(sql, args)
            return list(await cur.fetchall())

    async def insert(self, job: Job) -> None:
        await self._execute(
            f"INSERT IGNORE INTO {self._table} ({COLUMNS}) "
            f"VALUES ({column_marks(COLUMNS.split(', '))})",
            to_row(job),
        )

    async def update(self, job: Job, *, expected_version: int, expected_owner: UUID) -> bool:
        columns = COLUMNS.split(", ")[1:]
        assignments = ", ".join(f"{c} = {column_marks([c])}" for c in columns)
        sql = (
            f"UPDATE {self._table} SET {assignments} "
            "WHERE id = UNHEX(%s) AND version = %s AND owner_incarnation = UNHEX(%s) "
            f"AND state NOT IN ({marks(len(FINAL))})"
        )
        args = (*to_row(job)[1:], job.id.hex, expected_version, expected_owner.hex, *FINAL)
        return await self._execute(sql, args) == 1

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
        owner_pairs = ", ".join(["(%s, UNHEX(%s))"] * len(from_owners))
        args: list[Any] = [self._app_name, *NON_FINAL]
        for member, incarnation in from_owners:
            args += [member, incarnation.hex]
        sql = (
            f"SELECT id FROM {self._table} WHERE app_name = %s "
            f"AND state IN ({marks(len(NON_FINAL))}) "
            f"AND (owner_member, owner_incarnation) IN ({owner_pairs})"
        )
        if job_ids is not None:
            sql += f" AND id IN ({hex_marks(len(job_ids))})"
            args += [job_id.hex for job_id in job_ids]
        sql += " ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED"
        args.append(limit)

        async with self._pool.acquire() as conn:
            await conn.begin()
            try:
                async with conn.cursor() as cur:
                    # lock the rows nobody else has locked, then take them
                    await cur.execute(sql, args)
                    ids = [bytes(row[0]).hex() for row in await cur.fetchall()]
                    if ids:
                        await cur.execute(
                            f"UPDATE {self._table} SET owner_member = %s, "
                            "owner_incarnation = UNHEX(%s), version = version + 1 "
                            f"WHERE id IN ({hex_marks(len(ids))})",
                            (to_owner[0], to_owner[1].hex, *ids),
                        )
                rows: list[Any] = []
                if ids:
                    async with conn.cursor(aiomysql.DictCursor) as cur:
                        await cur.execute(
                            f"SELECT {COLUMNS} FROM {self._table} "
                            f"WHERE id IN ({hex_marks(len(ids))}) ORDER BY id",
                            ids,
                        )
                        rows = list(await cur.fetchall())
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise
        return [from_row(row) for row in rows]

    async def get(self, job_id: UUID) -> Job | None:
        rows = await self._fetch(
            f"SELECT {COLUMNS} FROM {self._table} WHERE id = UNHEX(%s)", (job_id.hex,)
        )
        return from_row(rows[0]) if rows else None

    async def load_owned(self, owner: Owner) -> AsyncIterator[Job]:
        last = ""
        while True:
            # keyset pagination: the next batch starts after the last id seen
            rows = await self._fetch(
                f"SELECT {COLUMNS} FROM {self._table} WHERE app_name = %s "
                "AND owner_member = %s AND owner_incarnation = UNHEX(%s) "
                f"AND state IN ({marks(len(NON_FINAL))}) AND id > UNHEX(%s) ORDER BY id LIMIT %s",
                (self._app_name, owner[0], owner[1].hex, *NON_FINAL, last, BATCH_SIZE),
            )
            for row in rows:
                yield from_row(row)
            if len(rows) < BATCH_SIZE:
                return
            last = bytes(rows[-1]["id"]).hex()

    async def orphan_owners(self, live_owners: set[Owner]) -> set[Owner]:
        rows = await self._fetch(
            f"SELECT DISTINCT owner_member, owner_incarnation FROM {self._table} "
            f"WHERE app_name = %s AND state IN ({marks(len(NON_FINAL))}) "
            "AND owner_member IS NOT NULL AND owner_incarnation IS NOT NULL",
            (self._app_name, *NON_FINAL),
        )
        owners = {(r["owner_member"], UUID(bytes=bytes(r["owner_incarnation"]))) for r in rows}
        return owners - live_owners

    async def delete_finished(self, now: datetime, limit: int) -> int:
        sql = (
            f"DELETE FROM {self._table} WHERE app_name = %s "
            f"AND state IN ({marks(len(FINAL))}) AND purge_at < %s "
            "ORDER BY purge_at LIMIT %s"
        )
        args = (self._app_name, *FINAL, to_db_time(now), limit)
        for attempt in range(3):
            try:
                return await self._execute(sql, args)
            except aiomysql.OperationalError as e:
                # two deleters can deadlock; one is rolled back, so run it again
                if e.args[0] != DEADLOCK or attempt == 2:
                    raise
        return 0

    async def claim_app(
        self, app: AppRecord, takeover: bool, stale_after: timedelta, now: datetime
    ) -> AppRecord:
        # create the row if it is missing (on its own, so no lock is held), then lock it:
        # concurrent claims queue up
        await self._execute(
            "INSERT IGNORE INTO deferd_apps "
            "(app_name, fingerprint, description, first_seen, last_seen) "
            "VALUES (%s, %s, %s, %s, %s)",
            (
                app.app_name,
                app.fingerprint,
                app.description,
                to_db_time(now),
                to_db_time(now),
            ),
        )
        async with self._pool.acquire() as conn:
            await conn.begin()
            try:
                async with conn.cursor(aiomysql.DictCursor) as cur:
                    await cur.execute(
                        "SELECT fingerprint, description, first_seen, last_seen FROM deferd_apps "
                        "WHERE app_name = %s FOR UPDATE",
                        (app.app_name,),
                    )
                    row = (await cur.fetchall())[0]
                    result = AppRecord(
                        app.app_name,
                        row["fingerprint"],
                        row["description"],
                        from_db_time(row["first_seen"]),
                        from_db_time(row["last_seen"]),
                    )
                    if result.fingerprint == app.fingerprint:
                        await cur.execute(
                            "UPDATE deferd_apps SET last_seen = %s WHERE app_name = %s",
                            (to_db_time(now), app.app_name),
                        )
                        result = replace(result, last_seen=now)
                    elif takeover or result.last_seen < now - stale_after:
                        await cur.execute(
                            "UPDATE deferd_apps SET fingerprint = %s, description = %s, "
                            "first_seen = %s, last_seen = %s WHERE app_name = %s",
                            (
                                app.fingerprint,
                                app.description,
                                to_db_time(now),
                                to_db_time(now),
                                app.app_name,
                            ),
                        )
                        result = replace(app, first_seen=now, last_seen=now)
                        result = replace(result, replaced=row["fingerprint"])
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise
        return result

    async def health(self) -> StoreHealth:
        try:
            await asyncio.wait_for(self._fetch("SELECT 1"), timeout=2)
        except Exception as e:
            return StoreHealth(ok=False, detail=f"{type(e).__name__}: {e}")
        return StoreHealth(ok=True)

    def guarantees(self) -> StoreGuarantees:
        return self._guarantees
