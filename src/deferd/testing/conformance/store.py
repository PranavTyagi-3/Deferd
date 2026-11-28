"""Store conformance. Subclass StoreConformance in a Test... class and provide a `store` fixture.

The fixture must yield a connected, migrated, empty store.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID

from deferd.jobs.durability import Durability
from deferd.jobs.job import FINAL_STATES, Job, JobState
from deferd.stores.base import AppRecord, Owner, StoreGuarantees

NOW = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC)

OWNER_A: Owner = ("pod-a", UUID(int=0xA))
OWNER_B: Owner = ("pod-b", UUID(int=0xB))
OWNER_C: Owner = ("pod-c", UUID(int=0xC))


def make_job(
    n: int,
    owner: Owner = OWNER_A,
    state: JobState = JobState.PENDING,
    version: int = 1,
    updated_at: datetime = NOW,
    purge_at: datetime | None = None,
) -> Job:
    """A job with id number `n`, so ids are the same on every run."""
    return Job(
        id=UUID(int=n),
        app_name="test",
        handler="send_email",
        payload={"to": "a@example.com"},
        durability=Durability.PERSISTED,
        original_due_at=NOW,
        due_at=NOW,
        expires_at=None,
        max_attempts=3,
        timeout=timedelta(seconds=30),
        created_at=NOW,
        updated_at=updated_at,
        state=state,
        version=version,
        owner_member=owner[0],
        owner_incarnation=owner[1],
        purge_at=purge_at,
    )


STALE = timedelta(days=30)


def make_app(fingerprint: str = "ns/app=orders", first_seen: datetime = NOW) -> AppRecord:
    return AppRecord("shop", fingerprint, f"pods of {fingerprint}", first_seen, first_seen)


async def load_all(store, owner: Owner) -> list[Job]:
    return [job async for job in store.load_owned(owner)]


class StoreConformance:
    # ------------------------------------------------------------ insert and get

    async def test_insert_round_trips_every_field(self, store) -> None:
        job = Job(
            id=UUID(int=1),
            app_name="orders",
            handler="send_reminder",
            payload={"order": 123, "items": [{"sku": "a", "qty": 2}, None], "note": "héllo"},
            durability=Durability(replicas=2, persist="sync", min_replicas=1),
            original_due_at=datetime(2026, 3, 1, 8, 30, 15, 999999, tzinfo=UTC),
            due_at=datetime(2026, 3, 2, 8, 30, 15, 1, tzinfo=UTC),
            expires_at=datetime(2026, 3, 9, 0, 0, 0, 500000, tzinfo=UTC),
            max_attempts=7,
            timeout=timedelta(minutes=5, microseconds=250),
            created_at=NOW,
            updated_at=NOW + timedelta(seconds=1),
            attempt=3,
            state=JobState.FAILED,
            version=9,
            owner_member="pod-a",
            owner_incarnation=OWNER_A[1],
            last_error="boom: it broke",
            retain_for=timedelta(days=30, microseconds=7),
            purge_at=datetime(2026, 4, 1, 8, 30, 15, 123457, tzinfo=UTC),
        )
        await store.insert(job)
        assert await store.get(job.id) == job

        plain = make_job(2)
        await store.insert(plain)
        assert await store.get(plain.id) == plain
        assert plain.last_error is None and plain.expires_at is None
        assert plain.retain_for is None and plain.purge_at is None

    async def test_get_unknown_job_returns_none(self, store) -> None:
        assert await store.get(UUID(int=99)) is None

    async def test_insert_twice_keeps_the_first(self, store) -> None:
        first = make_job(1)
        second = make_job(1, owner=OWNER_B, version=5)
        await store.insert(first)
        await store.insert(second)
        assert await store.get(first.id) == first
        assert await load_all(store, OWNER_B) == []

    async def test_store_does_not_share_objects_with_callers(self, store) -> None:
        job = make_job(1)
        await store.insert(job)
        job.handler = "changed after insert"
        got = await store.get(job.id)
        assert got is not None and got.handler == "send_email"
        got.handler = "changed after get"
        assert (await store.get(job.id)).handler == "send_email"  # type: ignore[union-attr]

    # ------------------------------------------------------------ update

    async def test_update_applies_on_matching_version_and_owner(self, store) -> None:
        await store.insert(make_job(1, version=1))
        changed = make_job(1, version=4)
        changed.state = JobState.RUNNING
        changed.attempt = 2
        changed.last_error = "earlier failure"
        changed.updated_at = NOW + timedelta(seconds=5)

        assert await store.update(changed, expected_version=1, expected_owner=OWNER_A[1])
        assert await store.get(changed.id) == changed  # version stored as given

    async def test_update_with_wrong_version_changes_nothing(self, store) -> None:
        original = make_job(1, version=3)
        await store.insert(original)
        changed = make_job(1, version=4)
        changed.state = JobState.RUNNING

        assert not await store.update(changed, expected_version=2, expected_owner=OWNER_A[1])
        assert await store.get(original.id) == original

    async def test_update_with_wrong_owner_changes_nothing(self, store) -> None:
        original = make_job(1)
        await store.insert(original)
        changed = make_job(1, version=2)
        changed.state = JobState.RUNNING

        assert not await store.update(changed, expected_version=1, expected_owner=OWNER_B[1])
        assert await store.get(original.id) == original

    async def test_update_of_unknown_job_returns_false(self, store) -> None:
        job = make_job(1)
        assert not await store.update(job, expected_version=1, expected_owner=OWNER_A[1])
        assert await store.get(job.id) is None

    async def test_update_never_leaves_a_final_state(self, store) -> None:
        for n, state in enumerate(sorted(FINAL_STATES), start=1):
            done = make_job(n, state=state, version=5)
            await store.insert(done)
            retry = make_job(n, state=JobState.PENDING, version=6)

            assert not await store.update(retry, expected_version=5, expected_owner=OWNER_A[1])
            assert await store.get(done.id) == done

    async def test_concurrent_updates_with_the_same_version_apply_once(self, store) -> None:
        await store.insert(make_job(1, version=1))

        async def try_update(i: int) -> bool:
            job = make_job(1, version=2)
            job.last_error = f"writer {i}"
            return await store.update(job, expected_version=1, expected_owner=OWNER_A[1])

        results = await asyncio.gather(*(try_update(i) for i in range(10)))
        assert results.count(True) == 1
        stored = await store.get(UUID(int=1))
        assert stored is not None and stored.version == 2

    # ------------------------------------------------------------ claim

    async def test_claim_moves_only_non_final_jobs_of_the_given_owners(self, store) -> None:
        await store.insert(make_job(1, OWNER_A, JobState.PENDING))
        await store.insert(make_job(2, OWNER_A, JobState.RUNNING))
        await store.insert(make_job(3, OWNER_A, JobState.SUCCEEDED))
        await store.insert(make_job(4, OWNER_B, JobState.PENDING))
        await store.insert(make_job(5, OWNER_C, JobState.PENDING))

        claimed = await store.claim(from_owners={OWNER_A, OWNER_B}, to_owner=OWNER_C, limit=10)

        assert sorted(j.id.int for j in claimed) == [1, 2, 4]
        for job in claimed:
            assert (job.owner_member, job.owner_incarnation) == OWNER_C
            assert job.version == 2
            assert await store.get(job.id) == job
        untouched = await store.get(UUID(int=3))
        assert untouched is not None and untouched.owner_member == "pod-a"
        assert untouched.version == 1
        assert sorted(j.id.int for j in await load_all(store, OWNER_C)) == [1, 2, 4, 5]

    async def test_claim_respects_limit(self, store) -> None:
        for n in range(1, 8):
            await store.insert(make_job(n))

        first = await store.claim(from_owners={OWNER_A}, to_owner=OWNER_B, limit=3)
        assert len(first) == 3
        second = await store.claim(from_owners={OWNER_A}, to_owner=OWNER_B, limit=10)
        assert len(second) == 4
        assert {j.id for j in first}.isdisjoint(j.id for j in second)

    async def test_claim_respects_job_ids(self, store) -> None:
        for n in range(1, 6):
            await store.insert(make_job(n))

        wanted = [UUID(int=2), UUID(int=4), UUID(int=99)]
        claimed = await store.claim(
            from_owners={OWNER_A}, to_owner=OWNER_B, limit=10, job_ids=wanted
        )
        assert sorted(j.id.int for j in claimed) == [2, 4]
        assert sorted(j.id.int for j in await load_all(store, OWNER_A)) == [1, 3, 5]

    async def test_claim_with_no_matches_returns_nothing(self, store) -> None:
        await store.insert(make_job(1, OWNER_A))
        assert await store.claim(from_owners={OWNER_B}, to_owner=OWNER_C, limit=10) == []
        assert await store.claim(from_owners=set(), to_owner=OWNER_C, limit=10) == []

    async def test_claimed_jobs_no_longer_match_the_old_owner(self, store) -> None:
        await store.insert(make_job(1, OWNER_A, version=1))
        await store.claim(from_owners={OWNER_A}, to_owner=OWNER_B, limit=1)

        stale = make_job(1, OWNER_A, JobState.RUNNING, version=2)
        assert not await store.update(stale, expected_version=1, expected_owner=OWNER_A[1])
        assert not await store.update(stale, expected_version=2, expected_owner=OWNER_A[1])
        mine = make_job(1, OWNER_B, JobState.RUNNING, version=3)
        assert await store.update(mine, expected_version=2, expected_owner=OWNER_B[1])

    async def test_concurrent_claimers_never_share_a_job(self, store) -> None:
        for n in range(1, 201):
            await store.insert(make_job(n, OWNER_A))
        claimers: list[Owner] = [(f"claimer-{i}", UUID(int=1000 + i)) for i in range(20)]

        results = await asyncio.gather(
            *(store.claim(from_owners={OWNER_A}, to_owner=c, limit=15) for c in claimers)
        )

        claimed = [job.id for jobs in results for job in jobs]
        assert len(claimed) == len(set(claimed))  # nobody got the same job twice
        assert len(claimed) == 200 - len(await load_all(store, OWNER_A))
        # Keep claiming until nothing is left: every job ends up claimed exactly once.
        while rest := await store.claim(from_owners={OWNER_A}, to_owner=OWNER_B, limit=50):
            claimed.extend(job.id for job in rest)
        assert sorted(j.int for j in claimed) == list(range(1, 201))

    # ------------------------------------------------------------ load_owned

    async def test_load_owned_returns_the_owners_non_final_jobs(self, store) -> None:
        await store.insert(make_job(1, OWNER_A, JobState.PENDING))
        await store.insert(make_job(2, OWNER_A, JobState.FAILED))
        await store.insert(make_job(3, OWNER_A, JobState.DEAD))
        await store.insert(make_job(4, OWNER_B, JobState.PENDING))

        loaded = await load_all(store, OWNER_A)
        assert sorted(j.id.int for j in loaded) == [1, 2]
        assert await load_all(store, OWNER_C) == []

    async def test_load_owned_streams_more_than_one_batch(self, store) -> None:
        for n in range(1, 1202):
            await store.insert(make_job(n, OWNER_A))
        await store.insert(make_job(5000, OWNER_B))

        loaded = await load_all(store, OWNER_A)
        assert len(loaded) == 1201
        assert len({j.id for j in loaded}) == 1201

    # ------------------------------------------------------------ orphan_owners

    async def test_orphan_owners_are_owners_of_non_final_jobs_not_live(self, store) -> None:
        await store.insert(make_job(1, OWNER_A, JobState.PENDING))
        await store.insert(make_job(2, OWNER_A, JobState.RUNNING))
        await store.insert(make_job(3, OWNER_B, JobState.PENDING))
        await store.insert(make_job(4, OWNER_C, JobState.SUCCEEDED))

        assert await store.orphan_owners(set()) == {OWNER_A, OWNER_B}
        assert await store.orphan_owners({OWNER_A}) == {OWNER_B}
        assert await store.orphan_owners({OWNER_A, OWNER_B, OWNER_C}) == set()

    async def test_orphan_owners_tells_incarnations_apart(self, store) -> None:
        restarted: Owner = ("pod-a", UUID(int=0xAA))
        await store.insert(make_job(1, OWNER_A))
        await store.insert(make_job(2, restarted))

        assert await store.orphan_owners({restarted}) == {OWNER_A}

    # ------------------------------------------------------------ delete_finished

    async def test_delete_finished_only_deletes_purgeable_final_jobs(self, store) -> None:
        old = NOW - timedelta(days=2)
        await store.insert(make_job(1, state=JobState.SUCCEEDED, purge_at=old))
        await store.insert(make_job(2, state=JobState.DEAD, purge_at=old))
        await store.insert(make_job(3, state=JobState.EXPIRED, purge_at=old))
        await store.insert(make_job(4, state=JobState.SUCCEEDED, purge_at=NOW))  # not yet
        await store.insert(make_job(5, state=JobState.PENDING, purge_at=old))  # not final
        await store.insert(make_job(6, state=JobState.FAILED, purge_at=old))  # not final

        deleted = await store.delete_finished(NOW - timedelta(days=1), limit=100)

        assert deleted == 3
        for n in (1, 2, 3):
            assert await store.get(UUID(int=n)) is None
        for n in (4, 5, 6):
            assert await store.get(UUID(int=n)) is not None

    async def test_delete_finished_is_strictly_before_purge_at(self, store) -> None:
        await store.insert(make_job(1, state=JobState.SUCCEEDED, purge_at=NOW))
        assert await store.delete_finished(NOW, limit=10) == 0
        assert await store.delete_finished(NOW + timedelta(microseconds=1), limit=10) == 1

    async def test_delete_finished_uses_each_jobs_own_purge_at(self, store) -> None:
        # Both finished at the same time; the short retention goes first.
        short = make_job(1, state=JobState.SUCCEEDED, purge_at=NOW + timedelta(hours=1))
        long = make_job(2, state=JobState.SUCCEEDED, purge_at=NOW + timedelta(days=30))
        await store.insert(short)
        await store.insert(long)

        assert await store.delete_finished(NOW + timedelta(days=7), limit=10) == 1
        assert await store.get(short.id) is None
        assert await store.get(long.id) == long

    async def test_delete_finished_never_deletes_a_final_job_without_purge_at(self, store) -> None:
        await store.insert(make_job(1, state=JobState.DEAD, purge_at=None))
        assert await store.delete_finished(NOW + timedelta(days=3650), limit=10) == 0
        assert await store.get(UUID(int=1)) is not None

    async def test_update_to_a_final_job_sets_its_purge_time(self, store) -> None:
        job = make_job(1, version=1)
        await store.insert(job)
        done = job.copy()
        done.state = JobState.SUCCEEDED
        done.version = 2
        done.purge_at = NOW + timedelta(hours=1)
        assert await store.update(done, expected_version=1, expected_owner=OWNER_A[1])

        assert await store.delete_finished(NOW, limit=10) == 0
        assert await store.delete_finished(NOW + timedelta(hours=2), limit=10) == 1

    async def test_delete_finished_honours_limit(self, store) -> None:
        old = NOW - timedelta(days=2)
        for n in range(1, 11):
            await store.insert(make_job(n, state=JobState.SUCCEEDED, purge_at=old))

        assert await store.delete_finished(NOW, limit=4) == 4
        assert await store.delete_finished(NOW, limit=100) == 6
        assert await store.delete_finished(NOW, limit=100) == 0

    async def test_concurrent_delete_finished_never_over_deletes(self, store) -> None:
        old = NOW - timedelta(days=2)
        for n in range(1, 31):
            await store.insert(make_job(n, state=JobState.SUCCEEDED, purge_at=old))
        for n in range(31, 41):
            await store.insert(make_job(n, state=JobState.PENDING, purge_at=old))

        results = await asyncio.gather(*(store.delete_finished(NOW, limit=10) for _ in range(6)))

        assert sum(results) == 30
        assert all(0 <= r <= 10 for r in results)
        remaining = [n for n in range(1, 41) if await store.get(UUID(int=n)) is not None]
        assert remaining == list(range(31, 41))

    # ------------------------------------------------------------ app records

    async def test_claim_app_creates_the_record(self, store) -> None:
        app = make_app()
        assert await store.claim_app(app, False, STALE, NOW) == app

    async def test_claim_app_with_the_same_fingerprint_refreshes_last_seen(self, store) -> None:
        await store.claim_app(make_app(), False, STALE, NOW)
        later = NOW + timedelta(minutes=10)
        got = await store.claim_app(make_app(), False, STALE, later)
        assert got == AppRecord("shop", "ns/app=orders", "pods of ns/app=orders", NOW, later)
        assert await store.claim_app(make_app(), False, STALE, later) == got

    async def test_claim_app_with_another_fingerprint_returns_the_existing_record(
        self, store
    ) -> None:
        first = await store.claim_app(make_app("ns/app=orders"), False, STALE, NOW)
        later = NOW + timedelta(days=1)
        got = await store.claim_app(make_app("ns/app=billing"), False, STALE, later)
        assert got == first
        # and nothing changed: the first app still owns it
        again = await store.claim_app(make_app("ns/app=orders"), False, STALE, later)
        assert again.first_seen == NOW and again.fingerprint == "ns/app=orders"

    async def test_claim_app_takeover_replaces_the_record(self, store) -> None:
        await store.claim_app(make_app("ns/app=orders"), False, STALE, NOW)
        later = NOW + timedelta(hours=1)
        got = await store.claim_app(make_app("ns/app=billing"), True, STALE, later)
        assert got.fingerprint == "ns/app=billing"
        assert got.description == "pods of ns/app=billing"
        assert got.first_seen == later and got.last_seen == later
        assert got.replaced == "ns/app=orders"
        again = await store.claim_app(make_app("ns/app=billing"), False, STALE, later)
        assert again.fingerprint == "ns/app=billing" and again.replaced is None

    async def test_claim_app_replaces_a_stale_record(self, store) -> None:
        await store.claim_app(make_app("ns/app=orders"), False, STALE, NOW)
        just_before = NOW + STALE
        kept = await store.claim_app(make_app("ns/app=billing"), False, STALE, just_before)
        assert kept.fingerprint == "ns/app=orders"
        later = NOW + STALE + timedelta(seconds=1)
        got = await store.claim_app(make_app("ns/app=billing"), False, STALE, later)
        assert got.fingerprint == "ns/app=billing" and got.first_seen == later
        assert got.replaced == "ns/app=orders"

    async def test_claim_app_keeps_app_names_apart(self, store) -> None:
        await store.claim_app(make_app("ns/app=orders"), False, STALE, NOW)
        other = AppRecord("other", "ns/app=billing", "billing", NOW, NOW)
        assert await store.claim_app(other, False, STALE, NOW) == other

    async def test_concurrent_claim_app_with_different_fingerprints_has_one_winner(
        self, store
    ) -> None:
        apps = [make_app(f"ns/app=a{n}") for n in range(6)]
        got = await asyncio.gather(*(store.claim_app(a, False, STALE, NOW) for a in apps))
        winners = {record.fingerprint for record in got}
        assert len(winners) == 1
        assert winners <= {a.fingerprint for a in apps}

    # ------------------------------------------------------------ health

    async def test_health_is_ok(self, store) -> None:
        assert (await store.health()).ok

    async def test_guarantees_describes_the_configuration(self, store) -> None:
        assert isinstance(store.guarantees(), StoreGuarantees)

    async def test_migrate_can_run_again(self, store) -> None:
        job = make_job(1)
        await store.insert(job)
        await store.migrate()
        assert await store.get(job.id) == job
