import json
import random
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import msgpack
import pytest

from deferd.jobs.durability import Durability
from deferd.jobs.job import (
    ALLOWED,
    FINAL_STATES,
    IllegalTransition,
    Job,
    JobState,
    is_final,
    job_from_dict,
    job_to_dict,
    new_incarnation,
    new_job_id,
    newer,
)
from tests.helpers import T0, make_job

# States

ALLOWED_MOVES = [(src, dst) for src, dsts in ALLOWED.items() for dst in dsts]
ILLEGAL_MOVES = [(src, dst) for src in JobState for dst in JobState if dst not in ALLOWED[src]]


def test_transition_table() -> None:
    assert ALLOWED[JobState.PENDING] == {JobState.RUNNING, JobState.EXPIRED, JobState.DEAD}
    assert ALLOWED[JobState.RUNNING] == {JobState.SUCCEEDED, JobState.FAILED, JobState.PENDING}
    assert ALLOWED[JobState.FAILED] == {JobState.PENDING, JobState.DEAD, JobState.EXPIRED}
    for state in FINAL_STATES:
        assert ALLOWED[state] == set()
        assert is_final(state)
    assert not is_final(JobState.PENDING)


@pytest.mark.parametrize(("src", "dst"), ALLOWED_MOVES)
def test_allowed_transition_bumps_version(src: JobState, dst: JobState) -> None:
    job = make_job(src, version=4)
    later = T0 + timedelta(seconds=7)
    job.transition(dst, now=later)
    assert (job.state, job.version, job.updated_at) == (dst, 5, later)


@pytest.mark.parametrize(("src", "dst"), ILLEGAL_MOVES)
def test_illegal_transition_raises_and_changes_nothing(src: JobState, dst: JobState) -> None:
    job = make_job(src, version=4)
    with pytest.raises(IllegalTransition):
        job.transition(dst, now=T0 + timedelta(seconds=1))
    assert (job.state, job.version, job.updated_at) == (src, 4, T0)


def test_copy_is_independent() -> None:
    job = make_job()
    copy = job.copy()
    copy.transition(JobState.RUNNING, T0)
    assert job.state == JobState.PENDING
    assert copy.id == job.id


# newer()


def test_final_beats_unfinished_even_with_a_lower_version() -> None:
    a = make_job(JobState.PENDING, version=9)
    b = make_job(JobState.SUCCEEDED, version=2, id=a.id)
    assert newer(a, b) is b
    assert newer(b, a) is b


def test_higher_version_wins_among_unfinished() -> None:
    a = make_job(JobState.PENDING, version=1)
    b = make_job(JobState.RUNNING, version=2, id=a.id)
    assert newer(a, b) is b
    assert newer(b, a) is b


def test_two_finals_compare_by_version() -> None:
    a = make_job(JobState.DEAD, version=3)
    b = make_job(JobState.DEAD, version=5, id=a.id)
    assert newer(a, b) is b


def test_a_tie_keeps_the_first() -> None:
    a = make_job(version=2)
    b = make_job(version=2, id=a.id)
    assert newer(a, b) is a
    assert newer(b, a) is b


def test_different_jobs_raise() -> None:
    with pytest.raises(ValueError, match="different jobs"):
        newer(make_job(), make_job())


# Ids


def test_job_id_is_a_uuid7_with_the_timestamp() -> None:
    now = T0 + timedelta(milliseconds=1234)
    job_id = new_job_id(now)
    assert job_id.version == 7
    assert (job_id.int >> 62) & 0b11 == 0b10
    assert job_id.int >> 80 == int(now.timestamp() * 1000)


def test_job_ids_sort_by_time() -> None:
    rng = random.Random(1)
    ids = [new_job_id(T0 + timedelta(milliseconds=i), rng) for i in range(200)]
    assert ids == sorted(ids)
    assert len(set(ids)) == 200


def test_job_ids_repeat_with_a_seeded_rng() -> None:
    assert new_job_id(T0, random.Random(5)) == new_job_id(T0, random.Random(5))
    assert new_job_id(T0) != new_job_id(T0)


def test_job_id_rejects_naive_time() -> None:
    with pytest.raises(ValueError):
        new_job_id(datetime(2030, 1, 1))


def test_incarnations_are_random() -> None:
    a, b = new_incarnation(), new_incarnation()
    assert a.version == 4
    assert a != b


# Wire form


def full_job() -> Job:
    return Job(
        id=uuid4(),
        app_name="orders",
        handler="send",
        payload={"order_id": 123, "tags": ["a", None]},
        durability=Durability.DURABLE,
        original_due_at=T0 + timedelta(microseconds=123456),
        due_at=T0 + timedelta(minutes=5, microseconds=7),
        expires_at=T0 + timedelta(hours=2, microseconds=999999),
        max_attempts=5,
        timeout=timedelta(minutes=5, microseconds=1),
        created_at=T0,
        updated_at=T0 + timedelta(seconds=1, microseconds=3),
        attempt=2,
        state=JobState.FAILED,
        version=7,
        owner_member="pod-a",
        owner_incarnation=uuid4(),
        last_error="boom",
        retain_for=timedelta(days=30, microseconds=5),
        purge_at=T0 + timedelta(days=30, microseconds=9),
    )


def test_dict_round_trip_keeps_every_field() -> None:
    job = full_job()
    assert job_from_dict(job_to_dict(job)) == job


def test_dict_round_trip_with_empty_optionals() -> None:
    job = make_job()
    assert job.expires_at is None and job.owner_member is None
    assert job_from_dict(job_to_dict(job)) == job


def test_old_dict_without_retention_fields_still_decodes() -> None:
    d = job_to_dict(full_job())
    del d["retain_for"], d["purge_at"]
    job = job_from_dict(d)
    assert job.retain_for is None and job.purge_at is None


def test_dict_survives_msgpack_exactly() -> None:
    job = full_job()
    data = msgpack.packb(job_to_dict(job))
    assert job_from_dict(msgpack.unpackb(data)) == job


def test_dict_holds_only_plain_values() -> None:
    d = job_to_dict(full_job())
    json.dumps({k: v for k, v in d.items() if k not in ("id", "owner_incarnation")})
    assert isinstance(d["id"], bytes) and len(d["id"]) == 16
    assert isinstance(d["due_at"], int)
    assert isinstance(d["timeout"], int)
    assert d["state"] == "failed"
    assert d["durability"] == "replicas=1;persist=sync"


def test_dict_rejects_naive_datetimes() -> None:
    with pytest.raises(ValueError):
        job_to_dict(make_job(due_at=datetime(2030, 1, 1)))


def test_utc_times_round_trip() -> None:
    job = make_job(due_at=datetime(2031, 6, 1, 12, tzinfo=UTC))
    assert job_from_dict(job_to_dict(job)).due_at == job.due_at
